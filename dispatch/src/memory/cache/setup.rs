//! The caches this engine runs with, declared in one place.
//!
//! ```text
//!   family         member               lives (insert / touch / reinforce)   share   reserve
//!   ──────         ──────               ──────────────────────────────────   ─────   ───────
//!   pages          compressed_cache     1 / 1 / 6                            30 %    -
//!                  decompressed_cache   1 / 1 / 6                            70 %
//!   deleted rows   deleted_rows_cache   1 / 1 / -                            100 %   10 %
//! ```
//!
//! The deleted-rows cache has no sibling, so nothing reinforces it. Its
//! entries hold the deleted positions of a data file that are stored in
//! Parquet files or in several objects, and gathering one again reads and
//! decodes every one of those objects, so the family has a reserve: pages read through the pool take none of
//! its slots while it holds no more than that share of the region's. Beyond
//! it, its slots compete with the pages on recency alone.
//!
//! The compressed share, the reinforce value and the reserve are the
//! defaults of the environment variables below.

use crate::env::get_env_var_with_default;
use crate::memory::cache::decompressed_page::PageCaches;
use crate::memory::cache::deleted_rows::DeletedRows;
use crate::memory::cache::derived_cache::Cache;
use crate::memory::cache::id::CachePolicy;
use crate::memory::cache::registry::{Caches, CachesBuilder};
use std::sync::Arc;

/// Reads the target share of the pages family's slots the compressed cache
/// should hold, in percent (env `PIVOT_COMPRESSED_CACHE_PCT`, default 30). The
/// decompressed cache's target is the rest.
fn get_compressed_share_pct() -> u8 {
    let compressed_share_pct = get_env_var_with_default("PIVOT_COMPRESSED_CACHE_PCT", 30u8);
    assert!(
        compressed_share_pct <= 100,
        "PIVOT_COMPRESSED_CACHE_PCT is a percentage, got {compressed_share_pct}"
    );
    compressed_share_pct
}

/// Reads the lives a page slot gains per read once its sibling dropped its
/// copy of the same bytes (env `PIVOT_REINFORCE_BUMP`, default 6).
fn get_lives_at_reinforce() -> u8 {
    get_env_var_with_default("PIVOT_REINFORCE_BUMP", 6)
}

/// Reads the share of a region's slots the deleted-rows family keeps while
/// the pages have a slot to give, in percent (env
/// `PIVOT_DELETED_ROWS_RESERVE_PCT`, default 10).
fn get_deleted_rows_reserve_pct() -> u8 {
    get_env_var_with_default("PIVOT_DELETED_ROWS_RESERVE_PCT", 10)
}

/// Every cache, as the registry the evictor uses and as the typed handles the
/// readers use. The handles hold the same `Arc`s the registry does.
#[derive(Clone)]
pub struct CacheSetup {
    pub caches: Arc<Caches>,
    pub pages: PageCaches,
    pub deleted_rows: Arc<Cache<DeletedRows>>,
}

impl CacheSetup {
    /// The standard set over a ring of `slot_count` slots.
    pub fn standard(slot_count: usize) -> Self {
        let compressed_share_pct = get_compressed_share_pct();
        let lives_at_reinforce = get_lives_at_reinforce();
        let mut builder = CachesBuilder::new(slot_count);

        let pages = builder.add_family(|family| PageCaches {
            compressed: family.add_compressed(
                CachePolicy {
                    name: "compressed_cache",
                    lives_at_insert: 1,
                    lives_per_touch: 1,
                    lives_at_reinforce,
                },
                compressed_share_pct,
            ),
            decompressed: family.add_derived(
                CachePolicy {
                    name: "decompressed_cache",
                    lives_at_insert: 1,
                    lives_per_touch: 1,
                    lives_at_reinforce,
                },
                100 - compressed_share_pct,
                "PIVOT_DECOMPRESSED_CACHE",
            ),
        });
        let deleted_rows_reserve_pct = get_deleted_rows_reserve_pct();
        let deleted_rows = builder.add_family_with_reserve(deleted_rows_reserve_pct, |family| {
            family.add_derived(
                CachePolicy {
                    name: "deleted_rows_cache",
                    lives_at_insert: 1,
                    lives_per_touch: 1,
                    lives_at_reinforce: 1,
                },
                100,
                "PIVOT_DELETED_ROWS_CACHE",
            )
        });

        Self {
            caches: Arc::new(builder.build()),
            pages,
            deleted_rows,
        }
    }
}
