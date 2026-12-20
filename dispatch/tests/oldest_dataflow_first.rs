//! A worker finishes the dataflows it was given first before it starts the
//! ones that came after, so the number of dataflows holding memory at once
//! does not grow with the number launched.

mod common;

use common::*;
use dispatch::values_input;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

const ITEMS_PER_DATAFLOW: i64 = 200;

#[test]
fn a_dataflow_launched_later_starts_after_the_earlier_one_has_no_work_left() {
    let dispatch = dispatch(1);
    let items_seen = Arc::new(Mutex::new(Vec::new()));
    let is_later_launched = Arc::new(AtomicBool::new(false));
    let earlier = {
        let (items_seen, is_later_launched) = (items_seen.clone(), is_later_launched.clone());
        values_input(&dispatch, 0..ITEMS_PER_DATAFLOW)
            .map_each(move |item| {
                // Hold the worker on the first item until both dataflows are
                // launched, so it has the two of them to choose between.
                while !is_later_launched.load(Ordering::Relaxed) {
                    std::thread::yield_now();
                }
                items_seen.lock().unwrap().push("earlier");
                Ok(item)
            })
            .execute()
    };
    let later = {
        let items_seen = items_seen.clone();
        values_input(&dispatch, 0..ITEMS_PER_DATAFLOW)
            .map_each(move |item| {
                items_seen.lock().unwrap().push("later");
                Ok(item)
            })
            .execute()
    };

    is_later_launched.store(true, Ordering::Relaxed);
    earlier.collect().unwrap();
    later.collect().unwrap();

    let first_later_item = items_seen
        .lock()
        .unwrap()
        .iter()
        .position(|tag| *tag == "later");
    assert_eq!(first_later_item, Some(ITEMS_PER_DATAFLOW as usize));
}
