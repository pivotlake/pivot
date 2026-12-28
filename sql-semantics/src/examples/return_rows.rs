//! Sets up a scan whose rows go back to the worker that read them, each with its place
//! in the request it is for.
//!
//! Any worker may decode a range of rows. So the range cutter is wrapped to put
//! the number of its worker on every range, and the decoder to carry it over to
//! the rows.

use super::carry_info::WithInfo;
#[cfg(verus_only)]
use super::carry_info::{AddInfo, all_have_info, without_info};
use super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::locate_rows::{
    LocateRows, are_located_for, has_requested_types, locates_rows, rows_of_batch, rows_of_batches,
    rows_of_one_batch, rows_of_two_located_lists,
};
use crate::examples::carry_info::AddInfoFactory;
#[cfg(verus_only)]
use crate::examples::carry_info::{add_info, add_info_is_proved};
use crate::examples::locate_rows::LocateRowsFactory;
#[cfg(verus_only)]
use crate::examples::locate_rows::locate_rows_is_proved;
#[cfg(verus_only)]
use crate::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_items_are_for_the_worker,
};
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, items_without_rows_do_not_matter, rows_of_both, rows_of_items,
    rows_of_lists,
};
#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, definitions_of, operator_can_send, operators_can_send, worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::channels;
#[cfg(verus_only)]
use crate::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, Taken, builds, is_proved, items_sent, items_taken,
};
#[cfg(verus_only)]
use crate::scan::predicate::conditions_of;
#[cfg(verus_only)]
use crate::scan::scan_operators::{
    PageOfRequest, are_pages_of, are_same_page, cuts_requests, decoder_is_proved, has_page,
    have_all_pages, range_cutter_is_proved, requests_of_pages, rows_of_range, rows_of_ranges,
};
use crate::scan::table_reads::Request;
#[cfg(verus_only)]
use crate::scan::table_reads::{RequestedRow, can_be_read, number_rows, passing_rows_arrive_once};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::UnaryFactory;
use dispatch::{WorkerIdOutput, return_to_worker_mpsc, stealable_fifo};
#[cfg(verus_only)]
use parquet_engine::{DecodeRange, Decoder, RangeCutter};
use parquet_engine::{
    DecoderFactory, DecompressedPage, RangeCutterFactory, ScanEqualityPredicate, WorkerAllocator,
};
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
};

/// The worker that read the pages something is from.
#[derive(Clone, Copy)]
pub struct Reader {
    pub worker: usize,
}

#[cfg(verus_only)]
impl<T: 'static> channels::WorkerIdOutputSpecImpl for WithInfo<Reader, T> {
    open spec fn worker(&self) -> int {
        self.info.worker as int
    }
}

impl<T: 'static> WorkerIdOutput for WithInfo<Reader, T> {
    fn worker_id(&self) -> usize {
        self.info.worker
    }
}

/// Whether each worker received the rows of its own requests, each once, and knows which
/// they are. Until the scan is finished some can be missing, and rows that do not pass `conditions`
/// can always be.
pub open spec fn rows_are_at_their_reader(
    requests: Seq<Seq<Request>>,
    received: Seq<Seq<LocatedBatch>>,
    conditions: Seq<Expression>,
    is_finished: bool,
) -> bool {
    forall|w: int|
        0 <= w < received.len() ==> {
            &&& are_located_for(#[trigger] received[w], w)
            &&& passing_rows_arrive_once(
                rows_of_batches(received[w]).to_multiset(),
                requests[w],
                conditions,
                is_finished,
            )
        }
}

/// What the wrapped range cutters do, by worker.
pub open spec fn cutter_definitions(worker_count: nat, conditions: Seq<Expression>) -> Seq<
    OperatorDefinition<DecompressedPage, WithInfo<Reader, DecodeRange>>,
> {
    Seq::new(
        worker_count,
        |w: int|
            add_info(Reader { worker: w as usize }, cuts_requests(conditions)),
    )
}

/// What the wrapped decoders do, by worker.
pub open spec fn decoder_definitions(
    worker_count: nat,
) -> Seq<OperatorDefinition<WithInfo<Reader, DecodeRange>, LocatedBatch>> {
    Seq::new(worker_count, |w: int| locates_rows())
}

/// The rows of `range` if worker `w` read them.
spec fn range_rows_for(w: int) -> spec_fn(WithInfo<Reader, DecodeRange>) -> Multiset<
    RequestedRow,
> {
    |range: WithInfo<Reader, DecodeRange>|
        if range.worker() == w {
            rows_of_range(range.item).to_multiset()
        } else {
            Multiset::empty()
        }
}

/// The rows of `batch` if worker `w` read them.
spec fn batch_rows_for(w: int) -> spec_fn(LocatedBatch) -> Multiset<RequestedRow> {
    |batch: LocatedBatch|
        if batch.worker() == w {
            rows_of_batch(batch).to_multiset()
        } else {
            Multiset::empty()
        }
}

proof fn hiding_info_of_sent_items<I, T>(history: Seq<Taken<I, WithInfo<Reader, T>>>)
    ensures
        items_sent(
            history.map_values(
                |taken: Taken<I, WithInfo<Reader, T>>|
                    Taken { item: taken.item, sent: without_info(taken.sent) },
            ),
        ) == without_info(items_sent(history)),
    decreases history.len(),
{
    let hide = |taken: Taken<I, WithInfo<Reader, T>>|
        Taken { item: taken.item, sent: without_info(taken.sent) };
    let hidden = history.map_values(hide);
    let sent = |taken: Taken<I, WithInfo<Reader, T>>| taken.sent;
    let hidden_sent = |taken: Taken<I, T>| taken.sent;
    if history.len() > 0 {
        let earlier = history.drop_last();
        hiding_info_of_sent_items(earlier);
        assert(hidden.drop_last() =~= earlier.map_values(hide));
        assert(hidden.map_values(hidden_sent).drop_last() =~= hidden.drop_last().map_values(
            hidden_sent,
        ));
        assert(history.map_values(sent).drop_last() =~= earlier.map_values(sent));
        assert(items_sent(hidden) =~= without_info(items_sent(history)));
    } else {
        assert(items_sent(hidden) =~= without_info(items_sent(history)));
    }
}

/// What the pages say about the requests they are for is also right for the pages one
/// worker received.
pub proof fn pages_return(
    sent: Seq<Seq<DecompressedPage>>,
    read: Seq<Seq<DecompressedPage>>,
    requests: Seq<Seq<Request>>,
    w: int,
    is_finished: bool,
)
    requires
        are_pages_of(sent.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(sent, read, is_finished),
        0 <= w < read.len(),
        requests.len() == read.len(),
    ensures
        forall|i: int|
            0 <= i < read[w].len() ==> {
                &&& (#[trigger] read[w][i]).worker() == w
                &&& requests[w].contains(read[w][i].request())
            },
        forall|i: int, j: int|
            0 <= i < j < read[w].len() ==> !are_same_page(
                #[trigger] read[w][i],
                #[trigger] read[w][j],
            ),
        is_finished ==> {
            &&& have_all_pages(read[w])
            &&& forall|request: Request|
                requests[w].contains(request) ==> #[trigger] requests_of_pages(read[w]).contains(
                    request,
                )
        },
{
    let all = sent.flatten_alt();
    let pages = read[w];
    received_items_are_for_the_worker(sent, read, w, is_finished);
    let sent_to_it = all.to_multiset().filter(|page: DecompressedPage| page.worker() == w);
    assert(pages.to_multiset().subset_of(sent_to_it));
    assert forall|i: int| 0 <= i < pages.len() implies all.contains(#[trigger] pages[i]) by {
        assert(pages.to_multiset().contains(pages[i]));
        assert(all.to_multiset().contains(pages[i]));
    }
    assert forall|i: int| 0 <= i < pages.len() implies requests[w].contains(
        (#[trigger] pages[i]).request(),
    ) by {
        let k = all.index_of(pages[i]);
        assert(all[k] == pages[i]);
    }
    assert forall|i: int, j: int| 0 <= i < j < pages.len() implies !are_same_page(
        #[trigger] pages[i],
        #[trigger] pages[j],
    ) by {
        let k = all.index_of(pages[i]);
        assert(all[k] == pages[i]);
        if pages[i] == pages[j] {
            // It is there twice, so it was sent twice.
            let others = pages.remove(j);
            assert(others[i] == pages[i]);
            assert(others.to_multiset().contains(pages[i]));
            assert(all.to_multiset().count(pages[i]) >= 2);
            let other_pages = all.remove(k);
            assert(other_pages.to_multiset().contains(pages[i]));
            let l = other_pages.index_of(pages[i]);
            assert(other_pages[l] == pages[i]);
            let m = if l < k { l } else { l + 1 };
            assert(all[m] == pages[i]);
            assert(!are_same_page(all[if m < k { m } else { k }], all[if m < k { k } else { m }]));
        } else {
            let l = all.index_of(pages[j]);
            assert(all[l] == pages[j]);
            assert(!are_same_page(all[if l < k { l } else { k }], all[if l < k { k } else { l }]));
        }
    }
    if is_finished {
        assert forall|request: Request, index: int| #[trigger]
            has_page(all, w, request, index) implies has_page(pages, w, request, index) by {
            let i = choose|i: int|
                0 <= i < all.len() && (#[trigger] all[i]).worker() == w && all[i].request()
                    == request && all[i].index() == index;
            assert(sent_to_it.contains(all[i]));
            assert(pages.to_multiset().contains(all[i]));
            let j = pages.index_of(all[i]);
            assert(pages[j] == all[i]);
        }
        assert forall|i: int, index: int|
            0 <= i < pages.len() && 0 <= index < pages[i].page_count() implies #[trigger] has_page(
            pages,
            pages[i].worker(),
            pages[i].request(),
            index,
        ) by {
            let k = all.index_of(pages[i]);
            assert(all[k] == pages[i]);
            assert(has_page(all, all[k].worker(), all[k].request(), index));
        }
        assert forall|request: Request| requests[w].contains(request) implies #[trigger]
            requests_of_pages(pages).contains(request) by {
            let k = requests[w].index_of(request);
            assert(has_page(all, w, requests[w][k], 0));
            assert(has_page(pages, w, request, 0));
            let i = choose|i: int|
                0 <= i < pages.len() && (#[trigger] pages[i]).worker() == w && pages[i].request()
                    == request && pages[i].index() == 0;
            assert(requests_of_pages(pages)[i] == request);
        }
    }
}

proof fn ranges_name_their_worker(
    pages: Seq<Seq<DecompressedPage>>,
    ranges: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
    w: int,
    conditions: Seq<Expression>,
    is_finished: bool,
)
    requires
        operators_can_send(cutter_definitions(pages.len(), conditions), pages, ranges, is_finished),
        0 <= w < ranges.len(),
    ensures
        all_have_info(ranges[w], Reader { worker: w as usize }),
{
    let reader = Reader { worker: w as usize };
    let definition = cutter_definitions(pages.len(), conditions)[w];
    assert(operator_can_send(definition, pages[w], ranges[w], is_finished));
    let history = choose|history: Seq<Taken<DecompressedPage, WithInfo<Reader, DecodeRange>>>|
        {
            &&& #[trigger] (definition.allows)(history, is_finished)
            &&& items_taken(history) == pages[w]
            &&& items_sent(history) == ranges[w]
        };
    let lists = history.map_values(|taken: Taken<DecompressedPage, WithInfo<Reader, DecodeRange>>| taken.sent);
    assert forall|i: int| 0 <= i < ranges[w].len() implies (#[trigger] ranges[w][i]).info
        == reader by {
        each_item_is_in_a_list(lists, i);
        let (t, j) = choose|t: int, j: int|
            0 <= t < lists.len() && 0 <= j < lists[t].len() && #[trigger] lists[t][j]
                == lists.flatten_alt()[i];
        assert(all_have_info(history[t].sent, reader));
        assert(history[t].sent[j].info == reader);
    }
}

/// Each worker's range cutter sends the rows of that worker's requests, and nothing for
/// another worker.
proof fn cutters_send_rows_for_their_worker(
    sent: Seq<Seq<DecompressedPage>>,
    pages: Seq<Seq<DecompressedPage>>,
    ranges: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
    requests: Seq<Seq<Request>>,
    w: int,
    conditions: Seq<Expression>,
    is_finished: bool,
)
    requires
        pages.len() == requests.len() <= usize::MAX,
        are_pages_of(sent.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(sent, pages, is_finished),
        operators_can_send(
            cutter_definitions(pages.len(), conditions),
            pages,
            ranges,
            is_finished,
        ),
        0 <= w < pages.len(),
    ensures
        passing_rows_arrive_once(
            rows_of_items(ranges.flatten_alt(), range_rows_for(w)),
            requests[w],
            conditions,
            is_finished,
        ),
{
    let rows_of = range_rows_for(w);
    let definition = cutter_definitions(pages.len(), conditions)[w];
    rows_of_lists(ranges, rows_of);
    assert forall|sender: int| 0 <= sender < ranges.len() implies all_have_info(
        #[trigger] ranges[sender],
        Reader { worker: sender as usize },
    ) by {
        ranges_name_their_worker(pages, ranges, sender, conditions, is_finished);
    }
    assert(operator_can_send(definition, pages[w], ranges[w], is_finished));
    let history = choose|history: Seq<Taken<DecompressedPage, WithInfo<Reader, DecodeRange>>>|
        {
            &&& #[trigger] (definition.allows)(history, is_finished)
            &&& items_taken(history) == pages[w]
            &&& items_sent(history) == ranges[w]
        };
    hiding_info_of_sent_items(history);
    let hidden = history.map_values(
        |taken: Taken<DecompressedPage, WithInfo<Reader, DecodeRange>>|
            Taken { item: taken.item, sent: without_info(taken.sent) },
    );
    assert(items_taken(hidden) =~= items_taken(history));
    rows_of_ranges_for_worker(ranges[w], w);
    only_one_list_has_rows(ranges, w);
    pages_return(sent, pages, requests, w, is_finished);
    let rows = rows_of_ranges(without_info(ranges[w])).to_multiset();
    let arrived = requests_of_pages(pages[w]);
    assert(passing_rows_arrive_once(
        rows,
        arrived,
        conditions,
        is_finished && have_all_pages(pages[w]),
    ));
    assert forall|request: Request| #[trigger] arrived.contains(request) implies requests[w].contains(
        request,
    ) by {
        let i = arrived.index_of(request);
        assert(pages[w][i].request() == request);
    }
}

proof fn rows_of_ranges_for_worker(ranges: Seq<WithInfo<Reader, DecodeRange>>, w: int)
    requires
        0 <= w <= usize::MAX,
        all_have_info(ranges, Reader { worker: w as usize }),
    ensures
        rows_of_items(ranges, range_rows_for(w)) == rows_of_ranges(without_info(ranges)).to_multiset(),
    decreases ranges.len(),
{
    if ranges.len() > 0 {
        assert(ranges[ranges.len() - 1].info.worker == w);
        assert forall|i: int| 0 <= i < ranges.len() - 1 implies (
        #[trigger] ranges.drop_last()[i]).info == (Reader { worker: w as usize }) by {
            assert(ranges[i].info.worker == w);
        }
        let earlier = ranges.drop_last();
        rows_of_ranges_for_worker(earlier, w);
        let rows = |ranges: Seq<DecodeRange>| ranges.map_values(|range: DecodeRange| rows_of_range(range));
        assert(rows(without_info(ranges)).drop_last() =~= rows(without_info(earlier)));
        let last = rows_of_range(ranges.last().item);
        assert(rows_of_ranges(without_info(ranges)) == rows_of_ranges(without_info(earlier))
            + last);
        vstd::seq_lib::lemma_multiset_commutative(rows_of_ranges(without_info(earlier)), last);
    } else {
        assert(rows_of_ranges(without_info(ranges)) =~= Seq::empty());
        assert(rows_of_items(ranges, range_rows_for(w)) =~= rows_of_ranges(
            without_info(ranges),
        ).to_multiset());
    }
}

proof fn no_rows_for_another_worker(
    ranges: Seq<WithInfo<Reader, DecodeRange>>,
    sender: int,
    w: int,
)
    requires
        0 <= sender <= usize::MAX,
        sender != w,
        all_have_info(ranges, Reader { worker: sender as usize }),
    ensures
        rows_of_items(ranges, range_rows_for(w)) == Multiset::empty(),
    decreases ranges.len(),
{
    if ranges.len() > 0 {
        assert(ranges[ranges.len() - 1].info.worker == sender);
        assert forall|i: int| 0 <= i < ranges.len() - 1 implies (
        #[trigger] ranges.drop_last()[i]).info == (Reader { worker: sender as usize }) by {
            assert(ranges[i].info.worker == sender);
        }
        no_rows_for_another_worker(ranges.drop_last(), sender, w);
        assert(rows_of_items(ranges, range_rows_for(w)) =~= Multiset::empty());
    }
}

proof fn only_one_list_has_rows(ranges: Seq<Seq<WithInfo<Reader, DecodeRange>>>, w: int)
    requires
        ranges.len() <= usize::MAX,
        forall|sender: int|
            0 <= sender < ranges.len() ==> all_have_info(
                #[trigger] ranges[sender],
                Reader { worker: sender as usize },
            ),
    ensures
        rows_of_items(
            ranges,
            |items: Seq<WithInfo<Reader, DecodeRange>>| rows_of_items(items, range_rows_for(w)),
        ) == if 0 <= w < ranges.len() {
            rows_of_items(ranges[w], range_rows_for(w))
        } else {
            Multiset::empty()
        },
    decreases ranges.len(),
{
    if ranges.len() > 0 {
        let last = ranges.len() - 1;
        let earlier = ranges.drop_last();
        assert forall|sender: int| 0 <= sender < earlier.len() implies all_have_info(
            #[trigger] earlier[sender],
            Reader { worker: sender as usize },
        ) by {
            assert(earlier[sender] == ranges[sender]);
        }
        only_one_list_has_rows(earlier, w);
        if last != w {
            no_rows_for_another_worker(ranges[last], last, w);
        }
        assert(rows_of_items(
            ranges,
            |items: Seq<WithInfo<Reader, DecodeRange>>| rows_of_items(items, range_rows_for(w)),
        ) =~= if 0 <= w < ranges.len() {
            rows_of_items(ranges[w], range_rows_for(w))
        } else {
            Multiset::empty()
        });
    }
}

/// What `batches` that worker `reader` read hold for worker `w`.
proof fn rows_of_batches_for_worker(
    batches: Seq<LocatedBatch>,
    reader: int,
    w: int,
)
    requires
        are_located_for(batches, reader),
    ensures
        rows_of_items(batches, batch_rows_for(w)) == if reader == w {
            rows_of_batches(batches).to_multiset()
        } else {
            Multiset::empty()
        },
    decreases batches.len(),
{
    if batches.len() == 0 {
        assert(rows_of_batches(batches) =~= Seq::empty());
        assert(rows_of_batches(batches).to_multiset() =~= Multiset::empty());
    } else {
        let earlier = batches.drop_last();
        let last = batches.last();
        assert(batches[batches.len() - 1].worker() == reader);
        assert forall|i: int| 0 <= i < earlier.len() implies (#[trigger] earlier[i]).worker()
            == reader by {
            assert(batches[i].worker() == reader);
        }
        rows_of_batches_for_worker(earlier, reader, w);
        assert(batches =~= earlier + seq![last]);
        rows_of_two_located_lists(earlier, seq![last]);
        rows_of_one_batch(last);
        vstd::seq_lib::lemma_multiset_commutative(rows_of_batches(earlier), rows_of_batch(last));
        assert(rows_of_items(batches, batch_rows_for(w)) =~= if reader == w {
            rows_of_batches(batches).to_multiset()
        } else {
            Multiset::empty()
        });
    }
}

/// A decoder sends the rows of the ranges it took in, for the same worker.
proof fn a_decoder_keeps_the_reader(
    history: Seq<Taken<WithInfo<Reader, DecodeRange>, LocatedBatch>>,
    w: int,
    is_finished: bool,
)
    requires
        (locates_rows().allows)(history, is_finished),
    ensures
        ({
            let sent = rows_of_items(items_sent(history), batch_rows_for(w));
            let taken = rows_of_items(items_taken(history), range_rows_for(w));
            &&& sent.subset_of(taken)
            &&& is_finished ==> sent == taken
        }),
    decreases history.len(),
{
    if history.len() > 0 {
        let last = history.len() - 1;
        let earlier = history.drop_last();
        let taken = history[last];
        assert((locates_rows().allows)(earlier, true)) by {
            assert forall|i: int| 0 <= i < earlier.len() implies {
                &&& are_located_for((#[trigger] earlier[i]).sent, earlier[i].item.worker())
                &&& rows_of_batches(earlier[i].sent) == rows_of_range(earlier[i].item.item)
                &&& forall|j: int|
                    0 <= j < earlier[i].sent.len() ==> has_requested_types(
                        #[trigger] earlier[i].sent[j],
                    )
            } by {
                assert(earlier[i] == history[i]);
            }
        }
        a_decoder_keeps_the_reader(earlier, w, true);
        let rows = rows_of_batches(taken.sent);
        let all = rows_of_range(taken.item.item);
        rows_of_batches_for_worker(taken.sent, taken.item.worker(), w);
        assert(rows.to_multiset().subset_of(all.to_multiset())) by {
            if rows != all {
                assert(all =~= rows + all.skip(rows.len() as int));
                vstd::seq_lib::lemma_multiset_commutative(rows, all.skip(rows.len() as int));
            }
        }
        let sent_of = |taken: Taken<WithInfo<Reader, DecodeRange>, LocatedBatch>| taken.sent;
        assert(history.map_values(sent_of).drop_last() =~= earlier.map_values(sent_of));
        assert(items_sent(history) == items_sent(earlier) + taken.sent);
        rows_of_both(items_sent(earlier), taken.sent, batch_rows_for(w));
        assert(items_taken(history).drop_last() =~= items_taken(earlier));
    }
}

/// All decoders together send the rows of all ranges, for the same workers.
proof fn decoders_keep_the_reader(
    ranges: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
    batches: Seq<Seq<LocatedBatch>>,
    w: int,
    is_finished: bool,
)
    requires
        operators_can_send(
            decoder_definitions(ranges.len()),
            ranges,
            batches,
            is_finished,
        ),
    ensures
        ({
            let sent = rows_of_items(batches.flatten_alt(), batch_rows_for(w));
            let taken = rows_of_items(ranges.flatten_alt(), range_rows_for(w));
            &&& sent.subset_of(taken)
            &&& is_finished ==> sent == taken
        }),
    decreases ranges.len(),
{
    if ranges.len() > 0 {
        let last = ranges.len() - 1;
        let definitions = decoder_definitions(ranges.len());
        let earlier = decoder_definitions(last as nat);
        assert forall|v: int| 0 <= v < last implies #[trigger] operator_can_send(
            earlier[v],
            ranges.drop_last()[v],
            batches.drop_last()[v],
            is_finished,
        ) by {
            assert(operator_can_send(definitions[v], ranges[v], batches[v], is_finished));
        }
        decoders_keep_the_reader(
            ranges.drop_last(),
            batches.drop_last(),
            w,
            is_finished,
        );
        assert(operator_can_send(definitions[last], ranges[last], batches[last], is_finished));
        let history = choose|history: Seq<Taken<WithInfo<Reader, DecodeRange>, LocatedBatch>>|
            {
                &&& #[trigger] (definitions[last].allows)(history, is_finished)
                &&& items_taken(history) == ranges[last]
                &&& items_sent(history) == batches[last]
            };
        a_decoder_keeps_the_reader(history, w, is_finished);
        rows_of_both(batches.drop_last().flatten_alt(), batches.last(), batch_rows_for(w));
        rows_of_both(ranges.drop_last().flatten_alt(), ranges.last(), range_rows_for(w));
    }
}

/// The rows of a request end up at the worker that read them.
proof fn rows_return(
    sent: Seq<Seq<DecompressedPage>>,
    pages: Seq<Seq<DecompressedPage>>,
    ranges: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
    stolen: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
    batches: Seq<Seq<LocatedBatch>>,
    received: Seq<Seq<LocatedBatch>>,
    requests: Seq<Seq<Request>>,
    conditions: Seq<Expression>,
    is_finished: bool,
)
    requires
        pages.len() == requests.len() <= usize::MAX,
        are_pages_of(sent.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(sent, pages, is_finished),
        operators_can_send(
            cutter_definitions(pages.len(), conditions),
            pages,
            ranges,
            is_finished,
        ),
        arrives_at_any_worker(ranges, stolen, is_finished),
        operators_can_send(decoder_definitions(pages.len()), stolen, batches, is_finished),
        arrives_at_its_worker(batches, received, is_finished),
    ensures
        rows_are_at_their_reader(requests, received, conditions, is_finished),
{
    assert forall|w: int| 0 <= w < received.len() implies {
        &&& are_located_for(#[trigger] received[w], w)
        &&& passing_rows_arrive_once(
            rows_of_batches(received[w]).to_multiset(),
            requests[w],
            conditions,
            is_finished,
        )
    } by {
        let all_ranges = ranges.flatten_alt();
        let all_batches = batches.flatten_alt();
        cutters_send_rows_for_their_worker(
            sent,
            pages,
            ranges,
            requests,
            w,
            conditions,
            is_finished,
        );
        fewer_items_have_fewer_rows(stolen.flatten_alt(), all_ranges, range_rows_for(w));
        if is_finished {
            fewer_items_have_fewer_rows(all_ranges, stolen.flatten_alt(), range_rows_for(w));
        }
        decoders_keep_the_reader(stolen, batches, w, is_finished);
        received_items_are_for_the_worker(batches, received, w, is_finished);
        rows_of_batches_for_worker(received[w], w, w);
        fewer_items_have_fewer_rows(received[w], all_batches, batch_rows_for(w));
        if is_finished {
            items_without_rows_do_not_matter(
                received[w],
                all_batches,
                |batch: LocatedBatch| batch.worker() == w,
                batch_rows_for(w),
            );
        }
    }
}

/// Whether all that `chain` sends names one of the workers.
pub open spec fn names_a_worker<T: WorkerIdOutput + Send + 'static>(chain: BoxedChain<T>) -> bool {
    forall|sent: Seq<Seq<T>>, is_finished: bool, w: int, i: int|
        #[trigger] chain.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i < sent[w].len() ==> 0 <= (
        #[trigger] sent[w][i]).worker() < chain.worker_count()
}

/// Whether the columns of all that `chain` sends have the types that the requested ones have
/// in the table.
pub open spec fn sends_requested_types(
    chain: BoxedChain<LocatedBatch>,
) -> bool {
    forall|sent: Seq<Seq<LocatedBatch>>, is_finished: bool, w: int, i: int|
        #[trigger] chain.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i < sent[w].len()
            ==> has_requested_types(#[trigger] sent[w][i])
}

/// Every batch names the worker of a range cutter, and has columns of the types requested.
proof fn batches_have_a_reader(
    pages: Seq<Seq<DecompressedPage>>,
    ranges: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
    stolen: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
    batches: Seq<Seq<LocatedBatch>>,
    v: int,
    i: int,
    conditions: Seq<Expression>,
    is_finished: bool,
)
    requires
        pages.len() <= usize::MAX,
        operators_can_send(cutter_definitions(pages.len(), conditions), pages, ranges, is_finished),
        arrives_at_any_worker(ranges, stolen, is_finished),
        operators_can_send(decoder_definitions(pages.len()), stolen, batches, is_finished),
        0 <= v < batches.len(),
        0 <= i < batches[v].len(),
    ensures
        0 <= batches[v][i].worker() < pages.len(),
        has_requested_types(batches[v][i]),
{
    let decoder = decoder_definitions(pages.len())[v];
    assert(operator_can_send(decoder, stolen[v], batches[v], is_finished));
    let history = choose|history: Seq<Taken<WithInfo<Reader, DecodeRange>, LocatedBatch>>|
        {
            &&& #[trigger] (decoder.allows)(history, is_finished)
            &&& items_taken(history) == stolen[v]
            &&& items_sent(history) == batches[v]
        };
    let lists = history.map_values(
        |taken: Taken<WithInfo<Reader, DecodeRange>, LocatedBatch>| taken.sent,
    );
    each_item_is_in_a_list(lists, i);
    let (t, j) = choose|t: int, j: int|
        0 <= t < lists.len() && 0 <= j < lists[t].len() && #[trigger] lists[t][j]
            == lists.flatten_alt()[i];
    assert(are_located_for(history[t].sent, history[t].item.worker()));
    assert(history[t].sent[j].worker() == history[t].item.worker());
    assert(has_requested_types(history[t].sent[j]));
    let range = stolen[v][t];
    assert(items_taken(history)[t] == history[t].item);
    a_list_is_part_of_all(stolen, v, t);
    assert(stolen.flatten_alt().to_multiset().contains(range));
    assert(ranges.flatten_alt().to_multiset().contains(range));
    each_item_is_in_a_list(ranges, ranges.flatten_alt().index_of(range));
    let (w, k) = choose|w: int, k: int|
        0 <= w < ranges.len() && 0 <= k < ranges[w].len() && #[trigger] ranges[w][k] == range;
    ranges_name_their_worker(pages, ranges, w, conditions, is_finished);
    assert(ranges[w][k].info == (Reader { worker: w as usize }));
}

/// Adds the operators that turn pages into rows. If what comes out is returned to the
/// worker it names, the rows end up at the worker that read them. A row group can be left out if
/// none of its rows passes all of `eq_predicates`.
pub fn turn_pages_into_rows(
    pages: BoxedChain<DecompressedPage>,
    requests: Ghost<Seq<Seq<Request>>>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
) -> (rows: BoxedChain<LocatedBatch>)
    requires
        requests@.len() == pages.worker_count(),
        forall|w: int, i: int|
            0 <= w < requests@.len() && 0 <= i < requests@[w].len() ==> can_be_read(
                #[trigger] requests@[w][i],
            ),
        forall|sent: Seq<Seq<DecompressedPage>>, is_finished: bool| #[trigger]
            pages.can_send(sent, is_finished) ==> are_pages_of(
                sent.flatten_alt(),
                requests@,
                is_finished,
            ),
    ensures
        rows.worker_count() == pages.worker_count(),
        names_a_worker(rows),
        sends_requested_types(rows),
        forall|
            batches: Seq<Seq<LocatedBatch>>,
            received: Seq<Seq<LocatedBatch>>,
            is_finished: bool,
        |
            #[trigger] rows.can_send(batches, is_finished) && #[trigger] arrives_at_its_worker(
                batches,
                received,
                is_finished,
            ) ==> rows_are_at_their_reader(
                requests@,
                received,
                conditions_of(eq_predicates@),
                is_finished,
            ),
{
    let worker_count = pages.dispatcher().worker_count();
    let ghost requests = requests@;
    let ghost conditions = conditions_of(eq_predicates@);
    let ghost cutters = cutter_definitions(worker_count as nat, conditions);
    let ghost locating_decoders = decoder_definitions(worker_count as nat);
    let mut wrapped_cutters: Vec<AddInfoFactory<Reader, RangeCutterFactory>> = Vec::new();
    let mut wrapped_decoders: Vec<LocateRowsFactory<DecoderFactory>> = Vec::new();
    for worker in iter: 0..worker_count
        invariant
            wrapped_cutters.len() == iter.index(),
            wrapped_decoders.len() == iter.index(),
            cutters == cutter_definitions(worker_count as nat, conditions),
            conditions == conditions_of(eq_predicates@),
            forall|w: int|
                0 <= w < wrapped_cutters.len() ==> builds(
                    #[trigger] wrapped_cutters[w],
                    cutters[w],
                ),
            forall|w: int|
                0 <= w < wrapped_decoders.len() ==> builds(
                    #[trigger] wrapped_decoders[w],
                    locates_rows(),
                ),
    {
        let range_cutter = RangeCutterFactory {
            eq_predicates: eq_predicates.clone(),
            outstanding_row_groups: None,
            allocator: Arc::new(WorkerAllocator::new()),
            keep_dictionary_pages: false,
        };
        wrapped_cutters.push(AddInfoFactory { factory: range_cutter, info: Reader { worker } });
        let decoder = DecoderFactory {
            batch_size: 8192,
            add_row_group_metadata: false,
            drop_failing_rows: false,
            allocator: Arc::new(WorkerAllocator::new()),
        };
        wrapped_decoders.push(LocateRowsFactory { decoder });
    }
    let page_channels = return_to_worker_mpsc(pages.dispatcher().worker_count());
    proof {
        assert forall|sent: Seq<Seq<DecompressedPage>>, w: int, i: int|
            pages.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies page_channels.can_carry(#[trigger] sent[w][i]) by {
            let all = sent.flatten_alt();
            a_list_is_part_of_all(sent, w, i);
            let k = all.index_of(sent[w][i]);
            assert(0 <= all[k].worker() < worker_count);
        }
        assert forall|sent: Seq<Seq<DecompressedPage>>, read: Seq<Seq<DecompressedPage>>, w: int, i: int|
            sent.len() == worker_count && pages.can_send(sent, false) && #[trigger] page_channels.can_deliver(sent, read, false)
                && 0 <= w < read.len() && 0 <= i < read[w].len() implies (cutters[w].accepts)(
                    read[w].take(i),
                    #[trigger] read[w][i],
                ) by {
            assert(arrives_at_its_worker(sent, read, false));
            pages_return(sent, read, requests, w, false);
            let page = read[w][i];
            assert(requests[w].contains(page.request()));
            let k = requests[w].index_of(page.request());
            assert(can_be_read(requests[w][k]));
        }
    }
    proof {
        range_cutter_is_proved();
        decoder_is_proved();
        add_info_is_proved::<Reader, DecompressedPage, DecodeRange, RangeCutter>();
        locate_rows_is_proved::<Decoder>();
        assert(definitions_of(wrapped_cutters@) =~= cutters);
        assert(definitions_of(wrapped_decoders@) =~= locating_decoders);
    }
    let ranges = pages.chain(page_channels, wrapped_cutters).boxed();
    let range_channels = stealable_fifo(ranges.dispatcher().topology());
    let rows = ranges.chain(range_channels, wrapped_decoders).boxed();
    proof {
        assert forall|batches: Seq<Seq<LocatedBatch>>, is_finished: bool, w: int, i: int|
            #[trigger] rows.can_send(batches, is_finished) && 0 <= w < batches.len() && 0 <= i
                < batches[w].len() implies {
            &&& 0 <= (#[trigger] batches[w][i]).worker() < rows.worker_count()
            &&& has_requested_types(batches[w][i])
        } by {
            let (cut, stolen) = choose|
                cut: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
                stolen: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
            |
                {
                    &&& cut.len() == worker_count
                    &&& #[trigger] ranges.can_send(cut, is_finished)
                    &&& #[trigger] arrives_at_any_worker(cut, stolen, is_finished)
                    &&& operators_can_send(locating_decoders, stolen, batches, is_finished)
                };
            let read = choose|read: Seq<Seq<DecompressedPage>>| #[trigger]
                operators_can_send(cutters, read, cut, is_finished);
            batches_have_a_reader(read, cut, stolen, batches, w, i, conditions, is_finished);
        }
        assert forall|
            batches: Seq<Seq<LocatedBatch>>,
            received: Seq<Seq<LocatedBatch>>,
            is_finished: bool,
        |
            #[trigger] rows.can_send(batches, is_finished) && #[trigger] arrives_at_its_worker(
                batches,
                received,
                is_finished,
            ) implies rows_are_at_their_reader(requests, received, conditions, is_finished) by {
            let (cut, stolen) = choose|
                cut: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
                stolen: Seq<Seq<WithInfo<Reader, DecodeRange>>>,
            |
                {
                    &&& cut.len() == worker_count
                    &&& #[trigger] ranges.can_send(cut, is_finished)
                    &&& #[trigger] arrives_at_any_worker(cut, stolen, is_finished)
                    &&& operators_can_send(locating_decoders, stolen, batches, is_finished)
                };
            let (sent, read) = choose|sent: Seq<Seq<DecompressedPage>>, read: Seq<Seq<DecompressedPage>>|
                {
                    &&& #[trigger] pages.can_send(sent, is_finished)
                    &&& #[trigger] arrives_at_its_worker(sent, read, is_finished)
                    &&& operators_can_send(cutters, read, cut, is_finished)
                };
            rows_return(
                sent,
                read,
                cut,
                stolen,
                batches,
                received,
                requests,
                conditions,
                is_finished,
            );
        }
    }
    rows
}

} // verus!
