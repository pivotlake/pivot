//! Sets up a scan whose rows go back to the worker that read them, each with its place
//! in the request it is for.
//!
//! Any worker may decode a range of rows. So the range cutter is wrapped to put
//! the number of its worker on every range, and the decoder to carry it over to
//! the rows.

use super::carry_info::{AddInfo, WithInfo};
#[cfg(verus_only)]
use super::carry_info::{AddsInfo, all_have_info, without_info};
use super::locate_rows::{LocateRows, LocatedBatch};
#[cfg(verus_only)]
use super::locate_rows::{
    LocatesRows, are_located_for, rows_of_batch, rows_of_batches, rows_of_one_batch,
    rows_of_two_located_lists,
};
use crate::batch::Batch;
use crate::chain::{Chain, ReturnsToWorker, StepFactory};
#[cfg(verus_only)]
use crate::chain::{arrives_at_any_worker, arrives_at_its_worker, step_can_send, steps_can_send};
#[cfg(verus_only)]
use crate::row_bags::{
    fewer_items_have_fewer_rows, items_without_rows_do_not_matter, rows_of_both, rows_of_items,
    rows_of_lists,
};
use crate::scan_steps::{CutsRequests, DecodeRange, Page};
#[cfg(verus_only)]
use crate::scan_steps::{
    are_pages_of, are_same_page, decodes_ranges, has_page, have_all_pages, requests_of_pages,
    rows_of_range, rows_of_ranges,
};
use crate::step::{SendsRows, Step};
#[cfg(verus_only)]
use crate::step::{StepDefinition, Taken, items_sent, items_taken};
use crate::table_reads::Request;
#[cfg(verus_only)]
use crate::table_reads::{RequestedRow, arrive_once, can_be_read, number_rows};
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

impl<T> ReturnsToWorker for WithInfo<Reader, T> {
    open spec fn worker(&self) -> int {
        self.info.worker as int
    }

    fn worker_id(&self) -> usize {
        self.info.worker
    }
}

/// Whether each worker received the rows of its own requests, each once, and knows which
/// they are. Until the scan is finished some can be missing.
pub open spec fn rows_are_at_their_reader<B: Batch>(
    requests: Seq<Seq<Request>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    is_finished: bool,
) -> bool {
    forall|w: int|
        0 <= w < received.len() ==> {
            &&& are_located_for(#[trigger] received[w], w)
            &&& arrive_once(
                rows_of_batches(received[w]).to_multiset(),
                requests[w],
                is_finished,
            )
        }
}

/// What the wrapped range cutters do, by worker.
pub open spec fn cutter_definitions(worker_count: nat) -> Seq<AddsInfo<Reader, CutsRequests>> {
    Seq::new(
        worker_count,
        |w: int|
            AddsInfo { info: Reader { worker: w as usize }, definition: CutsRequests { worker: w } },
    )
}

/// What the wrapped decoders do, by worker.
pub open spec fn decoder_definitions(worker_count: nat) -> Seq<LocatesRows> {
    Seq::new(worker_count, |w: int| LocatesRows {  })
}

/// The rows of `range` if worker `w` read them.
spec fn range_rows_for<R: DecodeRange>(w: int) -> spec_fn(WithInfo<Reader, R>) -> Multiset<
    RequestedRow,
> {
    |range: WithInfo<Reader, R>|
        if range.worker() == w {
            rows_of_range(range.item).to_multiset()
        } else {
            Multiset::empty()
        }
}

/// The rows of `batch` if worker `w` read them.
spec fn batch_rows_for<B: Batch>(w: int) -> spec_fn(LocatedBatch<B>) -> Multiset<RequestedRow> {
    |batch: LocatedBatch<B>|
        if batch.worker() == w {
            rows_of_batch(batch).to_multiset()
        } else {
            Multiset::empty()
        }
}

proof fn each_item_is_in_a_list<T>(lists: Seq<Seq<T>>, i: int)
    requires
        0 <= i < lists.flatten_alt().len(),
    ensures
        exists|l: int, j: int|
            0 <= l < lists.len() && 0 <= j < lists[l].len() && #[trigger] lists[l][j]
                == lists.flatten_alt()[i],
    decreases lists.len(),
{
    if lists.len() > 0 {
        let earlier = lists.drop_last();
        let earlier_count = earlier.flatten_alt().len();
        if i < earlier_count {
            each_item_is_in_a_list(earlier, i);
            let (l, j) = choose|l: int, j: int|
                0 <= l < earlier.len() && 0 <= j < earlier[l].len() && #[trigger] earlier[l][j]
                    == earlier.flatten_alt()[i];
            assert(lists[l][j] == lists.flatten_alt()[i]);
        } else {
            assert(lists[lists.len() - 1][i - earlier_count] == lists.flatten_alt()[i]);
        }
    }
}

proof fn a_list_is_part_of_all<T>(lists: Seq<Seq<T>>, l: int, j: int)
    requires
        0 <= l < lists.len(),
        0 <= j < lists[l].len(),
    ensures
        lists.flatten_alt().contains(lists[l][j]),
    decreases lists.len(),
{
    let earlier = lists.drop_last();
    let earlier_items = earlier.flatten_alt();
    if l < lists.len() - 1 {
        a_list_is_part_of_all(earlier, l, j);
        let i = earlier_items.index_of(lists[l][j]);
        assert(lists.flatten_alt()[i] == lists[l][j]);
    } else {
        assert(lists.flatten_alt()[earlier_items.len() + j] == lists[l][j]);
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
proof fn pages_return<P: Page>(
    sent: Seq<Seq<P>>,
    read: Seq<Seq<P>>,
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
    let sent_to_it = all.to_multiset().filter(|page: P| page.worker() == w);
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

proof fn ranges_name_their_worker<P: Page, R: DecodeRange>(
    pages: Seq<Seq<P>>,
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    w: int,
    is_finished: bool,
)
    requires
        steps_can_send(cutter_definitions(pages.len()), pages, ranges, is_finished),
        0 <= w < ranges.len(),
    ensures
        all_have_info(ranges[w], Reader { worker: w as usize }),
{
    let reader = Reader { worker: w as usize };
    let definition = cutter_definitions(pages.len())[w];
    assert(step_can_send(definition, pages[w], ranges[w], is_finished));
    let history = choose|history: Seq<Taken<P, WithInfo<Reader, R>>>|
        {
            &&& #[trigger] definition.allows(history, is_finished)
            &&& items_taken(history) == pages[w]
            &&& items_sent(history) == ranges[w]
        };
    let lists = history.map_values(|taken: Taken<P, WithInfo<Reader, R>>| taken.sent);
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
proof fn cutters_send_rows_for_their_worker<P: Page, R: DecodeRange>(
    sent: Seq<Seq<P>>,
    pages: Seq<Seq<P>>,
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    requests: Seq<Seq<Request>>,
    w: int,
    is_finished: bool,
)
    requires
        pages.len() == requests.len() <= usize::MAX,
        are_pages_of(sent.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(sent, pages, is_finished),
        steps_can_send(
            cutter_definitions(pages.len()),
            pages,
            ranges,
            is_finished,
        ),
        0 <= w < pages.len(),
    ensures
        arrive_once(
            rows_of_items(ranges.flatten_alt(), range_rows_for::<R>(w)),
            requests[w],
            is_finished,
        ),
{
    let rows_of = range_rows_for::<R>(w);
    let definition = cutter_definitions(pages.len())[w];
    rows_of_lists(ranges, rows_of);
    assert forall|sender: int| 0 <= sender < ranges.len() implies all_have_info(
        #[trigger] ranges[sender],
        Reader { worker: sender as usize },
    ) by {
        ranges_name_their_worker(pages, ranges, sender, is_finished);
    }
    assert(step_can_send(definition, pages[w], ranges[w], is_finished));
    let history = choose|history: Seq<Taken<P, WithInfo<Reader, R>>>|
        {
            &&& #[trigger] definition.allows(history, is_finished)
            &&& items_taken(history) == pages[w]
            &&& items_sent(history) == ranges[w]
        };
    hiding_info_of_sent_items(history);
    let hidden = history.map_values(
        |taken: Taken<P, WithInfo<Reader, R>>|
            Taken { item: taken.item, sent: without_info(taken.sent) },
    );
    assert(items_taken(hidden) =~= items_taken(history));
    rows_of_ranges_for_worker(ranges[w], w);
    only_one_list_has_rows(ranges, w);
    pages_return(sent, pages, requests, w, is_finished);
    let rows = rows_of_ranges(without_info(ranges[w])).to_multiset();
    let arrived = requests_of_pages(pages[w]);
    assert(arrive_once(rows, arrived, is_finished && have_all_pages(pages[w])));
    assert forall|request: Request| #[trigger] arrived.contains(request) implies requests[w].contains(
        request,
    ) by {
        let i = arrived.index_of(request);
        assert(pages[w][i].request() == request);
    }
}

proof fn rows_of_ranges_for_worker<R: DecodeRange>(ranges: Seq<WithInfo<Reader, R>>, w: int)
    requires
        0 <= w <= usize::MAX,
        all_have_info(ranges, Reader { worker: w as usize }),
    ensures
        rows_of_items(ranges, range_rows_for::<R>(w)) == rows_of_ranges(without_info(ranges)).to_multiset(),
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
        let rows = |ranges: Seq<R>| ranges.map_values(|range: R| rows_of_range(range));
        assert(rows(without_info(ranges)).drop_last() =~= rows(without_info(earlier)));
        let last = rows_of_range(ranges.last().item);
        assert(rows_of_ranges(without_info(ranges)) == rows_of_ranges(without_info(earlier))
            + last);
        vstd::seq_lib::lemma_multiset_commutative(rows_of_ranges(without_info(earlier)), last);
    } else {
        assert(rows_of_ranges(without_info(ranges)) =~= Seq::empty());
        assert(rows_of_items(ranges, range_rows_for::<R>(w)) =~= rows_of_ranges(
            without_info(ranges),
        ).to_multiset());
    }
}

proof fn no_rows_for_another_worker<R: DecodeRange>(
    ranges: Seq<WithInfo<Reader, R>>,
    sender: int,
    w: int,
)
    requires
        0 <= sender <= usize::MAX,
        sender != w,
        all_have_info(ranges, Reader { worker: sender as usize }),
    ensures
        rows_of_items(ranges, range_rows_for::<R>(w)) == Multiset::empty(),
    decreases ranges.len(),
{
    if ranges.len() > 0 {
        assert(ranges[ranges.len() - 1].info.worker == sender);
        assert forall|i: int| 0 <= i < ranges.len() - 1 implies (
        #[trigger] ranges.drop_last()[i]).info == (Reader { worker: sender as usize }) by {
            assert(ranges[i].info.worker == sender);
        }
        no_rows_for_another_worker(ranges.drop_last(), sender, w);
        assert(rows_of_items(ranges, range_rows_for::<R>(w)) =~= Multiset::empty());
    }
}

proof fn only_one_list_has_rows<R: DecodeRange>(ranges: Seq<Seq<WithInfo<Reader, R>>>, w: int)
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
            |items: Seq<WithInfo<Reader, R>>| rows_of_items(items, range_rows_for::<R>(w)),
        ) == if 0 <= w < ranges.len() {
            rows_of_items(ranges[w], range_rows_for::<R>(w))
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
            |items: Seq<WithInfo<Reader, R>>| rows_of_items(items, range_rows_for::<R>(w)),
        ) =~= if 0 <= w < ranges.len() {
            rows_of_items(ranges[w], range_rows_for::<R>(w))
        } else {
            Multiset::empty()
        });
    }
}

/// What `batches` that worker `reader` read hold for worker `w`.
proof fn rows_of_batches_for_worker<B: Batch>(
    batches: Seq<LocatedBatch<B>>,
    reader: int,
    w: int,
)
    requires
        are_located_for(batches, reader),
    ensures
        rows_of_items(batches, batch_rows_for::<B>(w)) == if reader == w {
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
        assert forall|i: int| 0 <= i < earlier.len() implies {
            &&& (#[trigger] earlier[i]).worker() == reader
            &&& earlier[i].location.is_right()
        } by {
            assert(batches[i].worker() == reader);
        }
        rows_of_batches_for_worker(earlier, reader, w);
        assert(batches =~= earlier + seq![last]);
        rows_of_two_located_lists(earlier, seq![last]);
        rows_of_one_batch(last);
        vstd::seq_lib::lemma_multiset_commutative(rows_of_batches(earlier), rows_of_batch(last));
        assert(rows_of_items(batches, batch_rows_for::<B>(w)) =~= if reader == w {
            rows_of_batches(batches).to_multiset()
        } else {
            Multiset::empty()
        });
    }
}

/// A decoder sends the rows of the ranges it took in, for the same worker.
proof fn a_decoder_keeps_the_reader<R: DecodeRange, B: Batch>(
    history: Seq<Taken<WithInfo<Reader, R>, LocatedBatch<B>>>,
    w: int,
    is_finished: bool,
)
    requires
        (LocatesRows {  }).allows(history, is_finished),
    ensures
        ({
            let sent = rows_of_items(items_sent(history), batch_rows_for::<B>(w));
            let taken = rows_of_items(items_taken(history), range_rows_for::<R>(w));
            &&& sent.subset_of(taken)
            &&& is_finished ==> sent == taken
        }),
    decreases history.len(),
{
    if history.len() > 0 {
        let last = history.len() - 1;
        let earlier = history.drop_last();
        let taken = history[last];
        assert((LocatesRows {  }).allows(earlier, true)) by {
            assert forall|i: int| 0 <= i < earlier.len() implies {
                &&& are_located_for((#[trigger] earlier[i]).sent, earlier[i].item.worker())
                &&& rows_of_batches(earlier[i].sent) == rows_of_range(earlier[i].item.item)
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
        let sent_of = |taken: Taken<WithInfo<Reader, R>, LocatedBatch<B>>| taken.sent;
        assert(history.map_values(sent_of).drop_last() =~= earlier.map_values(sent_of));
        assert(items_sent(history) == items_sent(earlier) + taken.sent);
        rows_of_both(items_sent(earlier), taken.sent, batch_rows_for::<B>(w));
        assert(items_taken(history).drop_last() =~= items_taken(earlier));
    }
}

/// All decoders together send the rows of all ranges, for the same workers.
proof fn decoders_keep_the_reader<R: DecodeRange, B: Batch>(
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    batches: Seq<Seq<LocatedBatch<B>>>,
    w: int,
    is_finished: bool,
)
    requires
        steps_can_send(
            decoder_definitions(ranges.len()),
            ranges,
            batches,
            is_finished,
        ),
    ensures
        ({
            let sent = rows_of_items(batches.flatten_alt(), batch_rows_for::<B>(w));
            let taken = rows_of_items(ranges.flatten_alt(), range_rows_for::<R>(w));
            &&& sent.subset_of(taken)
            &&& is_finished ==> sent == taken
        }),
    decreases ranges.len(),
{
    if ranges.len() > 0 {
        let last = ranges.len() - 1;
        let definitions = decoder_definitions(ranges.len());
        let earlier = decoder_definitions(last as nat);
        assert forall|v: int| 0 <= v < last implies #[trigger] step_can_send(
            earlier[v],
            ranges.drop_last()[v],
            batches.drop_last()[v],
            is_finished,
        ) by {
            assert(step_can_send(definitions[v], ranges[v], batches[v], is_finished));
        }
        decoders_keep_the_reader(ranges.drop_last(), batches.drop_last(), w, is_finished);
        assert(step_can_send(definitions[last], ranges[last], batches[last], is_finished));
        let history = choose|history: Seq<Taken<WithInfo<Reader, R>, LocatedBatch<B>>>|
            {
                &&& #[trigger] definitions[last].allows(history, is_finished)
                &&& items_taken(history) == ranges[last]
                &&& items_sent(history) == batches[last]
            };
        a_decoder_keeps_the_reader(history, w, is_finished);
        rows_of_both(batches.drop_last().flatten_alt(), batches.last(), batch_rows_for::<B>(w));
        rows_of_both(ranges.drop_last().flatten_alt(), ranges.last(), range_rows_for::<R>(w));
    }
}

proof fn received_items_are_for_the_worker<T: ReturnsToWorker>(
    sent: Seq<Seq<T>>,
    received: Seq<Seq<T>>,
    w: int,
    is_finished: bool,
)
    requires
        arrives_at_its_worker(sent, received, is_finished),
        0 <= w < received.len(),
    ensures
        forall|i: int| 0 <= i < received[w].len() ==> (#[trigger] received[w][i]).worker() == w,
{
    let sent_to_it = sent.flatten_alt().to_multiset().filter(|item: T| item.worker() == w);
    assert forall|i: int| 0 <= i < received[w].len() implies (
    #[trigger] received[w][i]).worker() == w by {
        assert(received[w].to_multiset().contains(received[w][i]));
        assert(sent_to_it.contains(received[w][i]));
    }
}

/// The rows of a request end up at the worker that read them.
proof fn rows_return<P: Page, R: DecodeRange, B: Batch>(
    sent: Seq<Seq<P>>,
    pages: Seq<Seq<P>>,
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    stolen: Seq<Seq<WithInfo<Reader, R>>>,
    batches: Seq<Seq<LocatedBatch<B>>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    requests: Seq<Seq<Request>>,
    is_finished: bool,
)
    requires
        pages.len() == requests.len() <= usize::MAX,
        are_pages_of(sent.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(sent, pages, is_finished),
        steps_can_send(
            cutter_definitions(pages.len()),
            pages,
            ranges,
            is_finished,
        ),
        arrives_at_any_worker(ranges, stolen, is_finished),
        steps_can_send(decoder_definitions(pages.len()), stolen, batches, is_finished),
        arrives_at_its_worker(batches, received, is_finished),
    ensures
        rows_are_at_their_reader(requests, received, is_finished),
{
    assert forall|w: int| 0 <= w < received.len() implies {
        &&& are_located_for(#[trigger] received[w], w)
        &&& arrive_once(rows_of_batches(received[w]).to_multiset(), requests[w], is_finished)
    } by {
        let all_ranges = ranges.flatten_alt();
        let all_batches = batches.flatten_alt();
        cutters_send_rows_for_their_worker(sent, pages, ranges, requests, w, is_finished);
        fewer_items_have_fewer_rows(stolen.flatten_alt(), all_ranges, range_rows_for::<R>(w));
        if is_finished {
            fewer_items_have_fewer_rows(all_ranges, stolen.flatten_alt(), range_rows_for::<R>(w));
        }
        decoders_keep_the_reader(stolen, batches, w, is_finished);
        received_items_are_for_the_worker(batches, received, w, is_finished);
        assert forall|i: int| 0 <= i < received[w].len() implies (
        #[trigger] received[w][i]).location.is_right() by {
            assert(received[w].to_multiset().contains(received[w][i]));
            assert(all_batches.to_multiset().contains(received[w][i]));
            let k = all_batches.index_of(received[w][i]);
            each_item_is_in_a_list(batches, k);
            let (v, j) = choose|v: int, j: int|
                0 <= v < batches.len() && 0 <= j < batches[v].len() && #[trigger] batches[v][j]
                    == all_batches[k];
            batches_have_a_reader(pages, ranges, stolen, batches, v, j, is_finished);
        }
        rows_of_batches_for_worker(received[w], w, w);
        fewer_items_have_fewer_rows(received[w], all_batches, batch_rows_for::<B>(w));
        if is_finished {
            items_without_rows_do_not_matter(
                received[w],
                all_batches,
                |batch: LocatedBatch<B>| batch.worker() == w,
                batch_rows_for::<B>(w),
            );
        }
    }
}

/// Whether all that `chain` sends names one of the workers.
pub open spec fn names_a_worker<T: ReturnsToWorker + Send + 'static>(chain: Chain<T>) -> bool {
    forall|sent: Seq<Seq<T>>, w: int, i: int|
        chain.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i < sent[w].len() ==> 0 <= (
        #[trigger] sent[w][i]).worker() < chain.worker_count()
}

/// Every batch names the worker of a range cutter, and knows which rows it has.
proof fn batches_have_a_reader<P: Page, R: DecodeRange, B: Batch>(
    pages: Seq<Seq<P>>,
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    stolen: Seq<Seq<WithInfo<Reader, R>>>,
    batches: Seq<Seq<LocatedBatch<B>>>,
    v: int,
    i: int,
    is_finished: bool,
)
    requires
        pages.len() <= usize::MAX,
        steps_can_send(cutter_definitions(pages.len()), pages, ranges, is_finished),
        arrives_at_any_worker(ranges, stolen, is_finished),
        steps_can_send(decoder_definitions(pages.len()), stolen, batches, is_finished),
        0 <= v < batches.len(),
        0 <= i < batches[v].len(),
    ensures
        0 <= batches[v][i].worker() < pages.len(),
        batches[v][i].location.is_right(),
{
    let decoder = decoder_definitions(pages.len())[v];
    assert(step_can_send(decoder, stolen[v], batches[v], is_finished));
    let history = choose|history: Seq<Taken<WithInfo<Reader, R>, LocatedBatch<B>>>|
        {
            &&& #[trigger] decoder.allows(history, is_finished)
            &&& items_taken(history) == stolen[v]
            &&& items_sent(history) == batches[v]
        };
    let lists = history.map_values(
        |taken: Taken<WithInfo<Reader, R>, LocatedBatch<B>>| taken.sent,
    );
    each_item_is_in_a_list(lists, i);
    let (t, j) = choose|t: int, j: int|
        0 <= t < lists.len() && 0 <= j < lists[t].len() && #[trigger] lists[t][j]
            == lists.flatten_alt()[i];
    assert(are_located_for(history[t].sent, history[t].item.worker()));
    assert(history[t].sent[j].worker() == history[t].item.worker());
    let range = stolen[v][t];
    assert(items_taken(history)[t] == history[t].item);
    a_list_is_part_of_all(stolen, v, t);
    assert(stolen.flatten_alt().to_multiset().contains(range));
    assert(ranges.flatten_alt().to_multiset().contains(range));
    each_item_is_in_a_list(ranges, ranges.flatten_alt().index_of(range));
    let (w, k) = choose|w: int, k: int|
        0 <= w < ranges.len() && 0 <= k < ranges[w].len() && #[trigger] ranges[w][k] == range;
    ranges_name_their_worker(pages, ranges, w, is_finished);
    assert(ranges[w][k].info == (Reader { worker: w as usize }));
}

/// Adds the steps that turn pages into rows. If what comes out is returned to the
/// worker it names, the rows end up at the worker that read them.
pub fn turn_pages_into_rows<
    P: Page + Send + 'static,
    R: DecodeRange + Send + 'static,
    B: Batch + Send + 'static,
    Cutter: Step<P, R, CutsRequests> + 'static,
    Decoder: Step<R, B, SendsRows<R>> + 'static,
>(
    pages: Chain<P>,
    range_cutters: Vec<StepFactory<Cutter>>,
    decoders: Vec<StepFactory<Decoder>>,
    requests: Ghost<Seq<Seq<Request>>>,
) -> (rows: Chain<LocatedBatch<B>>)
    requires
        requests@.len() == pages.worker_count(),
        forall|w: int, i: int|
            0 <= w < requests@.len() && 0 <= i < requests@[w].len() ==> can_be_read(
                #[trigger] requests@[w][i],
            ),
        forall|sent: Seq<Seq<P>>, is_finished: bool| #[trigger]
            pages.can_send(sent, is_finished) ==> are_pages_of(
                sent.flatten_alt(),
                requests@,
                is_finished,
            ),
        range_cutters.len() == pages.worker_count(),
        decoders.len() == pages.worker_count(),
        forall|w: int|
            0 <= w < range_cutters.len() ==> (#[trigger] range_cutters[w]).creates(CutsRequests { worker: w }),
        forall|w: int|
            0 <= w < decoders.len() ==> (#[trigger] decoders[w]).creates(decodes_ranges::<R>()),
    ensures
        rows.worker_count() == pages.worker_count(),
        names_a_worker(rows),
        forall|
            batches: Seq<Seq<LocatedBatch<B>>>,
            received: Seq<Seq<LocatedBatch<B>>>,
            is_finished: bool,
        |
            #[trigger] rows.can_send(batches, is_finished) && #[trigger] arrives_at_its_worker(
                batches,
                received,
                is_finished,
            ) ==> rows_are_at_their_reader(requests@, received, is_finished),
{
    let worker_count = pages.count_workers();
    let ghost cutters = cutter_definitions(worker_count as nat);
    let ghost keeping_decoders = decoder_definitions(worker_count as nat);
    let ghost requests = requests@;
    let mut wrapped_cutters: Vec<StepFactory<AddInfo<Reader, Cutter>>> = Vec::new();
    for range_cutter in iter: range_cutters
        invariant
            iter.seq() == range_cutters@,
            range_cutters.len() == worker_count,
            wrapped_cutters.len() == iter.index(),
            cutters == cutter_definitions(worker_count as nat),
            forall|w: int|
                0 <= w < range_cutters.len() ==> (#[trigger] range_cutters[w]).creates(
                    CutsRequests { worker: w },
                ),
            forall|w: int|
                0 <= w < wrapped_cutters.len() ==> (#[trigger] wrapped_cutters[w]).creates(
                    cutters[w],
                ),
    {
        let worker = wrapped_cutters.len();
        let wrapped = range_cutter.wrap(
            move |step: Cutter| -> (wrapped: AddInfo<Reader, Cutter>)
                requires
                    step.invariant(),
                    step.definition() == (CutsRequests { worker: worker as int }),
                    step.history() == Seq::<Taken<P, R>>::empty(),
                ensures
                    wrapped.invariant(),
                    wrapped.definition() == cutters[worker as int],
                    wrapped.history() == Seq::<Taken<P, WithInfo<Reader, R>>>::empty(),
                { AddInfo::wrap(step, Reader { worker }) },
        );
        wrapped_cutters.push(wrapped);
    }
    let mut wrapped_decoders: Vec<StepFactory<LocateRows<R, B, Decoder>>> = Vec::new();
    for decoder in iter: decoders
        invariant
            iter.seq() == decoders@,
            decoders.len() == worker_count,
            wrapped_decoders.len() == iter.index(),
            forall|w: int|
                0 <= w < decoders.len() ==> (#[trigger] decoders[w]).creates(
                    decodes_ranges::<R>(),
                ),
            forall|w: int|
                0 <= w < wrapped_decoders.len() ==> (#[trigger] wrapped_decoders[w]).creates(
                    LocatesRows {  },
                ),
    {
        let wrapped = decoder.wrap(
            move |step: Decoder| -> (wrapped: LocateRows<R, B, Decoder>)
                requires
                    step.invariant(),
                    step.definition() == decodes_ranges::<R>(),
                    step.history() == Seq::<Taken<R, B>>::empty(),
                ensures
                    wrapped.invariant(),
                    wrapped.definition() == (LocatesRows {  }),
                    wrapped.history() == Seq::<
                        Taken<WithInfo<Reader, R>, LocatedBatch<B>>,
                    >::empty(),
                { LocateRows::wrap(step) },
        );
        wrapped_decoders.push(wrapped);
    }
    let page_channels = pages.return_to_worker();
    proof {
        assert forall|sent: Seq<Seq<P>>, w: int, i: int|
            pages.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies page_channels.can_carry(#[trigger] sent[w][i]) by {
            let all = sent.flatten_alt();
            a_list_is_part_of_all(sent, w, i);
            let k = all.index_of(sent[w][i]);
            assert(0 <= all[k].worker() < worker_count);
        }
        assert forall|sent: Seq<Seq<P>>, read: Seq<Seq<P>>, w: int, i: int|
            sent.len() == worker_count && pages.can_send(sent, false) && #[trigger] page_channels.can_deliver(sent, read, false)
                && 0 <= w < read.len() && 0 <= i < read[w].len() implies StepDefinition::<
            P,
            WithInfo<Reader, R>,
        >::accepts(
            &cutters[w],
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
    let ranges = pages.chain(page_channels, wrapped_cutters, Ghost(cutters));
    let range_channels = ranges.stealable_fifo();
    let rows = ranges.chain(range_channels, wrapped_decoders, Ghost(keeping_decoders));
    proof {
        assert forall|batches: Seq<Seq<LocatedBatch<B>>>, w: int, i: int|
            rows.can_send(batches, false) && 0 <= w < batches.len() && 0 <= i
                < batches[w].len() implies 0 <= (#[trigger] batches[w][i]).worker()
            < rows.worker_count() by {
            let (cut, stolen) = choose|
                cut: Seq<Seq<WithInfo<Reader, R>>>,
                stolen: Seq<Seq<WithInfo<Reader, R>>>,
            |
                {
                    &&& cut.len() == worker_count
                    &&& #[trigger] ranges.can_send(cut, false)
                    &&& #[trigger] arrives_at_any_worker(cut, stolen, false)
                    &&& steps_can_send(keeping_decoders, stolen, batches, false)
                };
            let read = choose|read: Seq<Seq<P>>| #[trigger]
                steps_can_send(cutters, read, cut, false);
            batches_have_a_reader(read, cut, stolen, batches, w, i, false);
        }
        assert forall|
            batches: Seq<Seq<LocatedBatch<B>>>,
            received: Seq<Seq<LocatedBatch<B>>>,
            is_finished: bool,
        |
            #[trigger] rows.can_send(batches, is_finished) && #[trigger] arrives_at_its_worker(
                batches,
                received,
                is_finished,
            ) implies rows_are_at_their_reader(requests, received, is_finished) by {
            let (cut, stolen) = choose|
                cut: Seq<Seq<WithInfo<Reader, R>>>,
                stolen: Seq<Seq<WithInfo<Reader, R>>>,
            |
                {
                    &&& cut.len() == worker_count
                    &&& #[trigger] ranges.can_send(cut, is_finished)
                    &&& #[trigger] arrives_at_any_worker(cut, stolen, is_finished)
                    &&& steps_can_send(keeping_decoders, stolen, batches, is_finished)
                };
            let (sent, read) = choose|sent: Seq<Seq<P>>, read: Seq<Seq<P>>|
                {
                    &&& #[trigger] pages.can_send(sent, is_finished)
                    &&& #[trigger] arrives_at_its_worker(sent, read, is_finished)
                    &&& steps_can_send(cutters, read, cut, is_finished)
                };
            rows_return(sent, read, cut, stolen, batches, received, requests, is_finished);
        }
    }
    rows
}

} // verus!
