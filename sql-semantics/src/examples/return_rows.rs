//! Sets up a scan whose rows go back to the worker that read them.
//!
//! Any worker may decode a range of rows. So the range cutter is wrapped to put
//! the number of its worker on every range, and the decoder to carry it over to
//! the rows.

use super::carry_info::{AddInfo, KeepInfo};
use crate::batch::Batch;
use crate::chain::{Chain, ReturnsToWorker, StepFactory};
#[cfg(verus_only)]
use crate::chain::{arrives_at_any_worker, arrives_at_its_worker, step_can_send, steps_can_send};
#[cfg(verus_only)]
use crate::row_bags::{
    fewer_items_have_fewer_rows, items_without_rows_do_not_matter, rows_of_both, rows_of_items,
    rows_of_lists,
};
use crate::scan_steps::{CutsReads, DecodeRange, Page};
#[cfg(verus_only)]
use crate::scan_steps::{
    are_whole_reads, decodes_ranges, reads_of_pages, rows_of_ranges, rows_of_reads,
};
#[cfg(verus_only)]
use crate::step::{AddsInfo, KeepsInfo};
use crate::step::{SendsRows, Step, WithInfo};
#[cfg(verus_only)]
use crate::step::{
    StepDefinition, Taken, all_have_info, all_rows, items_sent, items_taken, without_info,
};
#[cfg(verus_only)]
use crate::value::Rows;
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

/// Whether each worker received exactly the rows of its own reads in `batches`,
/// where `pages[w]` are the pages worker `w` read. Until the scan is finished some
/// can be missing.
pub open spec fn rows_are_at_their_reader<P: Page, B: Batch>(
    pages: Seq<Seq<P>>,
    batches: Seq<Seq<WithInfo<Reader, B>>>,
    is_finished: bool,
) -> bool {
    forall|w: int|
        0 <= w < batches.len() ==> {
            let received = all_rows(without_info(#[trigger] batches[w])).to_multiset();
            let asked_for = rows_of_reads(reads_of_pages(pages[w]));
            &&& received.subset_of(asked_for)
            &&& is_finished && are_whole_reads(pages[w]) ==> received == asked_for
        }
}

/// What the wrapped range cutters do, by worker.
pub open spec fn cutter_definitions(worker_count: nat) -> Seq<AddsInfo<Reader, CutsReads>> {
    Seq::new(
        worker_count,
        |w: int| AddsInfo { info: Reader { worker: w as usize }, definition: CutsReads {  } },
    )
}

pub open spec fn decoder_definition<R: DecodeRange>() -> KeepsInfo<SendsRows<R>> {
    KeepsInfo { definition: decodes_ranges::<R>() }
}

/// What the wrapped decoders do, by worker.
pub open spec fn decoder_definitions<R: DecodeRange>(worker_count: nat) -> Seq<
    KeepsInfo<SendsRows<R>>,
> {
    Seq::new(worker_count, |w: int| decoder_definition::<R>())
}

/// The rows of `range` if worker `w` read them.
spec fn range_rows_for<R: DecodeRange>(w: int) -> spec_fn(WithInfo<Reader, R>) -> Rows {
    |range: WithInfo<Reader, R>|
        if range.worker() == w {
            range.item.rows().to_multiset()
        } else {
            Multiset::empty()
        }
}

/// The rows of `batch` if worker `w` read them.
spec fn batch_rows_for<B: Batch>(w: int) -> spec_fn(WithInfo<Reader, B>) -> Rows {
    |batch: WithInfo<Reader, B>|
        if batch.worker() == w {
            batch.item.rows().to_multiset()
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

/// Each worker's range cutter sends the rows of that worker's reads, and nothing for
/// another worker.
proof fn cutters_send_rows_for_their_worker<P: Page, R: DecodeRange>(
    pages: Seq<Seq<P>>,
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    w: int,
    is_finished: bool,
)
    requires
        pages.len() <= usize::MAX,
        steps_can_send(
            cutter_definitions(pages.len()),
            pages,
            ranges,
            is_finished,
        ),
        0 <= w < pages.len(),
    ensures
        ({
            let rows = rows_of_items(ranges.flatten_alt(), range_rows_for::<R>(w));
            let asked_for = rows_of_reads(reads_of_pages(pages[w]));
            &&& rows.subset_of(asked_for)
            &&& is_finished && are_whole_reads(pages[w]) ==> rows == asked_for
        }),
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
}

proof fn rows_of_ranges_for_worker<R: DecodeRange>(ranges: Seq<WithInfo<Reader, R>>, w: int)
    requires
        0 <= w <= usize::MAX,
        all_have_info(ranges, Reader { worker: w as usize }),
    ensures
        rows_of_items(ranges, range_rows_for::<R>(w)) == rows_of_ranges(without_info(ranges)),
    decreases ranges.len(),
{
    if ranges.len() > 0 {
        assert(ranges[ranges.len() - 1].info.worker == w);
        assert forall|i: int| 0 <= i < ranges.len() - 1 implies (
        #[trigger] ranges.drop_last()[i]).info == (Reader { worker: w as usize }) by {
            assert(ranges[i].info.worker == w);
        }
        rows_of_ranges_for_worker(ranges.drop_last(), w);
        assert(without_info(ranges).drop_last() =~= without_info(ranges.drop_last()));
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

/// What `batches` with info of worker `reader` hold for worker `w`.
proof fn rows_of_batches_for_worker<B: Batch>(
    batches: Seq<WithInfo<Reader, B>>,
    reader: Reader,
    w: int,
)
    requires
        all_have_info(batches, reader),
    ensures
        rows_of_items(batches, batch_rows_for::<B>(w)) == if reader.worker == w {
            all_rows(without_info(batches)).to_multiset()
        } else {
            Multiset::empty()
        },
    decreases batches.len(),
{
    let plain = without_info(batches);
    if batches.len() == 0 {
        assert(all_rows(plain) =~= Seq::empty());
        assert(all_rows(plain).to_multiset() =~= Multiset::empty());
    } else {
        let earlier = batches.drop_last();
        let rows = |plain: Seq<B>| plain.map_values(|batch: B| batch.rows());
        assert(batches[batches.len() - 1].info == reader);
        assert forall|i: int| 0 <= i < earlier.len() implies (#[trigger] earlier[i]).info
            == reader by {
            assert(batches[i].info == reader);
        }
        rows_of_batches_for_worker(earlier, reader, w);
        assert(rows(plain).drop_last() =~= rows(without_info(earlier)));
        assert(all_rows(plain) =~= all_rows(without_info(earlier)) + plain.last().rows());
        vstd::seq_lib::lemma_multiset_commutative(
            all_rows(without_info(earlier)),
            plain.last().rows(),
        );
        assert(rows_of_items(batches, batch_rows_for::<B>(w)) =~= if reader.worker == w {
            all_rows(plain).to_multiset()
        } else {
            Multiset::empty()
        });
    }
}

/// A decoder sends the rows of the ranges it took in, for the same worker.
proof fn a_decoder_keeps_the_reader<R: DecodeRange, B: Batch>(
    history: Seq<Taken<WithInfo<Reader, R>, WithInfo<Reader, B>>>,
    w: int,
    is_finished: bool,
)
    requires
        decoder_definition::<R>().allows(history, is_finished),
    ensures
        ({
            let sent = rows_of_items(items_sent(history), batch_rows_for::<B>(w));
            let taken = rows_of_items(items_taken(history), range_rows_for::<R>(w));
            &&& sent.subset_of(taken)
            &&& is_finished ==> sent == taken
        }),
    decreases history.len(),
{
    let hide = |taken: Taken<WithInfo<Reader, R>, WithInfo<Reader, B>>|
        Taken { item: taken.item.item, sent: without_info(taken.sent) };
    let hidden = history.map_values(hide);
    if history.len() > 0 {
        let last = history.len() - 1;
        let earlier = history.drop_last();
        let taken = history[last];
        assert forall|i: int| 0 <= i < earlier.len() implies {
            &&& all_have_info((#[trigger] earlier[i]).sent, earlier[i].item.info)
            &&& all_rows(without_info(earlier[i].sent)) == earlier[i].item.item.rows()
        } by {
            assert(earlier[i] == history[i]);
            assert(hidden[i] == hide(history[i]));
        }
        assert(decoder_definition::<R>().allows(earlier, true)) by {
            let earlier_hidden = earlier.map_values(hide);
            assert forall|i: int| 0 <= i < earlier_hidden.len() implies all_rows(
                (#[trigger] earlier_hidden[i]).sent,
            ) == earlier_hidden[i].item.rows() by {
                assert(earlier_hidden[i] == hide(earlier[i]));
            }
        }
        a_decoder_keeps_the_reader(earlier, w, true);
        assert(hidden[last] == hide(taken));
        let rows = all_rows(without_info(taken.sent));
        let all = taken.item.item.rows();
        rows_of_batches_for_worker(taken.sent, taken.item.info, w);
        assert(rows.to_multiset().subset_of(all.to_multiset())) by {
            if rows != all {
                assert(all =~= rows + all.skip(rows.len() as int));
                vstd::seq_lib::lemma_multiset_commutative(rows, all.skip(rows.len() as int));
            }
        }
        let sent_of = |taken: Taken<WithInfo<Reader, R>, WithInfo<Reader, B>>| taken.sent;
        assert(history.map_values(sent_of).drop_last() =~= earlier.map_values(sent_of));
        assert(items_sent(history) == items_sent(earlier) + taken.sent);
        rows_of_both(items_sent(earlier), taken.sent, batch_rows_for::<B>(w));
        assert(items_taken(history).drop_last() =~= items_taken(earlier));
    }
}

/// All decoders together send the rows of all ranges, for the same workers.
proof fn decoders_keep_the_reader<R: DecodeRange, B: Batch>(
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    batches: Seq<Seq<WithInfo<Reader, B>>>,
    w: int,
    is_finished: bool,
)
    requires
        steps_can_send(
            decoder_definitions::<R>(ranges.len()),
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
        let definitions = decoder_definitions::<R>(ranges.len());
        let earlier = decoder_definitions::<R>(last as nat);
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
        let history = choose|history: Seq<Taken<WithInfo<Reader, R>, WithInfo<Reader, B>>>|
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

/// The rows of a read end up at the worker that read them.
proof fn rows_return<P: Page, R: DecodeRange, B: Batch>(
    pages: Seq<Seq<P>>,
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    stolen: Seq<Seq<WithInfo<Reader, R>>>,
    batches: Seq<Seq<WithInfo<Reader, B>>>,
    received: Seq<Seq<WithInfo<Reader, B>>>,
    is_finished: bool,
)
    requires
        pages.len() <= usize::MAX,
        steps_can_send(
            cutter_definitions(pages.len()),
            pages,
            ranges,
            is_finished,
        ),
        arrives_at_any_worker(ranges, stolen, is_finished),
        steps_can_send(
            decoder_definitions::<R>(pages.len()),
            stolen,
            batches,
            is_finished,
        ),
        arrives_at_its_worker(batches, received, is_finished),
    ensures
        rows_are_at_their_reader(pages, received, is_finished),
{
    assert forall|w: int| 0 <= w < received.len() implies {
        let rows = all_rows(without_info(#[trigger] received[w])).to_multiset();
        let asked_for = rows_of_reads(reads_of_pages(pages[w]));
        &&& rows.subset_of(asked_for)
        &&& is_finished && are_whole_reads(pages[w]) ==> rows == asked_for
    } by {
        let all_ranges = ranges.flatten_alt();
        let all_batches = batches.flatten_alt();
        cutters_send_rows_for_their_worker(pages, ranges, w, is_finished);
        fewer_items_have_fewer_rows(stolen.flatten_alt(), all_ranges, range_rows_for::<R>(w));
        if is_finished {
            fewer_items_have_fewer_rows(all_ranges, stolen.flatten_alt(), range_rows_for::<R>(w));
        }
        decoders_keep_the_reader(stolen, batches, w, is_finished);
        received_items_are_for_the_worker(batches, received, w, is_finished);
        assert(all_have_info(received[w], Reader { worker: w as usize })) by {
            assert forall|i: int| 0 <= i < received[w].len() implies (
            #[trigger] received[w][i]).info == (Reader { worker: w as usize }) by {
                assert(received[w][i].worker() == w);
            }
        }
        rows_of_batches_for_worker(received[w], Reader { worker: w as usize }, w);
        fewer_items_have_fewer_rows(received[w], all_batches, batch_rows_for::<B>(w));
        if is_finished {
            items_without_rows_do_not_matter(
                received[w],
                all_batches,
                |batch: WithInfo<Reader, B>| batch.worker() == w,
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

/// Every batch names the worker of a range cutter.
proof fn batches_name_a_worker<P: Page, R: DecodeRange, B: Batch>(
    pages: Seq<Seq<P>>,
    ranges: Seq<Seq<WithInfo<Reader, R>>>,
    stolen: Seq<Seq<WithInfo<Reader, R>>>,
    batches: Seq<Seq<WithInfo<Reader, B>>>,
    v: int,
    i: int,
)
    requires
        pages.len() <= usize::MAX,
        steps_can_send(cutter_definitions(pages.len()), pages, ranges, false),
        arrives_at_any_worker(ranges, stolen, false),
        steps_can_send(decoder_definitions::<R>(pages.len()), stolen, batches, false),
        0 <= v < batches.len(),
        0 <= i < batches[v].len(),
    ensures
        0 <= batches[v][i].worker() < pages.len(),
{
    let decoder = decoder_definitions::<R>(pages.len())[v];
    assert(step_can_send(decoder, stolen[v], batches[v], false));
    let history = choose|history: Seq<Taken<WithInfo<Reader, R>, WithInfo<Reader, B>>>|
        {
            &&& #[trigger] decoder.allows(history, false)
            &&& items_taken(history) == stolen[v]
            &&& items_sent(history) == batches[v]
        };
    let lists = history.map_values(
        |taken: Taken<WithInfo<Reader, R>, WithInfo<Reader, B>>| taken.sent,
    );
    each_item_is_in_a_list(lists, i);
    let (t, j) = choose|t: int, j: int|
        0 <= t < lists.len() && 0 <= j < lists[t].len() && #[trigger] lists[t][j]
            == lists.flatten_alt()[i];
    assert(all_have_info(history[t].sent, history[t].item.info));
    assert(history[t].sent[j].info == history[t].item.info);
    let range = stolen[v][t];
    assert(items_taken(history)[t] == history[t].item);
    a_list_is_part_of_all(stolen, v, t);
    assert(stolen.flatten_alt().to_multiset().contains(range));
    assert(ranges.flatten_alt().to_multiset().contains(range));
    each_item_is_in_a_list(ranges, ranges.flatten_alt().index_of(range));
    let (w, k) = choose|w: int, k: int|
        0 <= w < ranges.len() && 0 <= k < ranges[w].len() && #[trigger] ranges[w][k] == range;
    ranges_name_their_worker(pages, ranges, w, false);
    assert(ranges[w][k].info == (Reader { worker: w as usize }));
}

/// Adds the steps that turn pages into rows. If what comes out is returned to the
/// worker it names, the rows end up at the worker that read them.
pub fn turn_pages_into_rows<
    P: Page + Send + 'static,
    R: DecodeRange + Send + 'static,
    B: Batch + Send + 'static,
    Cutter: Step<P, R, CutsReads> + 'static,
    Decoder: Step<R, B, SendsRows<R>> + 'static,
>(
    pages: Chain<P>,
    range_cutters: Vec<StepFactory<Cutter>>,
    decoders: Vec<StepFactory<Decoder>>,
) -> (rows: Chain<WithInfo<Reader, B>>)
    requires
        names_a_worker(pages),
        range_cutters.len() == pages.worker_count(),
        decoders.len() == pages.worker_count(),
        forall|w: int|
            0 <= w < range_cutters.len() ==> (#[trigger] range_cutters[w]).creates(CutsReads {  }),
        forall|w: int|
            0 <= w < decoders.len() ==> (#[trigger] decoders[w]).creates(decodes_ranges::<R>()),
    ensures
        rows.worker_count() == pages.worker_count(),
        names_a_worker(rows),
        forall|
            batches: Seq<Seq<WithInfo<Reader, B>>>,
            received: Seq<Seq<WithInfo<Reader, B>>>,
            is_finished: bool,
        |
            #[trigger] rows.can_send(batches, is_finished) && #[trigger] arrives_at_its_worker(
                batches,
                received,
                is_finished,
            ) ==> exists|sent: Seq<Seq<P>>, read: Seq<Seq<P>>|
                {
                    &&& #[trigger] pages.can_send(sent, is_finished)
                    &&& #[trigger] arrives_at_its_worker(sent, read, is_finished)
                    &&& rows_are_at_their_reader(read, received, is_finished)
                },
{
    let worker_count = pages.count_workers();
    let ghost cutters = cutter_definitions(worker_count as nat);
    let ghost keeping_decoders = decoder_definitions::<R>(worker_count as nat);
    let mut wrapped_cutters: Vec<StepFactory<AddInfo<Reader, Cutter>>> = Vec::new();
    for range_cutter in iter: range_cutters
        invariant
            iter.seq() == range_cutters@,
            range_cutters.len() == worker_count,
            wrapped_cutters.len() == iter.index(),
            cutters == cutter_definitions(worker_count as nat),
            forall|w: int|
                0 <= w < range_cutters.len() ==> (#[trigger] range_cutters[w]).creates(
                    CutsReads {  },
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
                    step.definition() == (CutsReads {  }),
                    step.history() == Seq::<Taken<P, R>>::empty(),
                ensures
                    wrapped.invariant(),
                    wrapped.definition() == cutters[worker as int],
                    wrapped.history() == Seq::<Taken<P, WithInfo<Reader, R>>>::empty(),
                { AddInfo::wrap(step, Reader { worker }) },
        );
        wrapped_cutters.push(wrapped);
    }
    let mut wrapped_decoders: Vec<StepFactory<KeepInfo<Reader, R, B, Decoder>>> = Vec::new();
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
                    decoder_definition::<R>(),
                ),
    {
        let wrapped = decoder.wrap(
            move |step: Decoder| -> (wrapped: KeepInfo<Reader, R, B, Decoder>)
                requires
                    step.invariant(),
                    step.definition() == decodes_ranges::<R>(),
                    step.history() == Seq::<Taken<R, B>>::empty(),
                ensures
                    wrapped.invariant(),
                    wrapped.definition() == decoder_definition::<R>(),
                    wrapped.history() == Seq::<
                        Taken<WithInfo<Reader, R>, WithInfo<Reader, B>>,
                    >::empty(),
                { KeepInfo::wrap(step) },
        );
        wrapped_decoders.push(wrapped);
    }
    let page_channels = pages.return_to_worker();
    let ranges = pages.chain(page_channels, wrapped_cutters, Ghost(cutters));
    let range_channels = ranges.stealable_fifo();
    let rows = ranges.chain(range_channels, wrapped_decoders, Ghost(keeping_decoders));
    proof {
        assert forall|batches: Seq<Seq<WithInfo<Reader, B>>>, w: int, i: int|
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
            batches_name_a_worker(read, cut, stolen, batches, w, i);
        }
        assert forall|
            batches: Seq<Seq<WithInfo<Reader, B>>>,
            received: Seq<Seq<WithInfo<Reader, B>>>,
            is_finished: bool,
        |
            #[trigger] rows.can_send(batches, is_finished) && #[trigger] arrives_at_its_worker(
                batches,
                received,
                is_finished,
            ) implies exists|sent: Seq<Seq<P>>, read: Seq<Seq<P>>|
            {
                &&& #[trigger] pages.can_send(sent, is_finished)
                &&& #[trigger] arrives_at_its_worker(sent, read, is_finished)
                &&& rows_are_at_their_reader(read, received, is_finished)
            } by {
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
            rows_return(read, cut, stolen, batches, received, is_finished);
        }
    }
    rows
}

} // verus!
