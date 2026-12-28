//! What the proofs take for granted about the channels between two operators.

use dispatch::{
    ChannelFactory, Dispatch, MapFactory, NodeIdOutput, Topology, fan_in, node_work_queue,
    shared_work_queue, shared_work_queue_waking_io_waiters, stealable, to_single_worker_mpsc,
    values_input,
};
use std::thread;

const WORKER_COUNT: usize = 4;
const ITEM_COUNT: usize = 20_000;
const NODE_COUNT: usize = 2;

/// An item, with the worker that sent it and how many items that worker sent before.
#[derive(Clone, Copy)]
struct SentItem {
    item: usize,
    sender: usize,
    position: usize,
}

impl NodeIdOutput for SentItem {
    fn node_id(&self) -> usize {
        self.item % NODE_COUNT
    }
}

/// Operators that count the items of each worker.
fn count_sent_items()
-> Vec<MapFactory<impl FnMut(usize) -> dispatch::UnaryResult<SentItem> + Send + 'static>> {
    let create_counter = |sender| {
        let mut sent_before = 0;
        MapFactory(move |item| {
            let position = sent_before;
            sent_before += 1;
            Ok(SentItem {
                item,
                sender,
                position,
            })
        })
    };
    (0..WORKER_COUNT).map(create_counter).collect()
}

/// Sends items from all workers through `channels`, and returns what each worker got, in order.
fn send_through<C: ChannelFactory<SentItem> + 'static>(channels: Vec<C>) -> Vec<Vec<SentItem>> {
    let dispatch = Dispatch::spin_up(WORKER_COUNT, 512, None);
    let topology = dispatch.dispatcher().topology();
    let receivers = (0..WORKER_COUNT).map(|receiver| MapFactory(move |sent| Ok((receiver, sent))));

    let chain = values_input(dispatch.dispatcher(), 0..ITEM_COUNT)
        .chain(stealable(topology), count_sent_items())
        .chain(channels, receivers.collect());
    let arrived = chain.collect().unwrap();

    dispatch.exit();
    let mut received = vec![Vec::new(); WORKER_COUNT];
    for (receiver, sent) in arrived {
        received[receiver].push(sent);
    }
    received
}

fn has_each_item_once(received: impl IntoIterator<Item = SentItem>) -> bool {
    let mut items: Vec<_> = received.into_iter().map(|sent| sent.item).collect();
    items.sort();
    items.into_iter().eq(0..ITEM_COUNT)
}

fn has_each_sender_in_order(received: &[SentItem]) -> bool {
    (0..WORKER_COUNT).all(|sender| {
        let of_sender = received.iter().filter(|sent| sent.sender == sender);
        of_sender.map(|sent| sent.position).is_sorted()
    })
}

#[test]
fn one_worker_gets_the_items_of_each_sender_in_order() {
    let target = 2;

    let both_received = [
        send_through(to_single_worker_mpsc(WORKER_COUNT, target)),
        send_through(fan_in(WORKER_COUNT, target)),
    ];

    for received in both_received {
        assert!(has_each_item_once(received[target].clone()));
        assert!(has_each_sender_in_order(&received[target]));
    }
}

#[test]
fn a_shared_queue_brings_each_item_to_one_worker() {
    let both_received = [
        send_through(shared_work_queue(WORKER_COUNT)),
        send_through(shared_work_queue_waking_io_waiters(WORKER_COUNT)),
    ];

    for received in both_received {
        assert!(has_each_item_once(received.concat()));
    }
}

#[test]
fn node_queues_bring_items_to_workers_on_their_node() {
    let topology = Topology {
        workers_per_node: WORKER_COUNT / NODE_COUNT,
        node_count: NODE_COUNT,
    };

    let received = send_through(node_work_queue(topology));

    assert!(has_each_item_once(received.concat()));
    for (worker, items) in received.into_iter().enumerate() {
        let node = topology.node_of_worker(worker);
        assert!(items.iter().all(|sent| sent.node_id() == node));
    }
}

#[test]
fn an_operator_on_one_worker_gets_all_items() {
    let dispatch = Dispatch::spin_up(WORKER_COUNT, 512, None);
    let dispatcher = dispatch.dispatcher();
    let worker = dispatcher.next_worker();
    let note_thread = MapFactory(|sent: SentItem| Ok((thread::current().id(), sent)));

    let chain = values_input(dispatcher, 0..ITEM_COUNT)
        .chain(stealable(dispatcher.topology()), count_sent_items())
        .chain_on_single_worker(worker, note_thread);
    let arrived = chain.collect().unwrap();

    dispatch.exit();
    let (threads, received): (Vec<_>, Vec<_>) = arrived.into_iter().unzip();
    assert!(worker < WORKER_COUNT);
    assert!(threads.iter().all(|thread| *thread == threads[0]));
    assert!(has_each_item_once(received.clone()));
    assert!(has_each_sender_in_order(&received));
}
