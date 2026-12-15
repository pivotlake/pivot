//! A channel backed by one queue shared by every worker in a dataflow stage.
//!
//! [`stealable`](super::stealable()) gives each worker a local deque; another
//! worker checks that deque only during its idle-time steal pass. This channel
//! instead places every message in a common queue, so normal receive polling by
//! any worker can claim it. It is useful when one producer creates expensive
//! work that should be distributed immediately.
//!
//! The common queue introduces contention and does not preserve producer
//! locality. Callers should therefore reserve it for work large enough to
//! justify those costs.

use crate::operations::channels;
use crate::operations::channels::{ChannelFactory, Receiver, RootChannelFactory, Sender};
use crate::waker::worker_waker;
use crossbeam_deque::{Injector, Steal};
use std::sync::Arc;

/// Builds one worker's sender and receiver for the shared queue.
pub struct SharedWorkQueueChannelFactory<T: Send> {
    queue: Arc<Injector<T>>,
    receive: bool,
    /// Whether a send also wakes a worker that waits for its IO.
    wakes_io_waiters: bool,
}

// `Injector<T>` is shared through the `Arc`, so cloning the factory needs no
// `T: Clone`, which a derive would ask for.
impl<T: Send> Clone for SharedWorkQueueChannelFactory<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            receive: self.receive,
            wakes_io_waiters: self.wakes_io_waiters,
        }
    }
}

impl<T: Send> SharedWorkQueueChannelFactory<T> {
    /// This worker contributes work but leaves it for the other receivers.
    pub fn send_only(&mut self) {
        self.receive = false;
    }

    fn into_receiver(self) -> SharedWorkQueueReceiver<T> {
        SharedWorkQueueReceiver {
            queue: self.receive.then_some(self.queue),
        }
    }

    /// A sender into the queue, for an operator that sends to it beside its
    /// own output channel.
    pub fn build_sender(&self) -> SharedWorkQueueSender<T> {
        SharedWorkQueueSender {
            queue: self.queue.clone(),
            wakes_io_waiters: self.wakes_io_waiters,
        }
    }
}

/// The receiving side alone, for an operator that takes from the queue beside
/// its own input channel.
impl<T: Send + 'static> RootChannelFactory<T> for SharedWorkQueueChannelFactory<T> {
    type Receiver = SharedWorkQueueReceiver<T>;

    fn build(self, _context: &crate::OperatorBuildContext) -> Self::Receiver {
        self.into_receiver()
    }
}

impl<T: Send + 'static> ChannelFactory<T> for SharedWorkQueueChannelFactory<T> {
    type Sender = SharedWorkQueueSender<T>;
    type Receiver = SharedWorkQueueReceiver<T>;

    fn build(self) -> (Self::Sender, Self::Receiver) {
        (self.build_sender(), self.into_receiver())
    }
}

pub struct SharedWorkQueueSender<T> {
    queue: Arc<Injector<T>>,
    wakes_io_waiters: bool,
}

impl<T> Sender<T> for SharedWorkQueueSender<T> {
    fn send(&mut self, item: T) -> channels::Result<()> {
        self.queue.push(item);
        if self.wakes_io_waiters {
            worker_waker().notify_one_waiting();
        } else {
            worker_waker().notify_one();
        }
        Ok(())
    }
}

pub struct SharedWorkQueueReceiver<T> {
    /// Absent on a worker that only sends to the queue.
    queue: Option<Arc<Injector<T>>>,
}

impl<T> Receiver<T> for SharedWorkQueueReceiver<T> {
    fn is_empty(&self) -> bool {
        self.queue.as_ref().is_none_or(|queue| queue.is_empty())
    }

    fn try_recv(&self) -> Option<T> {
        let queue = self.queue.as_ref()?;
        loop {
            match queue.steal() {
                Steal::Success(item) => return Some(item),
                Steal::Retry => continue,
                Steal::Empty => return None,
            }
        }
    }

    /// `try_recv` already reaches every message in this channel.
    fn steal(&self) -> Option<T> {
        None
    }
}

/// Creates `worker_count` endpoints backed by one queue.
pub fn shared_work_queue<T: Send>(
    worker_count: usize,
) -> impl IntoIterator<Item = SharedWorkQueueChannelFactory<T>> {
    let queue = Arc::new(Injector::new());
    (0..worker_count).map(move |_| SharedWorkQueueChannelFactory {
        queue: queue.clone(),
        receive: true,
        wakes_io_waiters: false,
    })
}

/// Creates `worker_count` endpoints backed by one queue, whose sends also
/// wake a worker that waits for its IO when no worker is parked.
///
/// For a dataflow whose workers all keep IO in flight that takes long, such
/// as uploads: an idle worker of it waits for its IO instead of parking, and
/// would otherwise sleep until that IO completes while work sits in the
/// queue. Waking it costs a system call, which the work has to be worth.
pub fn shared_work_queue_waking_io_waiters<T: Send>(
    worker_count: usize,
) -> impl IntoIterator<Item = SharedWorkQueueChannelFactory<T>> {
    let queue = Arc::new(Injector::new());
    (0..worker_count).map(move |_| SharedWorkQueueChannelFactory {
        queue: queue.clone(),
        receive: true,
        wakes_io_waiters: true,
    })
}

#[cfg(test)]
mod tests {
    use super::shared_work_queue;
    use crate::{ChannelFactory, Receiver, Sender};

    #[test]
    fn send_only_worker_leaves_jobs_for_other_workers() {
        crate::waker::install_test_worker_waker();
        let mut endpoints = shared_work_queue(2).into_iter();
        let mut producer = endpoints.next().unwrap();
        producer.send_only();
        let (mut sender, producer_input) = producer.build();
        let (_, consumer_input) = endpoints.next().unwrap().build();

        sender.send(42).unwrap();

        assert!(producer_input.is_empty());
        assert_eq!(producer_input.try_recv(), None);
        assert_eq!(consumer_input.try_recv(), Some(42));
    }
}
