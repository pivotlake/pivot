//! A sender that counts the rows of the record batches sent through it, for
//! a query's live stats.

use crate::operations::channels::{Result, Sender};
use arrow_array::RecordBatch;
use std::any::Any;
use std::cell::Cell;
use std::rc::Rc;

/// Sends every item on through `sender`, and adds the rows of each record
/// batch among them to `rows_sent`, which the worker's stats collector reads.
/// Both run on the worker's own thread, so the count is a plain cell.
///
/// An operator is given one only when the query has live stats and the
/// operator sends record batches (see
/// [`BuildContext::count_rows_sent`](crate::BuildContext::count_rows_sent)),
/// so no other operator's sends go through it.
pub(crate) struct RowCountingSender<O> {
    pub(crate) sender: Box<dyn Sender<O>>,
    pub(crate) rows_sent: Rc<Cell<u64>>,
}

impl<O: 'static> Sender<O> for RowCountingSender<O> {
    fn send(&mut self, item: O) -> Result<()> {
        // `O` is `RecordBatch` wherever this sender is used; the type is
        // generic only because the operators it is given to are.
        if let Some(batch) = (&item as &dyn Any).downcast_ref::<RecordBatch>() {
            self.rows_sent
                .set(self.rows_sent.get() + batch.num_rows() as u64);
        }
        self.sender.send(item)
    }
}
