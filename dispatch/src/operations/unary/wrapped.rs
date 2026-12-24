//! Put a transform inside another one, for example to take something off each
//! item before the inner transform sees it and to add it to what that sends.

use super::{BuiltUnary, Unary, UnaryFactory};
use crate::{Built, OperatorBuildContext};
use std::marker::PhantomData;

/// Builds a transform and hands it to `wrap`, which returns the transform to run
/// in its place. Created by [`UnaryFactory::wrap`].
pub struct WrappedUnaryFactory<UF, F, I, O> {
    factory: UF,
    wrap: F,
    _phantom: PhantomData<fn(I) -> O>,
}

impl<UF, F, I, O> WrappedUnaryFactory<UF, F, I, O> {
    pub(super) fn new(factory: UF, wrap: F) -> Self {
        Self {
            factory,
            wrap,
            _phantom: PhantomData,
        }
    }
}

impl<I, O, OuterI, OuterO, UF, F, Outer> UnaryFactory<OuterI, OuterO>
    for WrappedUnaryFactory<UF, F, I, O>
where
    I: 'static,
    O: 'static,
    UF: UnaryFactory<I, O>,
    F: FnOnce(UF::Unary) -> Outer + Send + 'static,
    Outer: Unary<OuterI, OuterO>,
{
    type Unary = Outer;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Outer> {
        let Built { inner, evictor } = self.factory.build_unary(context);
        Built {
            inner: (self.wrap)(inner),
            evictor,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::api::BuildContext;
    use crate::io::OperatorIO;
    use crate::operations::channels::{self, Sender};
    use crate::operations::unary::test_utils::run_unary;
    use crate::operations::unary::{MapFactory, Result, Unary, UnaryFactory};

    /// Takes a label off each item and puts it on what `inner` sends.
    struct KeepLabel<U> {
        inner: U,
    }

    struct LabelSender<'a, O> {
        label: &'static str,
        sender: &'a mut dyn Sender<(&'static str, O)>,
    }

    impl<O> Sender<O> for LabelSender<'_, O> {
        fn send(&mut self, item: O) -> channels::Result<()> {
            self.sender.send((self.label, item))
        }
    }

    impl<I, O, U: Unary<I, O>> Unary<(&'static str, I), (&'static str, O)> for KeepLabel<U> {
        fn consume(
            &mut self,
            (label, item): (&'static str, I),
            sender: &mut dyn Sender<(&'static str, O)>,
            io: &mut OperatorIO,
        ) -> Result<()> {
            self.inner
                .consume(item, &mut LabelSender { label, sender }, io)
        }
    }

    #[test]
    fn wrapped_transform_runs_inside_the_outer_one() {
        let context = BuildContext::new(0).create_next_operator_context(None);
        let labeled = MapFactory(|number: i32| Ok(number * 2))
            .wrap(|inner| KeepLabel { inner })
            .build_unary(&context)
            .inner;

        let sent = run_unary(labeled, vec![("a", 1), ("b", 2)]);

        assert_eq!(sent, vec![("a", 2), ("b", 4)]);
    }
}
