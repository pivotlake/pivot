//! Factories that produce [`UnaryOperator`]s during the build step.
//!
//! Two factory types:
//!
//! - [`UnaryOperatorFactory`] — Chains a head factory (`OP`) with a [`UnaryFactory`] and
//!   a [`ChannelFactory`]. When built, it creates the channel, builds the head (passing
//!   it the channel's sender), and creates a [`UnaryOperator`] reading from the channel's
//!   receiver and writing to the downstream sender.
//!
//! - [`RootUnaryOperatorFactory`] — Same but for the root of a dataflow (no head).
//!   Uses a [`RootChannelFactory`] that only produces a receiver (the sender lives
//!   externally, e.g. a shared injector queue).

use crate::Identifier;
use crate::api::OperatorGraphBuilder;
use crate::api::{BuildContext, OperatorBuildContext, OperatorFactory};
use crate::operations::Built;
use crate::operations::channels::ChannelFactory;
use crate::operations::channels::{RootChannelFactory, Sender};
use crate::operations::unary::{Unary, UnaryOperator, WrappedUnaryFactory};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

/// A built [`Unary`] and its optional evictor; see [`Built`].
pub type BuiltUnary<U> = Built<U>;

/// Creates a [`Unary`] transform instance. Consumed once per worker during the build step.
pub trait UnaryFactory<I, O>: Send + 'static {
    type Unary: Unary<I, O>;

    /// Build the transform, as [`Built::new`] or, when it keeps ring slots
    /// outside the caches, [`Built::with_evictor`]. `context` says which
    /// operator of which dataflow the transform is, and hands out the sender
    /// of that operator's custom stats; most transforms ignore it.
    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary>;

    /// A factory of the transform `wrap` returns, which is given the one this
    /// factory builds. The two can take in and send different types, so an outer
    /// transform can carry something the inner one does not know about.
    fn wrap<Outer, F>(self, wrap: F) -> WrappedUnaryFactory<Self, F, I, O>
    where
        Self: Sized,
        F: FnOnce(Self::Unary) -> Outer + Send + 'static,
    {
        WrappedUnaryFactory::new(self, wrap)
    }
}

/// An [`OperatorFactory`] that chains a head factory with a unary stage.
///
/// Type parameters:
/// - `I` — input type (what this operator reads from its channel)
/// - `O` — output type (what this operator sends downstream)
/// - `UF` — the [`UnaryFactory`] that creates the transform
/// - `C` — the [`ChannelFactory`] connecting the head to this operator
/// - `OP` — the head's [`OperatorFactory`] (upstream)
///
/// When [`build`](OperatorFactory::build) is called:
/// 1. The channel factory produces `(tx, rx)`
/// 2. The head is built with `tx` as its output sender
/// 3. A [`UnaryOperator`] is created with the `UF`'s transform, `rx`, and the downstream sender
pub struct UnaryOperatorFactory<
    I,
    O,
    UF: UnaryFactory<I, O>,
    C: ChannelFactory<I>,
    OP: OperatorFactory<I>,
> {
    head: OP,
    siblings_left: Arc<AtomicUsize>,
    unary_factory: UF,
    channel_factory: C,
    /// The plan node the operator is created for (see
    /// [`OperatorDescription::plan_node_id`](crate::OperatorDescription::plan_node_id)).
    plan_node_id: Option<Identifier>,
    _phantom: std::marker::PhantomData<fn(I) -> O>,
}

impl<I, O, UF: UnaryFactory<I, O>, C: ChannelFactory<I>, OP: OperatorFactory<I>>
    UnaryOperatorFactory<I, O, UF, C, OP>
{
    pub fn new(
        head: OP,
        unary_factory: UF,
        channel_factory: C,
        siblings_left: Arc<AtomicUsize>,
        plan_node_id: Option<Identifier>,
    ) -> Self {
        Self {
            head,
            siblings_left,
            unary_factory,
            channel_factory,
            plan_node_id,
            _phantom: std::marker::PhantomData,
        }
    }
}

impl<I: 'static, O: 'static, UF: UnaryFactory<I, O>, C: ChannelFactory<I>, OP: OperatorFactory<I>>
    OperatorFactory<O> for UnaryOperatorFactory<I, O, UF, C, OP>
{
    fn build(
        self: Box<Self>,
        sender: Box<dyn Sender<O>>,
        context: &mut BuildContext,
    ) -> OperatorGraphBuilder {
        let (tx, rx) = self.channel_factory.build();
        let chain = Box::new(self.head).build(Box::new(tx), context);
        let operator_context = context.create_next_operator_context(self.plan_node_id);
        let sender = context.count_rows_sent(operator_context.operator_idx, sender);
        let Built {
            inner: unary,
            evictor,
        } = self.unary_factory.build_unary(&operator_context);
        chain.with(
            operator_context.operator_idx,
            Box::new(UnaryOperator::new(unary, rx, sender, self.siblings_left)),
            evictor,
        )
    }
}

/// Like [`UnaryOperatorFactory`], but for the root of a dataflow (no upstream head).
///
/// Uses a [`RootChannelFactory`] that only produces a receiver — the sender lives
/// externally (e.g. a shared [`Injector`](crossbeam_deque::Injector) queue that
/// distributes row group requests across workers).
pub struct RootUnaryOperatorFactory<I, O, UF: UnaryFactory<I, O>, C: RootChannelFactory<I>> {
    siblings_left: Arc<AtomicUsize>,
    unary_factory: UF,
    channel_factory: C,
    /// The plan node the operator is created for (see
    /// [`OperatorDescription::plan_node_id`](crate::OperatorDescription::plan_node_id)).
    plan_node_id: Option<Identifier>,
    _phantom: std::marker::PhantomData<fn(I) -> O>,
}

impl<I, O, UF: UnaryFactory<I, O>, C: RootChannelFactory<I>> RootUnaryOperatorFactory<I, O, UF, C> {
    pub fn new(
        unary_factory: UF,
        channel_factory: C,
        siblings_left: Arc<AtomicUsize>,
        plan_node_id: Option<Identifier>,
    ) -> Self {
        Self {
            siblings_left,
            unary_factory,
            channel_factory,
            plan_node_id,
            _phantom: std::marker::PhantomData,
        }
    }
}

impl<I: 'static, O: 'static, UF: UnaryFactory<I, O>, C: RootChannelFactory<I>> OperatorFactory<O>
    for RootUnaryOperatorFactory<I, O, UF, C>
{
    fn build(
        self: Box<Self>,
        sender: Box<dyn Sender<O>>,
        context: &mut BuildContext,
    ) -> OperatorGraphBuilder {
        let operator_context = context.create_next_operator_context(self.plan_node_id);
        let sender = context.count_rows_sent(operator_context.operator_idx, sender);
        let rx = self.channel_factory.build(&operator_context);
        let Built {
            inner: unary,
            evictor,
        } = self.unary_factory.build_unary(&operator_context);
        OperatorGraphBuilder::root(
            operator_context.operator_idx,
            Box::new(UnaryOperator::new(unary, rx, sender, self.siblings_left)),
            evictor,
        )
    }
}
