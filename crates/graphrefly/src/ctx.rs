//! The function's context (R-invocation@4): what a node function and its setup get.
//!
//! A function reads its input through [`Ctx::dep`] and [`Ctx::deps`] and sends only
//! through [`Ctx::down`]; each call is its own array (R-wave). START, PENDING and
//! RESOLVED are the kernel's and are refused. The lifetime's private state, abort
//! signal and [`Ctx::rewire`] belong to the lifetime of the invocation that received
//! the ctx (R-lifetime@2): through a closed lifetime, output and requests are dropped.
//! [`Ctx::defer`] gives an owned handle for output after the invocation returned.

use std::cell::RefCell;
use std::rc::Rc;

use crate::kernel::{prepare, Frame, Lifetime};
use crate::lifetime::AbortSignal;
use crate::node::{Core, Node, NodeOpts};
use crate::operators::Operator;
use crate::protocol::{AnyValue, Wave};

/// A dependency's terminal, as [`DepView::terminal`] gives it (R-invocation).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DepTerminal {
    /// The dependency sent COMPLETE.
    Complete,
    /// The dependency sent ERROR with this payload.
    Error(Rc<str>),
}

/// What one dependency gave one invocation.
#[derive(Clone)]
pub(crate) struct DepRecord {
    pub(crate) core: Core,
    pub(crate) id: String,
    /// Each array's DATA payloads, for the arrays that carried a value (DATA or
    /// RESOLVED), keeping array boundaries.
    pub(crate) wave_data: Vec<Vec<AnyValue>>,
    /// The value before this invocation's arrays, for the derived sugar.
    pub(crate) prev_data: Option<AnyValue>,
    /// The dependency's latest value.
    pub(crate) latest: Option<AnyValue>,
    /// The dependency's terminal in this invocation, if any.
    pub(crate) terminal: Option<DepTerminal>,
    /// An INVALIDATE arrived on this input, under the manual INVALIDATE policy.
    pub(crate) invalidated: bool,
    /// The dependency got a new instance and this node's function has not run since.
    pub(crate) replaced: bool,
}

/// One dependency's input to an invocation (R-invocation@4: `ctx.deps[i]`).
#[derive(Clone, Copy)]
pub struct DepView<'a> {
    record: &'a DepRecord,
}

impl<'a> DepView<'a> {
    /// Which dependency this is: its graph id.
    #[must_use]
    pub fn id(&self) -> &'a str {
        &self.record.id
    }

    /// Whether this dependency is `node`.
    #[must_use]
    pub fn is(&self, node: &Core) -> bool {
        self.record.core.ptr_eq(node)
    }

    /// The arrays this dependency delivered to this invocation, each as its DATA
    /// payloads in order: a RESOLVED array is empty, and what came before an
    /// INVALIDATE is not shown.
    #[must_use]
    pub fn raw_waves(&self) -> &'a [Vec<AnyValue>] {
        &self.record.wave_data
    }

    /// [`DepView::raw_waves`], typed: each array's DATA payloads that are a `U`.
    #[must_use]
    pub fn waves<U: 'static>(&self) -> Vec<Vec<Rc<U>>> {
        self.record
            .wave_data
            .iter()
            .map(|wave| {
                wave.iter()
                    .filter_map(|v| v.clone().downcast::<U>().ok())
                    .collect()
            })
            .collect()
    }

    /// Every DATA payload of this invocation's arrays, in order, typed.
    #[must_use]
    pub fn values<U: 'static>(&self) -> Vec<Rc<U>> {
        self.waves().into_iter().flatten().collect()
    }

    /// The dependency's latest value; `None` if it holds none (or it is not a `U`).
    #[must_use]
    pub fn value<U: 'static>(&self) -> Option<Rc<U>> {
        self.record
            .latest
            .clone()
            .and_then(|a| a.downcast::<U>().ok())
    }

    /// Whether the dependency holds a value.
    #[must_use]
    pub fn has(&self) -> bool {
        self.record.latest.is_some()
    }

    /// The dependency's terminal, if it ended in this invocation's input.
    #[must_use]
    pub fn terminal(&self) -> Option<&'a DepTerminal> {
        self.record.terminal.as_ref()
    }

    /// Whether an INVALIDATE arrived on this input, under the manual INVALIDATE policy
    /// (R-invalidation); always false under the auto policy.
    #[must_use]
    pub fn invalidated(&self) -> bool {
        self.record.invalidated
    }

    /// Whether this dependency got a new instance while this node stayed active, and
    /// the function has not run since (R-invocation@4).
    #[must_use]
    pub fn replaced(&self) -> bool {
        self.record.replaced
    }
}

/// The single argument of a node function and of its setup.
pub struct Ctx {
    pub(crate) node: Core,
    dep_records: Vec<DepRecord>,
    lifetime: Rc<Lifetime>,
    out: Rc<RefCell<Vec<Frame>>>,
    pub(crate) seed: Option<AnyValue>,
}

impl Ctx {
    pub(crate) fn new(
        node: Core,
        dep_records: Vec<DepRecord>,
        lifetime: Rc<Lifetime>,
        seed: Option<AnyValue>,
    ) -> Self {
        Self {
            node,
            dep_records,
            lifetime,
            out: Rc::new(RefCell::new(Vec::new())),
            seed,
        }
    }

    /// The arrays this invocation sent.
    pub(crate) fn take_out(&self) -> Vec<Frame> {
        std::mem::take(&mut *self.out.borrow_mut())
    }

    /// The seed's note on a seeded instance's first run, typed; `None` on every other
    /// run (R-invocation, R-subscription).
    pub fn seed<S: 'static>(&self) -> Option<Rc<S>> {
        self.seed.clone().and_then(|note| note.downcast::<S>().ok())
    }

    /// This ctx with `dep_records` in place of its own: the same node, lifetime, note
    /// and output.
    pub(crate) fn with_dep_records(&self, dep_records: Vec<DepRecord>) -> Ctx {
        Ctx {
            node: self.node.clone(),
            dep_records,
            lifetime: self.lifetime.clone(),
            out: self.out.clone(),
            seed: self.seed.clone(),
        }
    }

    /// The lifetime's abort signal (R-lifetime@2), aborted when the lifetime closes.
    pub fn signal(&self) -> AbortSignal {
        self.lifetime.signal.clone()
    }

    pub(crate) fn dep_records(&self) -> &[DepRecord] {
        &self.dep_records
    }

    /// Dependency `i`'s input to this invocation.
    ///
    /// # Panics
    ///
    /// Panics when `i` is not one of the node's dependencies.
    #[track_caller]
    #[must_use]
    pub fn dep(&self, i: usize) -> DepView<'_> {
        let n = self.dep_records.len();
        DepView {
            record: self
                .dep_records
                .get(i)
                .unwrap_or_else(|| panic!("ctx.dep({i}): the node has {n} dependencies")),
        }
    }

    /// Every dependency's input to this invocation, in order.
    pub fn deps(&self) -> impl Iterator<Item = DepView<'_>> {
        self.dep_records.iter().map(|record| DepView { record })
    }

    /// The number of dependencies.
    pub fn dep_len(&self) -> usize {
        self.dep_records.len()
    }

    /// True when the node has no dependencies.
    pub fn deps_empty(&self) -> bool {
        self.dep_records.is_empty()
    }

    /// Sends one array downstream (R-wave): this invocation's output.
    ///
    /// # Panics
    ///
    /// Panics when `msgs` contains START, PENDING or RESOLVED, which only the kernel
    /// sends, or a message after a terminal; nothing of the array is accepted.
    /// Uncaught, the panic is the node's ERROR.
    pub fn down(&self, msgs: Wave<AnyValue>) {
        let frames = prepare(msgs);
        self.out.borrow_mut().extend(frames);
    }

    /// The lifetime's private state (R-lifetime@2), typed.
    pub fn state_get<S: 'static>(&self) -> Option<Rc<S>> {
        self.node
            .state_for(&self.lifetime)
            .and_then(|a| a.downcast::<S>().ok())
    }

    /// Sets the lifetime's private state; dropped through a closed ctx.
    pub fn state_set<S: 'static>(&self, v: S) {
        self.node.set_state_for(&self.lifetime, Rc::new(v));
    }

    /// The graph's async driver for timers and futures (R-graph-domain).
    pub(crate) fn local_async_driver(
        &self,
    ) -> Option<Rc<dyn crate::async_driver::LocalAsyncDriver>> {
        self.node.local_async_driver()
    }

    pub(crate) fn environment(&self) -> crate::environment::EnvironmentDrivers {
        self.node.environment()
    }

    /// An operator node in this node's graph, with a generated id.
    pub(crate) fn init_node_in_scope<T: 'static>(
        &self,
        op: Operator<T>,
        deps: Vec<Core>,
    ) -> Node<T> {
        crate::operators::init_node_in_graph(
            op,
            &self.node.graph_kernel(),
            deps,
            NodeOpts::default(),
        )
    }

    /// Changes this node's own dependencies for the current lifetime
    /// (R-request-order), keeping its instance, values, private state, function and
    /// subscribers. A request: it runs after the wave, and is dropped if the lifetime
    /// has closed by then. When the lifetime closes, the declared dependencies come
    /// back.
    ///
    /// # Panics
    ///
    /// Panics for another graph's node, the node itself, or a node that depends on it.
    pub fn rewire(&self, deps: Vec<Core>) {
        self.node
            .rewire(&self.lifetime, crate::node::LifetimeRewire::Set(deps));
    }

    /// [`Ctx::rewire`] adding `dep` to the list current when the rewire runs.
    pub(crate) fn rewire_add(&self, dep: Core) {
        self.node
            .rewire(&self.lifetime, crate::node::LifetimeRewire::Add(dep));
    }

    /// [`Ctx::rewire`] removing `dep` from the list current when the rewire runs.
    pub(crate) fn rewire_remove(&self, dep: Core) {
        self.node
            .rewire(&self.lifetime, crate::node::LifetimeRewire::Remove(dep));
    }

    /// An owned handle for output after the invocation returned (R-wave): each
    /// [`DeferredCtx::down`] is a later wave of this node, dropped once the lifetime
    /// has closed. Dependency views stay borrowed from this invocation:
    ///
    /// ```compile_fail
    /// let g = graphrefly::graph();
    /// let n = g.producer::<i32, _>(|ctx| {
    ///     let later = ctx.defer();
    ///     later.dep(0); // no dependency-read capability after the invocation
    /// });
    /// ```
    pub fn defer(&self) -> DeferredCtx {
        DeferredCtx {
            node: self.node.clone(),
            lifetime: self.lifetime.clone(),
        }
    }
}

/// An owned handle on a lifetime's output, private state, rewire and signal, from
/// [`Ctx::defer`].
#[derive(Clone)]
pub struct DeferredCtx {
    node: Core,
    lifetime: Rc<Lifetime>,
}

impl DeferredCtx {
    /// The lifetime's abort signal (R-lifetime@2).
    pub fn signal(&self) -> AbortSignal {
        self.lifetime.signal.clone()
    }

    /// The lifetime's private state, including during its cleanup.
    pub fn state_get<S: 'static>(&self) -> Option<Rc<S>> {
        self.node
            .state_for(&self.lifetime)
            .and_then(|a| a.downcast::<S>().ok())
    }

    /// Sets the lifetime's private state; dropped once the lifetime has closed.
    pub fn state_set<S: 'static>(&self, v: S) {
        self.node.set_state_for(&self.lifetime, Rc::new(v));
    }

    /// [`Ctx::rewire`] through this handle.
    ///
    /// # Panics
    ///
    /// Panics as [`Ctx::rewire`] does.
    pub fn rewire(&self, deps: Vec<Core>) {
        self.node
            .rewire(&self.lifetime, crate::node::LifetimeRewire::Set(deps));
    }

    /// Sends one array as a later wave of this node (P9), dropped if the lifetime has
    /// closed by the time it runs. Called while the function still runs, it is a later
    /// wave too, not this invocation's output: that is [`Ctx::down`].
    ///
    /// # Panics
    ///
    /// Panics when `msgs` contains START, PENDING or RESOLVED, or a message after a
    /// terminal.
    pub fn down(&self, msgs: Wave<AnyValue>) {
        let frames = prepare(msgs);
        self.node.later(&self.lifetime, frames);
    }
}
