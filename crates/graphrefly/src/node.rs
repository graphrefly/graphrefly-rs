//! Nodes: the typed handles over the kernel (graphrefly-rs:D15 (1)).
//!
//! [`Core`] names one node of one graph; [`Node<T>`] is its typed facade, and
//! [`State<T>`] a state node's handle, the only host input (graphrefly-rs:D3). Every
//! node belongs to a [`Graph`](crate::Graph) and gets its graph id when it is made
//! (graphrefly-rs:D15 (5)).

use std::marker::PhantomData;
use std::rc::Rc;

use crate::ctx::{Ctx, DepTerminal};
use crate::environment::EnvironmentDrivers;
pub use crate::kernel::NodeFn;
use crate::kernel::{Kernel, Kind, Lifetime, Make, Msg, NodeBody, Seed, WriteFn};
use crate::protocol::{AnyValue, ErrorPayload, Message, Wave};

/// A node's cache status (R-node): no retained value, a pending mark it received or
/// sent in the current wave is unsettled, or ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CacheStatus {
    /// No retained value.
    Empty,
    /// A pending mark of the current wave is unsettled.
    Stale,
    /// A retained value and no unsettled pending mark.
    Ready,
}

/// A node's output status (R-node).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputStatus {
    /// The node has not ended.
    Open,
    /// The node ended with COMPLETE.
    Completed,
    /// The node ended with ERROR.
    Errored,
}

/// A node's lifecycle status (R-node, R-lifetime).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lifecycle {
    /// No open lifetime.
    Inactive,
    /// A lifetime is open.
    Active,
    /// The lifetime is closing.
    Closing,
}

/// A node's status, derived from what it holds and never stored (R-node).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Status {
    /// Empty, stale or ready.
    pub cache: CacheStatus,
    /// Open, completed or errored.
    pub output: OutputStatus,
    /// Inactive, active or closing.
    pub lifecycle: Lifecycle,
}

impl Status {
    /// The cache holds a value and no pending mark is unsettled.
    pub fn is_fresh(self) -> bool {
        self.cache == CacheStatus::Ready
    }
    /// The node has ended (COMPLETE or ERROR).
    pub fn is_terminal(self) -> bool {
        self.output != OutputStatus::Open
    }
    /// A short label: the output if ended, otherwise the cache (`empty`, `stale`,
    /// `ready`, `completed`, `errored`).
    pub fn label(self) -> &'static str {
        match (self.output, self.cache) {
            (OutputStatus::Completed, _) => "completed",
            (OutputStatus::Errored, _) => "errored",
            (OutputStatus::Open, CacheStatus::Empty) => "empty",
            (OutputStatus::Open, CacheStatus::Stale) => "stale",
            (OutputStatus::Open, CacheStatus::Ready) => "ready",
        }
    }
}

/// An auto or manual policy for COMPLETE, ERROR or INVALIDATE, per node (R-terminals,
/// R-invalidation). Both default to auto.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Policy {
    /// The kernel handles the message without running the function.
    #[default]
    Auto,
    /// The message is the function's input.
    Manual,
}

/// Node construction options: the node's policies, setup and recipe.
///
/// A node has no runtime version:
///
/// ```compile_fail
/// let _ = graphrefly::NodeOpts { versioning: None, ..Default::default() };
/// ```
#[derive(Debug, Clone, Default)]
pub struct NodeOpts {
    /// The factory name `describe` shows for a node with no graph entry of its own,
    /// such as an operator's internal node.
    pub factory: Option<String>,
    /// A quiet node consumes its input waves without passing a pending mark on, and
    /// publishes its function's output as a later wave of its own (R-wave).
    pub quiet: bool,
    /// The COMPLETE policy (R-terminals). Auto: once every dependency has ended, the
    /// node completes after the run that sees the last terminal. Manual: a
    /// dependency's COMPLETE is the function's input.
    pub complete: Policy,
    /// The ERROR policy (R-terminals). Auto: a dependency's ERROR ends the node with
    /// that ERROR without running its function. Manual: it is the function's input.
    pub error: Policy,
    /// The INVALIDATE policy (R-invalidation). Auto: an input's INVALIDATE invalidates
    /// the node without running its function. Manual: it is the function's input
    /// ([`DepView::invalidated`](crate::ctx::DepView::invalidated)).
    pub invalidate: Policy,
    /// The instance's setup (R-lifetime@2): runs once per lifetime, before the
    /// function's first run in it, and may return the lifetime's cleanup.
    pub setup: Option<crate::lifetime::Setup>,
    /// The instance's recipe (R-node): an opaque description of how it was built. The
    /// kernel stores it and never reads it.
    pub recipe: Option<serde_json::Value>,
}

impl NodeOpts {
    /// Returns these options with `setup` as the node's setup (R-lifetime@2).
    pub fn with_setup(
        mut self,
        setup: impl Fn(&Ctx) -> Option<crate::lifetime::Cleanup> + 'static,
    ) -> Self {
        self.setup = Some(crate::lifetime::Setup::new(setup));
        self
    }
}

type Unsub = Box<dyn FnOnce()>;

/// A graph's kernel, as the graph layer holds it.
#[derive(Clone)]
pub(crate) struct GraphKernel(pub(crate) Rc<Kernel>);

/// The concurrency domain: one graph's kernel.
pub(crate) type DomainRef = Rc<Kernel>;

/// What a restore gives a node at construction (R-checkpoint): its values and terminal,
/// and, for a computed node, private state, first-lifetime dependencies by id and a
/// note.
#[derive(Default)]
pub(crate) struct NodeSeed {
    pub values: Vec<AnyValue>,
    pub ended: Option<DepTerminal>,
    pub private_state: Option<AnyValue>,
    pub lifetime_deps: Option<Vec<String>>,
    pub note: Option<AnyValue>,
}

fn terminal_msg(t: &DepTerminal) -> Msg {
    match t {
        DepTerminal::Complete => Message::Complete,
        DepTerminal::Error(e) => Message::Error(e.clone()),
    }
}

fn dep_terminal(m: &Msg) -> DepTerminal {
    match m {
        Message::Error(e) => DepTerminal::Error(e.clone()),
        _ => DepTerminal::Complete,
    }
}

impl From<NodeSeed> for Seed {
    fn from(s: NodeSeed) -> Seed {
        Seed {
            values: s.values,
            ended: s.ended.as_ref().map(terminal_msg),
            state: s.private_state,
            deps: s.lifetime_deps,
            note: s.note,
        }
    }
}

impl GraphKernel {
    pub(crate) fn new(
        reporter: Option<crate::report::HostReporter>,
        environment: EnvironmentDrivers,
    ) -> Self {
        Self(Kernel::new(reporter, environment))
    }

    pub(crate) fn domain(&self) -> DomainRef {
        self.0.clone()
    }

    /// An id for a node made without one: `~factory#n`, free in this graph.
    pub(crate) fn generated_id(&self, factory: &str) -> String {
        let base = format!("~{factory}#{}", self.0.len());
        let mut id = base.clone();
        let mut suffix = 1;
        while self.0.index_of(&id).is_some() {
            id = format!("{base}~{suffix}");
            suffix += 1;
        }
        id
    }

    #[allow(clippy::too_many_arguments)] // one constructor behind state() and node()
    fn make<T: 'static>(
        &self,
        id: Option<String>,
        kind: Kind,
        deps: Vec<Core>,
        opts: NodeOpts,
        fn_: Option<NodeFn>,
        initial: Option<T>,
        seed: Option<NodeSeed>,
    ) -> Node<T> {
        let factory = opts.factory.clone();
        let id = id.unwrap_or_else(|| {
            self.generated_id(factory.as_deref().unwrap_or(match kind {
                Kind::State => "state",
                Kind::Node => "node",
            }))
        });
        let deps = deps
            .iter()
            .map(|d| {
                assert!(
                    std::ptr::eq(d.k.as_ptr(), Rc::as_ptr(&self.0)),
                    "{id}: a dependency belongs to a different graph; cross-graph deps require a wire bridge"
                );
                d.idx
            })
            .collect();
        let idx = self.0.make_node(
            id,
            kind,
            deps,
            Make {
                fn_,
                setup: opts.setup,
                recipe: opts.recipe,
                factory,
                complete: opts.complete,
                error: opts.error,
                invalidate: opts.invalidate,
                quiet: opts.quiet,
                initial: initial.map(|v| Rc::new(v) as AnyValue),
                seed: seed.map(Seed::from),
            },
        );
        Node::from_core(Core::from_parts(Rc::downgrade(&self.0), idx))
    }

    /// A state node.
    pub(crate) fn state<T: 'static>(
        &self,
        id: Option<String>,
        initial: Option<T>,
        opts: NodeOpts,
        seed: Option<NodeSeed>,
    ) -> Node<T> {
        self.make(id, Kind::State, Vec::new(), opts, None, initial, seed)
    }

    /// A computed node.
    pub(crate) fn node<T: 'static>(
        &self,
        id: Option<String>,
        deps: Vec<Core>,
        opts: NodeOpts,
        f: NodeFn,
        initial: Option<T>,
        seed: Option<NodeSeed>,
    ) -> Node<T> {
        self.make(id, Kind::Node, deps, opts, Some(f), initial, seed)
    }
}

/// A handle on one node of one graph. Cloning it names the same node. It holds its
/// graph weakly: the [`Graph`](crate::Graph) owns the graph, which is freed when its
/// last `Graph` handle is dropped (graphrefly-rs:D17 (12)).
#[derive(Clone)]
pub struct Core {
    pub(crate) k: std::rc::Weak<Kernel>,
    pub(crate) idx: usize,
}

/// A change a ctx.rewire asks for, applied to the list current when it runs.
pub(crate) enum LifetimeRewire {
    Set(Vec<Core>),
    Remove(Core),
}

/// True while a request of the domain runs.
pub(crate) fn in_wave(d: &Kernel) -> bool {
    d.busy()
}

impl Core {
    pub(crate) fn from_parts(k: std::rc::Weak<Kernel>, idx: usize) -> Self {
        Self { k, idx }
    }

    /// The node's graph.
    ///
    /// # Panics
    ///
    /// Panics when the graph has been dropped (graphrefly-rs:D17 (12)).
    pub(crate) fn kernel(&self) -> Rc<Kernel> {
        self.k
            .upgrade()
            .expect("the node's graph has been dropped: a node lives as long as its Graph")
    }

    /// The node's graph, unless it has been dropped.
    pub(crate) fn try_kernel(&self) -> Option<Rc<Kernel>> {
        self.k.upgrade()
    }

    pub(crate) fn knode(&self) -> Rc<crate::kernel::KNode> {
        self.kernel().node(self.idx)
    }

    /// The node's graph id.
    pub(crate) fn graph_id(&self) -> String {
        self.knode().id.clone()
    }

    /// True when both handles name the same node.
    #[must_use]
    pub fn ptr_eq(&self, other: &Core) -> bool {
        self.k.ptr_eq(&other.k) && self.idx == other.idx
    }

    pub(crate) fn same_graph(&self, other: &Core) -> bool {
        self.k.ptr_eq(&other.k)
    }

    pub(crate) fn same_graph_kernel(&self, kernel: &GraphKernel) -> bool {
        std::ptr::eq(self.k.as_ptr(), Rc::as_ptr(&kernel.0))
    }

    pub(crate) fn graph_kernel(&self) -> GraphKernel {
        GraphKernel(self.kernel())
    }

    /// The current dependencies (a ctx.rewire's included).
    pub(crate) fn deps(&self) -> Vec<Core> {
        let deps = self.knode().d.borrow().deps.clone();
        deps.into_iter().map(|i| self.kernel().core(i)).collect()
    }

    pub(crate) fn set_topology_deps_changed_observer(&self, observer: crate::kernel::TopologyHook) {
        self.kernel().set_hook(self.idx, observer);
    }

    pub(crate) fn cache_any(&self) -> Option<AnyValue> {
        self.knode().d.borrow().cache.clone()
    }

    pub(crate) fn status(&self) -> Status {
        let n = self.knode();
        let d = n.d.borrow();
        Status {
            cache: if d.cache.is_none() {
                CacheStatus::Empty
            } else if self.kernel().pending(self.idx) {
                CacheStatus::Stale
            } else {
                CacheStatus::Ready
            },
            output: match &d.ended {
                None => OutputStatus::Open,
                Some(Message::Complete) => OutputStatus::Completed,
                Some(_) => OutputStatus::Errored,
            },
            lifecycle: match &d.lifetime {
                Some(l) if !l.open.get() => Lifecycle::Closing,
                _ if d.active => Lifecycle::Active,
                _ => Lifecycle::Inactive,
            },
        }
    }

    /// No request runs and the node is not pending.
    pub(crate) fn runtime_is_quiescent_for_release(&self) -> bool {
        !self.kernel().busy() && !self.kernel().collecting() && !self.kernel().pending(self.idx)
    }

    pub(crate) fn is_quiescent_for_release(&self) -> bool {
        self.runtime_is_quiescent_for_release() && self.subscriber_count() == 0
    }

    /// The graph layer releases a node: the kernel keeps its record and deletes no node
    /// (graphrefly-rs:D15 (2)); it only has to be quiescent.
    pub(crate) fn release_runtime_for_graph(&self) -> bool {
        self.is_quiescent_for_release()
    }

    pub(crate) fn external_subscriber_count_for_release(&self) -> usize {
        self.kernel().subscriber_count(self.idx)
    }

    pub(crate) fn checkpoint_policies(&self) -> (bool, Policy, Policy, Policy) {
        let n = self.knode();
        let d = n.d.borrow();
        (d.quiet, d.complete, d.error, d.invalidate)
    }

    /// What a checkpoint reads from the node at a wave boundary (R-checkpoint).
    pub(crate) fn checkpoint_runtime(&self) -> NodeCheckpointRuntime {
        let is_state = self.is_state();
        let n = self.knode();
        let d = n.d.borrow();
        let mut out = NodeCheckpointRuntime {
            is_state,
            values: d.values.clone(),
            ended: d.ended.as_ref().map(dep_terminal),
            private_state: None,
            received: None,
            seed_note: None,
            declared: d.declared.iter().map(|&i| self.kernel().core(i)).collect(),
            lifetime_deps: None,
        };
        if is_state {
            return out;
        }
        let seed_deps = self.kernel().seed_deps(self.idx);
        let unconsumed = d.lifetime.is_none()
            && d.ended.is_none()
            && (d.seed_note.is_some() || seed_deps.is_some() || d.private_state.is_some());
        if unconsumed {
            // Restored and not activated since: the seed is the saved state.
            out.private_state = d.private_state.clone();
            out.seed_note = d.seed_note.clone();
            out.lifetime_deps = seed_deps.map(|ids| {
                ids.iter()
                    .filter_map(|id| self.kernel().index_of(id).map(|i| self.kernel().core(i)))
                    .collect()
            });
        } else if d.lifetime.is_some() {
            out.private_state = d.private_state.clone();
            drop(d);
            out.received = Some(
                self.kernel()
                    .received(self.idx)
                    .into_iter()
                    .zip(self.kernel().replaced_inputs(self.idx))
                    .map(|((values, ended), replaced)| SeedInput {
                        values,
                        ended: ended.as_ref().map(dep_terminal),
                        replaced,
                    })
                    .collect(),
            );
            let d = n.d.borrow();
            if d.deps != d.declared {
                out.lifetime_deps = Some(d.deps.iter().map(|&i| self.kernel().core(i)).collect());
            }
        } else if d.ended.is_none() {
            // A computed node without a lifetime holds nothing.
            out.values.clear();
        }
        out
    }

    pub(crate) fn local_async_driver(
        &self,
    ) -> Option<Rc<dyn crate::async_driver::LocalAsyncDriver>> {
        self.kernel().environment().local_async_driver()
    }

    pub(crate) fn environment(&self) -> EnvironmentDrivers {
        self.kernel().environment()
    }

    pub(crate) fn factory(&self) -> Option<String> {
        self.knode().d.borrow().factory.clone()
    }

    /// A key naming this node among every graph's nodes.
    pub(crate) fn identity_key(&self) -> (usize, usize, u64) {
        (self.k.as_ptr() as usize, self.idx, 0)
    }

    /// Panics for a node of another graph: dependencies must be in the node's graph.
    pub(crate) fn check_new_deps(&self, op: &str, deps: &[Core]) {
        for d in deps {
            assert!(
                d.same_graph(self),
                "{op}: a dependency belongs to a different graph; cross-graph deps require a wire bridge"
            );
        }
        let idxs: Vec<usize> = deps.iter().map(|d| d.idx).collect();
        self.kernel().assert_acyclic(op, self.idx, &idxs);
    }

    pub(crate) fn rewire(&self, lifetime: &Rc<Lifetime>, change: LifetimeRewire) {
        // As ctx.down after close: dropped before any check.
        if !lifetime.open.get() || self.try_kernel().is_none() {
            return;
        }
        let (now, compute): (Option<Vec<usize>>, crate::kernel::RewireFn) = match change {
            LifetimeRewire::Set(deps) => {
                self.check_new_deps("rewire", &deps);
                let deps: Vec<usize> = deps.iter().map(|d| d.idx).collect();
                (Some(deps.clone()), Box::new(move |_| deps))
            }
            LifetimeRewire::Remove(dep) => (
                None,
                Box::new(move |cur| {
                    let mut v = cur.to_vec();
                    if let Some(at) = v.iter().position(|&i| i == dep.idx) {
                        v.remove(at);
                    }
                    v
                }),
            ),
        };
        if let Some(k) = self.try_kernel() {
            k.rewire(self.idx, lifetime.clone(), compute, now);
        }
    }

    pub(crate) fn later(&self, lifetime: &Rc<Lifetime>, frames: Vec<Wave<AnyValue>>) {
        if let Some(k) = self.try_kernel() {
            k.later(self.idx, lifetime.clone(), frames, false);
        }
    }

    /// The lifetime's private state; `None` once it is not the node's lifetime.
    pub(crate) fn state_for(&self, lifetime: &Rc<Lifetime>) -> Option<AnyValue> {
        let n = self.try_kernel()?.node(self.idx);
        let d = n.d.borrow();
        match &d.lifetime {
            Some(l) if Rc::ptr_eq(l, lifetime) => d.private_state.clone(),
            _ => None,
        }
    }

    pub(crate) fn set_state_for(&self, lifetime: &Rc<Lifetime>, v: AnyValue) {
        let Some(k) = self.try_kernel() else {
            return;
        };
        if k.lifetime_is(self.idx, lifetime) {
            let old = k.node(self.idx).d.borrow_mut().private_state.replace(v);
            drop(old); // dropped with no borrow held
        }
    }

    pub(crate) fn recipe(&self) -> Option<serde_json::Value> {
        self.knode().d.borrow().recipe.clone()
    }

    /// Why a checkpoint does not carry the current instance, if it was built as one
    /// that is not restorable (graphrefly-rs:D27).
    pub(crate) fn not_restorable(&self) -> Option<&'static str> {
        self.knode().d.borrow().not_restorable
    }

    /// Marks the current instance as one a checkpoint does not carry, for `reason`
    /// (graphrefly-rs:D27); a replace clears it.
    pub(crate) fn set_not_restorable(&self, reason: &'static str) {
        self.knode().d.borrow_mut().not_restorable = Some(reason);
    }

    /// Sends `msgs` from this node as a later wave: a request (R-request-order).
    pub(crate) fn request_down_next(&self, msgs: Wave<AnyValue>) {
        let frames = crate::kernel::prepare(msgs);
        if frames.is_empty() {
            return;
        }
        let Some(k) = self.try_kernel() else {
            return; // a module's output after its graph was dropped goes nowhere
        };
        if self.is_state() {
            k.host_input(self.idx, frames.into_iter().flatten().collect(), None);
            return;
        }
        let idx = self.idx;
        let weak = self.k.clone();
        k.request(Box::new(move || {
            if let Some(k) = weak.upgrade() {
                k.run_wave_now(idx, frames);
            }
        }));
    }

    /// Replaces the node's function with `wrap` of it (a restore wraps a restored
    /// node's function, R-checkpoint); the function its definition was given stays.
    pub(crate) fn wrap_fn(&self, wrap: impl FnOnce(NodeFn) -> NodeFn) {
        let n = self.knode();
        let current = n.d.borrow().fn_.clone();
        if let Some(NodeBody { given, run }) = current {
            let run = wrap(run);
            n.d.borrow_mut().fn_ = Some(NodeBody { given, run });
        }
    }

    /// Whether the current instance was given `f` itself as its function.
    pub(crate) fn is_given(&self, f: &NodeFn) -> bool {
        let n = self.knode();
        let d = n.d.borrow();
        d.fn_.as_ref().is_some_and(|fn_| Rc::ptr_eq(&fn_.given, f))
    }

    pub(crate) fn is_quiet(&self) -> bool {
        self.knode().d.borrow().quiet
    }

    pub(crate) fn is_state(&self) -> bool {
        self.knode().kind == Kind::State
    }

    pub(crate) fn subscriber_count(&self) -> usize {
        self.kernel().subscriber_count(self.idx)
    }

    pub(crate) fn is_active(&self) -> bool {
        self.knode().d.borrow().active
    }

    /// Host input to a state node as one array (R-wave). Into a computed node, a
    /// module's own output outside the node's function: a later wave from the node, as
    /// a request. The reference has no such path (its host input takes only a state);
    /// it stays for the modules that still use it until phase 2 and 3 of
    /// CURRENT-RULES-OPERATORS-RS give them state inputs, and the phase report lists it
    /// as a kernel extra.
    pub(crate) fn host_down(&self, msgs: Wave<AnyValue>) {
        if self.is_state() {
            self.kernel().host_input(self.idx, msgs, None);
        } else {
            self.request_down_next(msgs);
        }
    }

    pub(crate) fn subscribe_sink(&self, sink: impl Fn(&[Msg]) + 'static) -> Unsub {
        let serial = self.kernel().subscribe(self.idx, Rc::new(sink));
        let k = self.k.clone();
        let idx = self.idx;
        // An unsubscribe after the graph was dropped has nothing left to release.
        Box::new(move || {
            if let Some(k) = k.upgrade() {
                k.unsubscribe(idx, serial);
            }
        })
    }
}

impl std::fmt::Debug for Core {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.try_kernel() {
            Some(k) => write!(f, "Core({})", k.node(self.idx).id),
            None => write!(f, "Core(<dropped graph>)"),
        }
    }
}

/// What a node received from one dependency: the values of the dependency's last
/// array and its terminal (R-checkpoint).
#[derive(Clone)]
pub(crate) struct SeedInput {
    pub values: Vec<AnyValue>,
    pub ended: Option<DepTerminal>,
    /// Replaced and not told yet (R-checkpoint@3).
    pub replaced: bool,
}

/// What a checkpoint reads from a node at a wave boundary (R-checkpoint).
pub(crate) struct NodeCheckpointRuntime {
    pub is_state: bool,
    pub values: Vec<AnyValue>,
    pub ended: Option<DepTerminal>,
    pub private_state: Option<AnyValue>,
    /// For a computed node with a lifetime.
    pub received: Option<Vec<SeedInput>>,
    /// An unconsumed seed's note: the node was restored and has not run since.
    pub seed_note: Option<AnyValue>,
    pub declared: Vec<Core>,
    /// The current lifetime's dependencies when a ctx.rewire changed them.
    pub lifetime_deps: Option<Vec<Core>>,
}

/// The options of [`Node::replace`]: the new instance's setup and recipe.
#[derive(Debug, Clone, Default)]
pub struct ReplaceOpts {
    /// The new instance's setup (R-lifetime@2).
    pub setup: Option<crate::lifetime::Setup>,
    /// The new instance's recipe (R-node).
    pub recipe: Option<serde_json::Value>,
}

/// A node's current definition, as [`Node::definition`] reads it (R-node).
#[derive(Clone)]
pub struct NodeDefinition {
    /// The declared dependencies.
    pub deps: Vec<Core>,
    /// The current instance's function; a state node has none.
    pub function: Option<NodeFn>,
    /// The current instance's setup.
    pub setup: Option<crate::lifetime::Setup>,
    /// The current instance's recipe.
    pub recipe: Option<serde_json::Value>,
    /// The COMPLETE policy.
    pub complete: Policy,
    /// The ERROR policy.
    pub error: Policy,
    /// The INVALIDATE policy.
    pub invalidate: Policy,
    /// Whether the node is quiet.
    pub quiet: bool,
}

/// The typed facade over a node (D5): `cache` downcasts to `T`; a dependency is given
/// as [`Node::erased`].
///
/// Every node belongs to a [`Graph`](crate::Graph): it is built by the graph
/// (`graph.state`, `graph.node`, ...), and a batch is the graph's:
///
/// ```compile_fail
/// let s = graphrefly::Node::<i32>::state(1);
/// ```
///
/// ```compile_fail
/// graphrefly::batch(|_| {});
/// ```
///
/// ```
/// let g = graphrefly::graph();
/// let s = g.state(1i32);
/// g.batch(|| { s.set(2); Ok::<_, ()>(()) }).unwrap();
/// assert_eq!(s.cache(), Some(2));
/// ```
pub struct Node<T> {
    core: Core,
    _t: PhantomData<T>,
}

impl<T: 'static> Node<T> {
    /// The retained value, downcast, or `None` when the node holds none.
    pub fn cache(&self) -> Option<T>
    where
        T: Clone,
    {
        self.core
            .cache_any()
            .as_ref()
            .and_then(|a| a.downcast_ref::<T>().cloned())
    }

    /// The node's status (R-node).
    pub fn status(&self) -> Status {
        self.core.status()
    }

    /// Subscribes `sink`; returns the unsubscribe. Both are requests (R-request-order):
    /// during a wave or a batch body they run after it.
    ///
    /// The sink receives every array the node delivers, the first one being START
    /// with the node's retained values and, if it has ended, its terminal
    /// (R-subscription). A panicking sink goes to the graph's host reporter
    /// (R-failure).
    pub fn subscribe(&self, sink: impl Fn(&[Msg]) + 'static) -> Unsub {
        self.core.subscribe_sink(sink)
    }

    /// Gives the node a new instance under the same id and subscribers
    /// (R-request-order): the current lifetime closes, and the new instance has `deps`,
    /// `f`, and the setup and recipe of `opts` (or none); the node's policies stay. A
    /// request: during a wave it runs after the wave.
    ///
    /// # Panics
    ///
    /// Panics for a state node, another graph's node, the node itself, or a node that
    /// depends on it through current or declared dependencies.
    pub fn replace<F: Fn(&Ctx) + 'static>(&self, deps: Vec<Core>, f: F, opts: ReplaceOpts) {
        assert!(
            !self.core.is_state(),
            "replace: {} is not a computed node",
            self.core.graph_id()
        );
        for d in &deps {
            assert!(
                d.same_graph(&self.core),
                "replace: a dependency belongs to a different graph; cross-graph deps require a wire bridge"
            );
        }
        let deps = deps.iter().map(|d| d.idx).collect();
        // A new instance revokes the old one's checkpoint contributions (graphrefly-rs:D12),
        // when the replace runs and is not refused.
        let key = self.core.identity_key();
        self.core.kernel().replace(
            self.core.idx,
            deps,
            NodeBody::new(Rc::new(f)),
            opts.setup,
            opts.recipe,
            Box::new(move || crate::checkpoint::unregister_backend_state_contributor_key(key)),
        );
    }

    /// The node's current definition (R-node): its declared dependencies, its current
    /// instance's function, setup and recipe, and its policies. Reading changes nothing.
    pub fn definition(&self) -> NodeDefinition {
        let n = self.core.knode();
        let d = n.d.borrow();
        NodeDefinition {
            deps: d
                .declared
                .iter()
                .map(|&i| self.core.kernel().core(i))
                .collect(),
            function: d.fn_.as_ref().map(|fn_| fn_.run.clone()),
            setup: d.setup.clone(),
            recipe: d.recipe.clone(),
            complete: d.complete,
            error: d.error,
            invalidate: d.invalidate,
            quiet: d.quiet,
        }
    }

    /// The erased handle, for wiring this node as a dependency.
    pub fn erased(&self) -> Core {
        self.core.clone()
    }

    pub(crate) fn from_core(core: Core) -> Node<T> {
        Node {
            core,
            _t: PhantomData,
        }
    }

    /// Host input to a state node as one array (crate-internal).
    pub(crate) fn down(&self, msgs: Wave<AnyValue>) {
        self.core.host_down(msgs);
    }

    pub(crate) fn set(&self, v: T) {
        self.down(vec![Message::Data(Rc::new(v))]);
    }
}

impl<T> Clone for Node<T> {
    fn clone(&self) -> Self {
        Node {
            core: self.core.clone(),
            _t: PhantomData,
        }
    }
}

/// A state node's handle, the only host input (R-wave; graphrefly-rs:D3): a wave starts
/// from `set`, `invalidate`, `complete` or `error` on a state node. Dereferences to its
/// [`Node`] for subscribing, reading and use as a dependency.
pub struct State<T> {
    node: Node<T>,
}

impl<T: 'static> State<T> {
    pub(crate) fn from_node(node: Node<T>) -> Self {
        Self { node }
    }

    /// The state's node.
    pub fn node(&self) -> &Node<T> {
        &self.node
    }

    /// The state's node, by value.
    pub fn into_node(self) -> Node<T> {
        self.node
    }

    /// Writes a value, or a function of the state's value when the write takes its
    /// place in request order (in a batch, at the commit); returning `None` writes
    /// nothing (graphrefly-rs:D3).
    ///
    /// # Panics
    ///
    /// Panics when the state has ended: host input to an ended node is refused
    /// (R-terminals). The same holds for every host input below. A panic in a write
    /// function fails that write (in a batch, every write of the commit) and reaches
    /// the write's caller, or the host reporter when the write was queued.
    pub fn set(&self, write: impl Into<StateWrite<T>>) {
        match write.into().0 {
            StateWriteKind::Value(v) => self.node.set(v),
            StateWriteKind::Fn(f) => {
                let erased: WriteFn = Box::new(move |current: Option<&AnyValue>| {
                    let current = current.and_then(|v| v.downcast_ref::<T>());
                    f(current).map(|v| Rc::new(v) as AnyValue)
                });
                self.node
                    .core
                    .kernel()
                    .host_input(self.node.core.idx, Vec::new(), Some(erased));
            }
        }
    }

    /// Removes the retained value, if any, as one INVALIDATE wave (R-invalidation).
    pub fn invalidate(&self) {
        self.node.down(vec![Message::Invalidate]);
    }

    /// Ends the state with COMPLETE (R-terminals).
    pub fn complete(&self) {
        self.node.down(vec![Message::Complete]);
    }

    /// Ends the state with ERROR carrying `payload` (R-terminals, graphrefly-rs:D23).
    ///
    /// # Panics
    ///
    /// A boolean payload is not written, and the write panics (graphrefly:D814 (2)).
    pub fn error(&self, payload: impl Into<ErrorPayload>) {
        self.node.down(vec![Message::error(payload)]);
    }
}

/// A write to a [`State`]: a plain value, or a function of the state's value when the
/// write runs (graphrefly-rs:D3).
pub struct StateWrite<T>(StateWriteKind<T>);

/// The function of a [`StateWrite::from_fn`] write.
type StateWriteFn<T> = dyn FnOnce(Option<&T>) -> Option<T>;

enum StateWriteKind<T> {
    Value(T),
    Fn(Box<StateWriteFn<T>>),
}

impl<T> StateWrite<T> {
    /// A write computed from the state's value when it runs; `None` writes nothing.
    pub fn from_fn(f: impl FnOnce(Option<&T>) -> Option<T> + 'static) -> Self {
        Self(StateWriteKind::Fn(Box::new(f)))
    }
}

impl<T> From<T> for StateWrite<T> {
    fn from(value: T) -> Self {
        Self(StateWriteKind::Value(value))
    }
}

impl<T> Clone for State<T> {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
        }
    }
}

impl<T> From<State<T>> for Node<T> {
    fn from(state: State<T>) -> Self {
        state.node
    }
}

impl<T> std::ops::Deref for State<T> {
    type Target = Node<T>;

    fn deref(&self) -> &Node<T> {
        &self.node
    }
}
