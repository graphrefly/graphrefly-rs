//! Graph-layer Rust API: graph-owned factories, topology, and inspection.
//!
//! This module is per-language product surface (D24/D32), not behavioral
//! conformance. It keeps naming/find/describe/observe on the graph side
//! (R-node-thin / D39) while nodes are handles into the graph's kernel.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::rc::Rc;

use crate::checkpoint::GraphCheckpointJson;
use crate::ctx::{Ctx, DepRecord};
use crate::environment::EnvironmentDrivers;
use crate::node::{Core, GraphKernel, Node, NodeFn, NodeOpts, NodeSeed, State, Status};
use crate::operators::Operator;
use crate::protocol::{AnyValue, Message};

pub(crate) const INVALID_LOCAL_NAME: &str = "name must not contain '::'";

pub(crate) fn local_name_error(name: &str) -> Option<&'static str> {
    if name.contains("::") {
        Some(INVALID_LOCAL_NAME)
    } else if name.starts_with(':') || name.ends_with(':') {
        Some("name must not start or end with ':'")
    } else {
        None
    }
}

pub(crate) fn assert_local_name(name: &str) {
    if let Some(error) = local_name_error(name) {
        panic!("{error}");
    }
}

/// Graph construction options.
#[derive(Clone, Default)]
pub struct GraphOptions {
    pub name: Option<String>,
    pub profile: bool,
    /// The graph's clock, timers, async runner and IO drivers: its nodes, operators
    /// and modules have none of their own (graphrefly:D832, graphrefly-rs:D19 (8)).
    /// Tests give a manual clock here with [`EnvironmentDrivers::with_clock`].
    pub environment: EnvironmentDrivers,
    /// Requires a recipe on every computed node the graph makes or replaces
    /// (graphrefly:D812, R-checkpoint@3): one without is refused when it is made, not
    /// at the next capture. A checkpoint does not hold it; a restore takes it from
    /// the options it is given (graphrefly-rs:D17 (4)).
    pub require_recipe: bool,
    /// The host reporter (R-failure@3): failures in this graph with no caller and no
    /// node to end, such as a panicking sink or cleanup, go to it, and only to it.
    /// Without one they are written to standard error; a panicking
    /// reporter is ignored (graphrefly-rs:D6).
    pub report: Option<crate::HostReporter>,
}

impl fmt::Debug for GraphOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphOptions")
            .field("name", &self.name)
            .field("profile", &self.profile)
            .field("environment", &self.environment)
            .field("require_recipe", &self.require_recipe)
            .field("report", &self.report.is_some())
            .finish()
    }
}

impl GraphOptions {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }

    /// Returns these options with `report` as the graph's host reporter
    /// (R-failure@3).
    pub fn with_report(mut self, report: impl Fn(&crate::HostFailure) + 'static) -> Self {
        self.report = Some(Rc::new(report));
        self
    }
}

/// One function's invocation counters, while profiling is on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ProfileStat {
    pub(crate) invokes: u64,
    pub(crate) total_duration_ns: u128,
    pub(crate) last_duration_ns: u128,
}

/// Profiling is a graph-layer wrapper around a registered node's function
/// (graphrefly-rs:D15 (3)).
fn profiled(
    f: NodeFn,
    id: String,
    stats: Rc<RefCell<HashMap<String, ProfileStat>>>,
    enabled: Rc<Cell<bool>>,
) -> NodeFn {
    Rc::new(move |ctx: &Ctx| {
        if !enabled.get() {
            f(ctx);
            return;
        }
        let start = std::time::Instant::now();
        let result = catch_unwind(AssertUnwindSafe(|| f(ctx)));
        let ns = start.elapsed().as_nanos();
        {
            let mut stats = stats.borrow_mut();
            let stat = stats.entry(id.clone()).or_default();
            stat.invokes += 1;
            stat.total_duration_ns = stat.total_duration_ns.saturating_add(ns);
            stat.last_duration_ns = ns;
        }
        if let Err(p) = result {
            resume_unwind(p);
        }
    })
}

/// How a restore builds a collection's node after its first.
pub(crate) struct MemberPlan {
    /// The collection's own recipe for the node.
    pub(crate) ref_: &'static str,
    /// Builds it; none when a node it depends on is not built.
    pub(crate) build: Rc<BuildMember>,
}

pub(crate) type BuildMember = dyn Fn(&Graph) -> Option<Core>;

/// What a restore gives one node it is about to build (R-checkpoint).
pub(crate) struct RestorePlan {
    /// The recipe the checkpoint records it with.
    pub(crate) ref_: String,
    pub(crate) policies: (
        bool,
        crate::node::Policy,
        crate::node::Policy,
        crate::node::Policy,
    ),
    pub(crate) seed: Option<NodeSeed>,
    pub(crate) wrap: Option<Box<dyn FnOnce(NodeFn) -> NodeFn>>,
}

/// Graph-layer node options: naming/metadata live here, behavioral knobs are
/// threaded through to the substrate [`NodeOpts`].
#[derive(Debug, Clone, Default)]
pub struct GraphNodeOpts {
    pub name: Option<String>,
    pub meta: BTreeMap<String, String>,
    pub node: NodeOpts,
    pub restore: Option<RestoreFactoryMeta>,
}

impl GraphNodeOpts {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }

    /// Returns these options with `node` as the substrate options.
    pub fn with_node(mut self, node: NodeOpts) -> Self {
        self.node = node;
        self
    }
}

/// An effect's latest per-run cleanup, shared by its function and its lifetime's
/// cleanup; not private state, so a checkpoint never meets it.
type EffectCleanup = Rc<RefCell<Option<Box<dyn FnOnce()>>>>;

/// Graph-owned topology/release group options (D152).
#[derive(Debug, Clone, Default)]
pub struct TopologyGroupOptions {
    pub name: Option<String>,
}

impl TopologyGroupOptions {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RestoreFactoryMeta {
    pub ref_: String,
    pub config: Option<GraphCheckpointJson>,
}

impl RestoreFactoryMeta {
    /// The recipe JSON this factory reference stands for: `{ ref, config? }` (R-node,
    /// R-checkpoint@1).
    pub fn to_recipe(&self) -> GraphCheckpointJson {
        let mut recipe = serde_json::Map::new();
        recipe.insert(
            "ref".to_owned(),
            GraphCheckpointJson::String(self.ref_.clone()),
        );
        if let Some(config) = &self.config {
            recipe.insert("config".to_owned(), config.clone());
        }
        GraphCheckpointJson::Object(recipe)
    }

    /// Reads a recipe JSON back as a factory reference; `None` if it has no `ref`.
    pub fn from_recipe(recipe: &GraphCheckpointJson) -> Option<Self> {
        let ref_ = recipe.get("ref")?.as_str()?.to_owned();
        Some(Self {
            ref_,
            config: recipe.get("config").cloned(),
        })
    }

    pub fn registry_ref(ref_: impl Into<String>) -> Self {
        Self {
            ref_: ref_.into(),
            config: None,
        }
    }

    pub fn with_config(mut self, config: GraphCheckpointJson) -> Self {
        self.config = Some(config);
        self
    }
}

#[derive(Clone)]
struct Entry {
    core: Core,
    id: String,
    name: Option<String>,
    factory: String,
    meta: BTreeMap<String, String>,
}

struct Mount {
    at: String,
    graph: Graph,
    topology_observer: RefCell<Option<GraphTopologyObserver>>,
}

#[derive(Clone)]
struct TopologyObserverEntry {
    path: Option<String>,
    sink: Rc<dyn Fn(TopologyEvent)>,
}

struct GraphInner {
    name: Option<String>,
    kernel: GraphKernel,
    profile_enabled: Rc<Cell<bool>>,
    /// Per registered node: its function's invocation counters, while profiling is on.
    profile_stats: Rc<RefCell<HashMap<String, ProfileStat>>>,
    /// What a restore gives the nodes it is about to build, by id: taken when the node
    /// is made (graphrefly-rs:D15 (5)).
    restore_plans: RefCell<HashMap<String, RestorePlan>>,
    /// How a restore builds a collection's nodes after its first, by id.
    member_plans: RefCell<HashMap<String, MemberPlan>>,
    entries: RefCell<Vec<Entry>>,
    by_id: RefCell<HashMap<String, Core>>,
    retired_ids: RefCell<HashSet<String>>,
    mounts: RefCell<Vec<Mount>>,
    seq: Cell<usize>,
    module_names: RefCell<HashSet<String>>,
    clock: Rc<Cell<u64>>,
    topology_observers: RefCell<Vec<Option<TopologyObserverEntry>>>,
    topology_observer_active: Cell<usize>,
    topology_observer_free: RefCell<Vec<usize>>,
    topology_delivering: Cell<bool>,
    topology_queue: RefCell<VecDeque<TopologyEvent>>,
}

/// A single-thread graph/concurrency-domain product surface (D22/B53).
#[derive(Clone)]
pub struct Graph {
    inner: Rc<GraphInner>,
}

struct TopologyGroupInner {
    graph: Graph,
    name: Option<String>,
    members: RefCell<Vec<Core>>,
    released: Cell<bool>,
}

/// D152 graph-owned release group over ordinary graph-registered nodes.
///
/// The group is a label/release handle, not a registry: the graph registry remains
/// the source of truth for describe/find/profile/checkpoint and id retirement.
#[derive(Clone)]
pub struct TopologyGroup {
    inner: Rc<TopologyGroupInner>,
}

impl TopologyGroup {
    fn new(graph: Graph, opts: TopologyGroupOptions) -> Self {
        if let Some(name) = &opts.name {
            assert_local_name(name);
        }
        Self {
            inner: Rc::new(TopologyGroupInner {
                graph,
                name: opts.name,
                members: RefCell::new(Vec::new()),
                released: Cell::new(false),
            }),
        }
    }

    pub fn name(&self) -> Option<&str> {
        self.inner.name.as_deref()
    }

    pub fn is_released(&self) -> bool {
        self.inner.released.get()
    }

    pub fn add<T: 'static>(&self, node: &Node<T>) -> Node<T> {
        self.assert_live();
        self.inner.graph.assert_registered_core(
            &node.erased(),
            &format!("topology group '{}' member", self.name().unwrap_or("group")),
        );
        self.track(node.erased());
        node.clone()
    }

    pub fn node<T: 'static, F: Fn(&Ctx) + 'static>(&self, deps: Vec<Core>, f: F) -> Node<T> {
        self.node_opts(deps, f, GraphNodeOpts::default())
    }

    pub fn node_opts<T: 'static, F: Fn(&Ctx) + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        self.assert_live();
        self.track_node(self.inner.graph.node_opts(deps, f, opts))
    }

    /// A group-owned state node with an initial value.
    pub fn state<T: 'static>(&self, initial: T) -> State<T> {
        self.state_opts(initial, GraphNodeOpts::default())
    }

    /// A group-owned state node with an initial value and options.
    pub fn state_opts<T: 'static>(&self, initial: T, opts: GraphNodeOpts) -> State<T> {
        self.assert_live();
        State::from_node(self.track_node(self.inner.graph.state_opts(initial, opts).into_node()))
    }

    /// A group-owned state node with no value yet.
    pub fn state_empty<T: 'static>(&self) -> State<T> {
        self.state_empty_opts(GraphNodeOpts::default())
    }

    /// A group-owned state node with no value yet, with options.
    pub fn state_empty_opts<T: 'static>(&self, opts: GraphNodeOpts) -> State<T> {
        self.assert_live();
        State::from_node(self.track_node(self.inner.graph.state_empty_opts(opts).into_node()))
    }

    pub fn producer<T: 'static, F: Fn(&Ctx) + 'static>(&self, f: F) -> Node<T> {
        self.producer_opts(f, GraphNodeOpts::default())
    }

    pub fn producer_opts<T: 'static, F: Fn(&Ctx) + 'static>(
        &self,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        self.assert_live();
        self.track_node(self.inner.graph.producer_opts(f, opts))
    }

    pub fn derived<T: 'static, F: Fn(&Values<'_>) -> Option<T> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
    ) -> Node<T> {
        self.derived_opts(deps, f, GraphNodeOpts::default())
    }

    pub fn derived_opts<T: 'static, F: Fn(&Values<'_>) -> Option<T> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        self.assert_live();
        self.track_node(self.inner.graph.derived_opts(deps, f, opts))
    }

    pub fn effect<F: Fn(&Values<'_>) -> Option<Box<dyn FnOnce()>> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
    ) -> Node<()> {
        self.effect_opts(deps, f, GraphNodeOpts::default())
    }

    pub fn effect_opts<F: Fn(&Values<'_>) -> Option<Box<dyn FnOnce()>> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<()> {
        self.assert_live();
        self.track_node(self.inner.graph.effect_opts(deps, f, opts))
    }

    pub fn init_node<T: 'static>(
        &self,
        op: Operator<T>,
        deps: Vec<Core>,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        self.assert_live();
        self.track_node(self.inner.graph.init_node(op, deps, opts))
    }

    pub fn release(&self) {
        let reason = self
            .inner
            .name
            .clone()
            .unwrap_or_else(|| "topology group".to_owned());
        self.release_with_reason(&reason);
    }

    pub fn release_with_reason(&self, reason: &str) {
        if self.inner.released.get() {
            return;
        }
        let members = self.inner.members.borrow().clone();
        self.inner.graph.release_nodes(&members, reason);
        self.inner.members.borrow_mut().clear();
        self.inner.released.set(true);
    }

    fn track_node<T: 'static>(&self, node: Node<T>) -> Node<T> {
        self.assert_live();
        self.track(node.erased());
        node
    }

    fn track(&self, core: Core) {
        let mut members = self.inner.members.borrow_mut();
        if !members.iter().any(|member| member.ptr_eq(&core)) {
            members.push(core);
        }
    }

    fn assert_live(&self) {
        assert!(
            !self.inner.released.get(),
            "topology group '{}' has been released (D152)",
            self.name().unwrap_or("group")
        );
    }
}

impl Graph {
    pub fn new(opts: GraphOptions) -> Self {
        let environment = opts.environment;
        let kernel = GraphKernel::new(opts.report, environment);
        kernel.0.set_require_recipe(opts.require_recipe);
        Self {
            inner: Rc::new(GraphInner {
                name: opts.name,
                kernel,
                profile_enabled: Rc::new(Cell::new(opts.profile)),
                profile_stats: Rc::new(RefCell::new(HashMap::new())),
                restore_plans: RefCell::new(HashMap::new()),
                member_plans: RefCell::new(HashMap::new()),
                entries: RefCell::new(Vec::new()),
                by_id: RefCell::new(HashMap::new()),
                retired_ids: RefCell::new(HashSet::new()),
                mounts: RefCell::new(Vec::new()),
                seq: Cell::new(0),
                module_names: RefCell::new(HashSet::new()),
                clock: Rc::new(Cell::new(0)),
                topology_observers: RefCell::new(Vec::new()),
                topology_observer_active: Cell::new(0),
                topology_observer_free: RefCell::new(Vec::new()),
                topology_delivering: Cell::new(false),
                topology_queue: RefCell::new(VecDeque::new()),
            }),
        }
    }

    /// Allocate a module namespace without changing anonymous kernel ids.
    pub(crate) fn module_name(&self, prefix: &str) -> String {
        assert_local_name(prefix);
        let mut names = self.inner.module_names.borrow_mut();
        let registered = self.inner.by_id.borrow();
        let retired = self.inner.retired_ids.borrow();
        for index in 0usize.. {
            let candidate = if index == 0 {
                prefix.to_owned()
            } else {
                format!("{prefix}{index}")
            };
            let namespace = format!("{candidate}/");
            let occupied = names.contains(&candidate)
                || registered
                    .keys()
                    .chain(retired.iter())
                    .any(|id| id == &candidate || id.starts_with(&namespace));
            if !occupied {
                names.insert(candidate.clone());
                return candidate;
            }
        }
        unreachable!("the graph cannot exhaust usize module names")
    }

    /// Look up a registered graph node by stable id.
    pub fn find(&self, id: &str) -> Option<GraphNode> {
        self.core_at(id).map(GraphNode::new)
    }

    /// ctx-level power surface: the raw `(ctx)=>void` node factory.
    pub fn node<T: 'static, F: Fn(&Ctx) + 'static>(&self, deps: Vec<Core>, f: F) -> Node<T> {
        self.node_opts(deps, f, GraphNodeOpts::default())
    }

    pub fn node_opts<T: 'static, F: Fn(&Ctx) + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        self.node_opts_initial(deps, f, opts, None)
    }

    pub(crate) fn node_opts_initial<T: 'static, F: Fn(&Ctx) + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
        opts: GraphNodeOpts,
        initial: Option<T>,
    ) -> Node<T> {
        self.node_with_fn(deps, Rc::new(f), opts, initial)
    }

    /// A computed node given `f` itself as its function.
    pub(crate) fn node_with_fn<T: 'static>(
        &self,
        deps: Vec<Core>,
        f: NodeFn,
        opts: GraphNodeOpts,
        initial: Option<T>,
    ) -> Node<T> {
        self.assert_graph_local_deps(&deps, opts.name.as_deref().unwrap_or("node"));
        self.add("node", opts, move |kernel, id, node, seed| {
            kernel.node(Some(id), deps, node, f, initial, seed)
        })
    }

    /// Graph-owned state node with an initial value.
    pub fn state<T: 'static>(&self, initial: T) -> State<T> {
        self.state_opts(initial, GraphNodeOpts::default())
    }

    /// Graph-owned state node with an initial value and options.
    pub fn state_opts<T: 'static>(&self, initial: T, opts: GraphNodeOpts) -> State<T> {
        State::from_node(self.add("state", opts, move |kernel, id, node, seed| {
            kernel.state(Some(id), Some(initial), node, seed)
        }))
    }

    /// Graph-owned state node with no value yet.
    pub fn state_empty<T: 'static>(&self) -> State<T> {
        self.state_empty_opts(GraphNodeOpts::default())
    }

    /// Graph-owned state node with no value yet, with options.
    pub fn state_empty_opts<T: 'static>(&self, opts: GraphNodeOpts) -> State<T> {
        State::from_node(self.add("state", opts, |kernel, id, node, seed| {
            kernel.state::<T>(Some(id), None, node, seed)
        }))
    }

    /// ctx-level depless source; runs once on activation.
    pub fn producer<T: 'static, F: Fn(&Ctx) + 'static>(&self, f: F) -> Node<T> {
        self.producer_opts(f, GraphNodeOpts::default())
    }

    pub fn producer_opts<T: 'static, F: Fn(&Ctx) + 'static>(
        &self,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        let f: NodeFn = Rc::new(f);
        self.add("producer", opts, move |kernel, id, node, seed| {
            kernel.node::<T>(Some(id), Vec::new(), node, f, None, seed)
        })
    }

    /// Value-level derived sugar: the callback's `Some(value)` is the node's DATA. A
    /// `None` is a result that is not a value, and ends the node with ERROR as a panic
    /// in the callback does (O-common@2). Reads dep values through [`Values`], not raw
    /// `Ctx`.
    /// The callback runs once every dependency has a value, then whenever one sends
    /// DATA; the kernel itself has no such gate ([`Graph::node`] runs on whatever its
    /// dependencies hold).
    ///
    /// Contract: O-derived@2.
    ///
    /// # Panics
    ///
    /// Panics when `deps` is empty (a derived takes at least one dependency), names a
    /// node twice (O-common@2), or names a node of another graph.
    pub fn derived<T: 'static, F: Fn(&Values<'_>) -> Option<T> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
    ) -> Node<T> {
        self.derived_opts(deps, f, GraphNodeOpts::default())
    }

    /// [`Graph::derived`] with options.
    ///
    /// # Panics
    ///
    /// As [`Graph::derived`] does.
    pub fn derived_opts<T: 'static, F: Fn(&Values<'_>) -> Option<T> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        // A derived takes at least one dependency: one given none is refused when it
        // is built (graphrefly:D835).
        assert!(
            !deps.is_empty(),
            "derived: it takes at least one dependency"
        );
        self.assert_graph_local_deps(&deps, opts.name.as_deref().unwrap_or("derived"));
        // O-common@2: an operator's inputs are distinct nodes, refused when it is built.
        for (i, a) in deps.iter().enumerate() {
            assert!(
                !deps[..i].iter().any(|b| b.ptr_eq(a)),
                "derived: its inputs are distinct nodes"
            );
        }
        let f: NodeFn = Rc::new(move |ctx: &Ctx| run_derived(ctx, &f));
        self.add("derived", opts, move |kernel, id, node, seed| {
            kernel.node::<T>(Some(id), deps, node, f, None, seed)
        })
    }

    /// Value-level sink sugar, with derived's gate: the callback runs once every
    /// dependency has a value, then whenever one sends DATA. A run's returned cleanup
    /// replaces the previous run's and runs when the lifetime closes (R-lifetime@2).
    pub fn effect<F: Fn(&Values<'_>) -> Option<Box<dyn FnOnce()>> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
    ) -> Node<()> {
        self.effect_opts(deps, f, GraphNodeOpts::default())
    }

    pub fn effect_opts<F: Fn(&Values<'_>) -> Option<Box<dyn FnOnce()>> + 'static>(
        &self,
        deps: Vec<Core>,
        f: F,
        opts: GraphNodeOpts,
    ) -> Node<()> {
        self.assert_graph_local_deps(&deps, opts.name.as_deref().unwrap_or("effect"));
        let mut node_opts = opts.node.clone();
        // The effect keeps its latest per-run cleanup outside its private state, which a
        // checkpoint carries and a closure cannot be; the lifetime's cleanup runs it
        // (R-lifetime@2). Lifetimes of one instance follow each other, so one slot per
        // instance serves them all. A caller's own setup still runs first.
        let latest_cleanup: EffectCleanup = Rc::new(RefCell::new(None));
        let run_slot = latest_cleanup.clone();
        let user_setup = node_opts.setup.take();
        let node_opts = node_opts.with_setup(move |ctx| {
            let user_cleanup = user_setup.as_ref().and_then(|setup| (setup.0)(ctx));
            let latest_cleanup = latest_cleanup.clone();
            crate::lifetime::cleanup(move |closing| {
                let latest = latest_cleanup.borrow_mut().take();
                if let Some(latest) = latest {
                    latest();
                }
                if let Some(user_cleanup) = user_cleanup {
                    user_cleanup(closing);
                }
            })
        });
        let f: NodeFn = Rc::new(move |ctx: &Ctx| {
            if !sugar_gate(ctx) {
                return;
            }
            let values = Values::new(ctx.dep_records());
            *run_slot.borrow_mut() = f(&values);
        });
        let opts = GraphNodeOpts {
            node: node_opts,
            ..opts
        };
        self.add("effect", opts, move |kernel, id, node, seed| {
            kernel.node::<()>(Some(id), deps, node, f, None, seed)
        })
    }

    /// A transaction: `Ok` commits, `Err` or panic discards the body's writes and requests.
    pub fn batch<R, E>(&self, f: impl FnOnce() -> Result<R, E>) -> Result<R, E> {
        // The graph's own batch (R-graph-domain@3).
        crate::batch::batch_in(&self.inner.kernel.domain(), f)
    }

    /// The graph's concurrency domain.
    pub(crate) fn domain(&self) -> crate::node::DomainRef {
        self.inner.kernel.domain()
    }

    /// Instantiate a free-standing operator/source as a registered graph node (D43/D40).
    pub fn init_node<T: 'static>(
        &self,
        op: Operator<T>,
        deps: Vec<Core>,
        opts: GraphNodeOpts,
    ) -> Node<T> {
        self.assert_graph_local_deps(&deps, opts.name.as_deref().unwrap_or(op.factory));
        let mut opts = opts;
        if opts.restore.is_none() {
            opts.restore = op.recipe.clone();
        }
        let factory = op.factory;
        self.add(factory, opts, move |kernel, id, node, seed| {
            crate::operators::init_node_with(op, kernel, Some(id), deps, node, seed)
        })
    }

    /// The graph's topology as data (R-graph-surface@1, R-node@2): every node in
    /// creation order as `{ id, kind, deps, quiet }` and nothing else; `deps` are the
    /// current dependencies, a ctx.rewire's included. A value or a status is read from
    /// the node. It activates nothing and runs nothing.
    pub fn describe(&self) -> Vec<DescribeNode> {
        self.topology_with_prefix("")
            .nodes
            .into_iter()
            .map(|node| DescribeNode {
                id: node.id,
                kind: node.kind,
                deps: node.deps,
                quiet: node.quiet,
            })
            .collect()
    }

    /// Subscribes `sink` to each node in `ids` as an ordinary subscriber
    /// (R-graph-surface@1): a cold node is activated and stays active while observed,
    /// and each array a node delivers reaches `sink` as `{ id, msgs }`, in delivery
    /// order, its START array first. Returns the stop; after it, nothing more reaches
    /// `sink`, also in the middle of a wave.
    ///
    /// # Panics
    ///
    /// Panics when an id names no node of this graph.
    pub fn observe(
        &self,
        ids: &[&str],
        sink: impl Fn(&ObserveEvent<'_>) + 'static,
    ) -> Box<dyn FnOnce()> {
        let cores: Vec<(String, Core)> = ids
            .iter()
            .map(|id| {
                let core = self.core_at(id);
                let core = core.unwrap_or_else(|| panic!("observe: no node '{id}'"));
                ((*id).to_owned(), core)
            })
            .collect();
        let stopped = Rc::new(Cell::new(false));
        let sink = Rc::new(sink);
        let mut stops = Vec::with_capacity(cores.len());
        for (id, core) in cores {
            let stopped = stopped.clone();
            let sink = sink.clone();
            stops.push(Node::<AnyValue>::from_core(core).subscribe(
                move |msgs: &[Message<AnyValue>]| {
                    if !stopped.get() {
                        sink(&ObserveEvent { id: &id, msgs });
                    }
                },
            ));
        }
        Box::new(move || {
            stopped.set(true);
            for stop in stops {
                stop();
            }
        })
    }

    /// Holds the node `id` active as a subscriber that ignores what it receives
    /// (R-graph-surface@1); returns the release. Each retain is its own subscription.
    ///
    /// # Panics
    ///
    /// Panics when `id` names no node of this graph.
    pub fn retain(&self, id: &str) -> Box<dyn FnOnce()> {
        let core = self.core_at(id);
        let core = core.unwrap_or_else(|| panic!("retain: no node '{id}'"));
        Node::<AnyValue>::from_core(core).subscribe(|_| {})
    }

    fn collect_profile(
        &self,
        prefix: &str,
        nodes: &mut BTreeMap<String, NodeProfile>,
        total_invokes: &mut u64,
    ) {
        for entry in self.inner.entries.borrow().iter() {
            let stat = self.inner.profile_stats.borrow().get(&entry.id).copied();
            let invokes = stat.map_or(0, |s| s.invokes);
            *total_invokes += invokes;
            nodes.insert(
                format!("{prefix}{}", entry.id),
                NodeProfile {
                    invokes,
                    total_duration_ns: stat.map_or(0, |s| s.total_duration_ns),
                    last_duration_ns: stat.map_or(0, |s| s.last_duration_ns),
                    status: entry.core.status(),
                },
            );
        }
        for mount in self.inner.mounts.borrow().iter() {
            mount
                .graph
                .collect_profile(&format!("{prefix}{}::", mount.at), nodes, total_invokes);
        }
    }

    fn enable_profile_recorder_recursive(&self) {
        self.inner.profile_enabled.set(true);
        for mount in self.inner.mounts.borrow().iter() {
            mount.graph.enable_profile_recorder_recursive();
        }
    }

    pub(crate) fn checkpoint_entries(&self) -> Vec<crate::checkpoint::CheckpointEntry> {
        self.inner
            .entries
            .borrow()
            .iter()
            .map(|entry| crate::checkpoint::CheckpointEntry {
                id: entry.id.clone(),
                name: entry.name.clone(),
                meta: entry.meta.clone(),
                core: entry.core.clone(),
            })
            .collect()
    }

    pub(crate) fn checkpoint_mounts(&self) -> Vec<(String, Graph)> {
        self.inner
            .mounts
            .borrow()
            .iter()
            .map(|mount| (mount.at.clone(), mount.graph.clone()))
            .collect()
    }

    pub(crate) fn checkpoint_synthetic_id_for_core(&self, core: &Core) -> String {
        self.synthetic_id_for_core(core, "")
    }

    pub(crate) fn contains_core(&self, core: &Core) -> bool {
        core.same_graph_kernel(&self.inner.kernel)
            && self
                .inner
                .entries
                .borrow()
                .iter()
                .any(|entry| entry.core.ptr_eq(core))
    }

    pub(crate) fn restore_state_json_with_id(
        &self,
        id: String,
        opts: GraphNodeOpts,
    ) -> Node<GraphCheckpointJson> {
        self.add_with_id("state", id, opts, |kernel, id, node, seed| {
            kernel.state::<GraphCheckpointJson>(Some(id), None, node, seed)
        })
    }

    pub(crate) fn restore_node_with_id(
        &self,
        id: String,
        factory: String,
        deps: Vec<Core>,
        f: NodeFn,
        opts: GraphNodeOpts,
    ) -> Node<GraphCheckpointJson> {
        self.assert_graph_local_deps(&deps, &id);
        self.add_with_id(&factory, id, opts, move |kernel, id, node, seed| {
            kernel.node::<GraphCheckpointJson>(Some(id), deps, node, f, None, seed)
        })
    }

    /// Gives the node `id` this graph is about to build its saved policies and seed.
    pub(crate) fn plan_restore(&self, id: String, plan: RestorePlan) {
        self.inner.restore_plans.borrow_mut().insert(id, plan);
    }

    pub(crate) fn plan_member(&self, id: String, plan: MemberPlan) {
        self.inner.member_plans.borrow_mut().insert(id, plan);
    }

    pub(crate) fn planned_member(&self, id: &str) -> Option<Rc<BuildMember>> {
        let plans = self.inner.member_plans.borrow();
        Some(plans.get(id)?.build.clone())
    }

    /// A collection's node this restore has built before the collection.
    pub(crate) fn built_member(&self, id: &str) -> Option<Core> {
        let planned = self.inner.member_plans.borrow().contains_key(id);
        self.inner
            .by_id
            .borrow()
            .get(id)
            .filter(|_| planned)
            .cloned()
    }

    /// Builds a collection's node when a restore first looks it up, as a host's recipe may,
    /// unless the checkpoint records it with another recipe, which then builds it.
    fn member_at(&self, id: &str) -> Option<Core> {
        let own = self.inner.member_plans.borrow().get(id)?.ref_;
        if self.inner.restore_plans.borrow().get(id)?.ref_ != own {
            return None;
        }
        self.planned_member(id)?(self)
    }

    /// Drops the plans once the restore has built every node.
    pub(crate) fn forget_members(&self) {
        self.inner.member_plans.borrow_mut().clear();
    }

    pub(crate) fn mount_restored(&self, child: Graph, at: String) {
        crate::topology::mount(self, child, at);
    }

    /// Registers a node `build` makes with the id this graph gives it: its name, or
    /// `factory#n` (graphrefly-rs:D15 (5)).
    fn add<T: 'static>(
        &self,
        factory: &str,
        opts: GraphNodeOpts,
        build: impl FnOnce(&GraphKernel, String, NodeOpts, Option<NodeSeed>) -> Node<T>,
    ) -> Node<T> {
        let id = opts.name.clone().unwrap_or_else(|| {
            let next = self.inner.seq.get();
            self.inner.seq.set(next + 1);
            format!("{factory}#{next}")
        });
        self.add_with_id(factory, id, opts, build)
    }

    pub(crate) fn empty_source<T: 'static>(&self, factory: &str, opts: GraphNodeOpts) -> Node<T> {
        self.add(factory, opts, |kernel, id, node, seed| {
            kernel.state::<T>(Some(id), None, node, seed)
        })
    }

    fn add_with_id<T: 'static>(
        &self,
        factory: &str,
        id: String,
        opts: GraphNodeOpts,
        build: impl FnOnce(&GraphKernel, String, NodeOpts, Option<NodeSeed>) -> Node<T>,
    ) -> Node<T> {
        assert_local_name(&id);
        if let Some(name) = &opts.name {
            assert_local_name(name);
        }
        assert!(
            !self.inner.by_id.borrow().contains_key(&id),
            "duplicate graph node id '{id}'"
        );
        assert!(
            !self.inner.retired_ids.borrow().contains(&id),
            "graph node id '{id}' has been released from this graph lifecycle (D122)"
        );
        let mut node_opts = opts.node.clone();
        // A registered factory reference is the instance's recipe (R-node,
        // R-checkpoint); an explicit NodeOpts.recipe wins.
        if node_opts.recipe.is_none() {
            node_opts.recipe = opts.restore.as_ref().map(RestoreFactoryMeta::to_recipe);
        }
        // A restore gives the node its saved policies and seed at construction
        // (R-checkpoint, graphrefly-rs:D15 (5)).
        let plan = self.inner.restore_plans.borrow_mut().remove(&id);
        let mut seed = None;
        let mut wrap = None;
        if let Some(plan) = plan {
            let (quiet, complete, error, invalidate) = plan.policies;
            node_opts.quiet = quiet;
            node_opts.complete = complete;
            node_opts.error = error;
            node_opts.invalidate = invalidate;
            seed = plan.seed;
            wrap = plan.wrap;
        }
        let node = build(&self.inner.kernel, id.clone(), node_opts, seed);
        let core = node.erased();
        if let Some(wrap) = wrap {
            core.wrap_fn(wrap);
        }
        if !core.is_state() {
            let stats = self.inner.profile_stats.clone();
            let enabled = self.inner.profile_enabled.clone();
            let stat_id = id.clone();
            core.wrap_fn(move |f| profiled(f, stat_id, stats, enabled));
        }
        let entry = Entry {
            core: core.clone(),
            id: id.clone(),
            name: opts.name,
            factory: factory.to_owned(),
            meta: opts.meta,
        };
        let weak_inner = Rc::downgrade(&self.inner);
        let topology_id = id.clone();
        core.set_topology_deps_changed_observer(Rc::new(move |old_deps, new_deps| {
            if let Some(inner) = weak_inner.upgrade() {
                Graph { inner }.emit_topology_deps_changed(&topology_id, old_deps, new_deps);
            }
        }));
        self.inner.by_id.borrow_mut().insert(id.clone(), core);
        self.inner.entries.borrow_mut().push(entry);
        if let Some(n) = id
            .rsplit_once('#')
            .and_then(|(_, n)| n.parse::<usize>().ok())
        {
            self.inner.seq.set(self.inner.seq.get().max(n + 1));
        }
        self.emit_topology_node_registered(&id);
        node
    }

    pub(crate) fn release_nodes(&self, nodes: &[Core], reason: &str) {
        let mut release_entries: Vec<(String, Core)> = Vec::new();
        for node in nodes {
            if release_entries.iter().any(|(_, core)| core.ptr_eq(node)) {
                continue;
            }
            let found = self
                .inner
                .entries
                .borrow()
                .iter()
                .find(|entry| entry.core.ptr_eq(node))
                .map(|entry| (entry.id.clone(), entry.core.clone()));
            if let Some(entry) = found {
                release_entries.push(entry);
            }
        }
        if release_entries.is_empty() {
            return;
        }
        let release_ids = release_entries
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<HashSet<_>>();
        let release_cores = release_entries
            .iter()
            .map(|(_, core)| core.clone())
            .collect::<Vec<_>>();
        for entry in self.inner.entries.borrow().iter() {
            if release_ids.contains(&entry.id) {
                continue;
            }
            for dep in entry.core.deps() {
                if let Some((dep_id, _)) = release_entries
                    .iter()
                    .find(|(_, released)| released.ptr_eq(&dep))
                {
                    panic!(
                        "graph: cannot release node group for {reason}; '{}' still depends on '{}' (D122)",
                        entry.id, dep_id
                    );
                }
            }
        }
        for (id, core) in &release_entries {
            assert!(
                core.runtime_is_quiescent_for_release(),
                "graph: cannot release node group for {reason}; '{id}' is not runtime-quiescent (D124)"
            );
            let internal_subscribers = release_cores
                .iter()
                .filter(|dependent| dependent.is_active())
                .flat_map(|dependent| dependent.deps())
                .filter(|dep| dep.ptr_eq(core))
                .count();
            assert!(
                core.external_subscriber_count_for_release() <= internal_subscribers,
                "graph: cannot release node group for {reason}; '{id}' still has live subscribers (D124)"
            );
        }
        let release_events = if self.has_topology_observers() {
            release_entries
                .iter()
                .filter_map(|(id, core)| {
                    self.inner
                        .entries
                        .borrow()
                        .iter()
                        .find(|entry| entry.id == *id && entry.core.ptr_eq(core))
                        .map(|entry| {
                            (
                                entry.id.clone(),
                                entry.factory.clone(),
                                self.topology_deps(&entry.core.deps()),
                            )
                        })
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        {
            let mut entries = self.inner.entries.borrow_mut();
            entries.retain(|entry| !release_ids.contains(&entry.id));
        }
        {
            let mut by_id = self.inner.by_id.borrow_mut();
            let mut retired = self.inner.retired_ids.borrow_mut();
            for id in &release_ids {
                by_id.remove(id);
                retired.insert(id.clone());
            }
        }
        let mut pending = release_cores.iter().rev().cloned().collect::<Vec<_>>();
        let mut first_panic = None;
        while !pending.is_empty() {
            let before = pending.len();
            let mut index = 0;
            while index < pending.len() {
                if pending[index].subscriber_count() != 0 {
                    index += 1;
                    continue;
                }
                let core = pending.remove(index);
                let result = catch_unwind(AssertUnwindSafe(|| {
                    assert!(
                        core.release_runtime_for_graph(),
                        "graph: cannot release node group for {reason}; runtime became non-quiescent (D124)"
                    );
                }));
                if let Err(panic) = result {
                    if first_panic.is_none() {
                        first_panic = Some(panic);
                    }
                }
            }
            if pending.len() == before {
                break;
            }
        }
        if pending.is_empty() {
            for (id, factory, deps) in release_events {
                self.emit_topology_node_released(id, factory, deps);
            }
        }
        if let Some(panic) = first_panic {
            resume_unwind(panic);
        }
        assert!(
            pending.is_empty(),
            "graph: cannot release node group for {reason}; internal release order did not quiesce (D124)"
        );
    }

    /// The node registered as `id`, looking through a mounted graph for a
    /// `mount::id` path (mounting is this package's own).
    fn core_at(&self, id: &str) -> Option<Core> {
        if let Some(core) = self.inner.by_id.borrow().get(id).cloned() {
            return Some(core);
        }
        if let Some(core) = self.member_at(id) {
            return Some(core);
        }
        // Dynamic inner nodes share describe's identity without a second registry.
        let mut pending: Vec<Core> = self
            .inner
            .entries
            .borrow()
            .iter()
            .map(|entry| entry.core.clone())
            .collect();
        let mut seen = HashSet::new();
        while let Some(core) = pending.pop() {
            if !seen.insert(core.identity_key()) {
                continue;
            }
            if core.graph_id() == id {
                return Some(core);
            }
            pending.extend(core.deps());
        }
        let (at, rest) = id.split_once("::")?;
        let child = self
            .inner
            .mounts
            .borrow()
            .iter()
            .find(|m| m.at == at)
            .map(|m| m.graph.clone())?;
        child.core_at(rest)
    }

    /// Holds `node` active, as [`Graph::retain`] does, for a bundle that has the
    /// handle rather than the id.
    pub(crate) fn hold<T: 'static>(&self, node: &Node<T>) -> Box<dyn FnOnce()> {
        let id = self
            .registered_id_for_core(&node.erased(), "")
            .expect("graph: cannot hold a node this graph has not registered");
        self.retain(&id)
    }

    fn assert_graph_local_deps(&self, deps: &[Core], label: &str) {
        for dep in deps {
            assert!(
                dep.same_graph_kernel(&self.inner.kernel),
                "{label} dep belongs to a different graph; cross-graph deps require a wire bridge"
            );
        }
    }

    fn assert_registered_core(&self, core: &Core, label: &str) {
        assert!(
            core.same_graph_kernel(&self.inner.kernel),
            "{label} belongs to a different graph; cross-graph deps require a wire bridge"
        );
        assert!(
            self.inner
                .entries
                .borrow()
                .iter()
                .any(|entry| entry.core.ptr_eq(core)),
            "{label} is not a registered graph node (D152)"
        );
    }

    fn registered_id_for_core(&self, core: &Core, prefix: &str) -> Option<String> {
        self.inner
            .entries
            .borrow()
            .iter()
            .find(|entry| entry.core.ptr_eq(core))
            .map(|entry| format!("{prefix}{}", entry.id))
    }

    fn synthetic_id_for_core(&self, core: &Core, prefix: &str) -> String {
        format!("{prefix}{}", core.graph_id())
    }

    fn id_for_core(&self, core: &Core, prefix: &str) -> String {
        self.registered_id_for_core(core, prefix)
            .unwrap_or_else(|| self.synthetic_id_for_core(core, prefix))
    }

    fn topology_deps(&self, deps: &[Core]) -> Vec<String> {
        deps.iter().map(|dep| self.id_for_core(dep, "")).collect()
    }

    fn has_topology_observers(&self) -> bool {
        self.inner.topology_observer_active.get() > 0
    }

    fn emit_topology_node_registered(&self, id: &str) {
        if !self.has_topology_observers() {
            return;
        }
        let Some(entry) = self
            .inner
            .entries
            .borrow()
            .iter()
            .find(|entry| entry.id == id)
            .cloned()
        else {
            return;
        };
        let seq = self.inner.clock.get();
        self.inner.clock.set(seq + 1);
        self.emit_topology_event(TopologyEvent {
            kind: TopologyEventKind::NodeRegistered,
            path: entry.id,
            deps: self.topology_deps(&entry.core.deps()),
            prev_deps: None,
            factory: Some(entry.factory),
            seq,
        });
    }

    fn emit_topology_deps_changed(&self, id: &str, old_deps: &[Core], new_deps: &[Core]) {
        if !self.has_topology_observers() {
            return;
        }
        if self.find(id).is_none() {
            return;
        }
        let seq = self.inner.clock.get();
        self.inner.clock.set(seq + 1);
        self.emit_topology_event(TopologyEvent {
            kind: TopologyEventKind::DepsChanged,
            path: id.to_owned(),
            deps: self.topology_deps(new_deps),
            prev_deps: Some(self.topology_deps(old_deps)),
            factory: None,
            seq,
        });
    }

    fn emit_topology_node_released(&self, path: String, factory: String, deps: Vec<String>) {
        if !self.has_topology_observers() {
            return;
        }
        let seq = self.inner.clock.get();
        self.inner.clock.set(seq + 1);
        self.emit_topology_event(TopologyEvent {
            kind: TopologyEventKind::NodeReleased,
            path,
            deps,
            prev_deps: None,
            factory: Some(factory),
            seq,
        });
    }

    fn emit_topology_mount_changed(&self, path: String) {
        if !self.has_topology_observers() {
            return;
        }
        let seq = self.inner.clock.get();
        self.inner.clock.set(seq + 1);
        self.emit_topology_event(TopologyEvent {
            kind: TopologyEventKind::MountChanged,
            path,
            deps: Vec::new(),
            prev_deps: None,
            factory: Some("mount".to_owned()),
            seq,
        });
    }

    fn ensure_mounted_topology_forwarders(&self) {
        if !self.has_topology_observers() {
            return;
        }
        let parent = Rc::downgrade(&self.inner);
        for mount in self.inner.mounts.borrow().iter() {
            if mount.topology_observer.borrow().is_some() {
                continue;
            }
            let parent = parent.clone();
            let mount_path = mount.at.clone();
            let observer = crate::topology::observe(&mount.graph).subscribe(move |event| {
                if let Some(inner) = parent.upgrade() {
                    Graph { inner }.emit_mounted_topology_event(&mount_path, event);
                }
            });
            *mount.topology_observer.borrow_mut() = Some(observer);
        }
    }

    fn release_mounted_topology_forwarders(&self) {
        for mount in self.inner.mounts.borrow().iter() {
            mount.topology_observer.borrow_mut().take();
        }
    }

    fn emit_mounted_topology_event(&self, mount_path: &str, event: TopologyEvent) {
        if !self.has_topology_observers() {
            return;
        }
        let seq = self.inner.clock.get();
        self.inner.clock.set(seq + 1);
        self.emit_topology_event(TopologyEvent {
            kind: event.kind,
            path: prefix_topology_path(mount_path, &event.path),
            deps: event
                .deps
                .iter()
                .map(|dep| prefix_topology_path(mount_path, dep))
                .collect(),
            prev_deps: event.prev_deps.map(|deps| {
                deps.iter()
                    .map(|dep| prefix_topology_path(mount_path, dep))
                    .collect()
            }),
            factory: event.factory,
            seq,
        });
    }

    fn emit_topology_event(&self, event: TopologyEvent) {
        if self.inner.topology_delivering.get() {
            self.inner.topology_queue.borrow_mut().push_back(event);
            return;
        }
        self.inner.topology_delivering.set(true);
        let mut current = Some(event);
        while let Some(event) = current {
            let observers = self
                .inner
                .topology_observers
                .borrow()
                .iter()
                .enumerate()
                .filter_map(|(id, entry)| entry.clone().map(|entry| (id, entry)))
                .collect::<Vec<_>>();
            for (id, observer) in observers {
                let still_active = self
                    .inner
                    .topology_observers
                    .borrow()
                    .get(id)
                    .and_then(Option::as_ref)
                    .is_some_and(|current| Rc::ptr_eq(&current.sink, &observer.sink));
                if !still_active {
                    continue;
                }
                if observer
                    .path
                    .as_deref()
                    .is_some_and(|path| !topology_path_matches(&event.path, path))
                {
                    continue;
                }
                let _ = catch_unwind(AssertUnwindSafe(|| (observer.sink)(event.clone())));
            }
            current = self.inner.topology_queue.borrow_mut().pop_front();
        }
        self.inner.topology_delivering.set(false);
    }

    fn topology_with_prefix(&self, prefix: &str) -> TopologySnapshot {
        let entries = self.inner.entries.borrow().clone();
        let mut nodes = Vec::with_capacity(entries.len());
        let mut discovered: Vec<Core> = Vec::new();
        for entry in &entries {
            let id = format!("{prefix}{}", entry.id);
            let deps: Vec<String> = entry
                .core
                .deps()
                .iter()
                .map(|dep| {
                    if self.registered_id_for_core(dep, prefix).is_none()
                        && !discovered.iter().any(|d| d.ptr_eq(dep))
                    {
                        discovered.push(dep.clone());
                    }
                    self.id_for_core(dep, prefix)
                })
                .collect();
            nodes.push(TopologyNode {
                id,
                name: entry.name.clone(),
                factory: entry.factory.clone(),
                kind: DescribeKind::of(&entry.core),
                deps,
                quiet: entry.core.is_quiet(),
                meta: if entry.meta.is_empty() {
                    None
                } else {
                    Some(entry.meta.clone())
                },
            });
        }
        let mut seen = HashSet::new();
        let mut i = 0;
        while i < discovered.len() {
            let core = discovered[i].clone();
            i += 1;
            let key = core.identity_key();
            if !seen.insert(key) {
                continue;
            }
            let id = self.synthetic_id_for_core(&core, prefix);
            let deps: Vec<String> = core
                .deps()
                .iter()
                .map(|dep| {
                    if self.registered_id_for_core(dep, prefix).is_none()
                        && !discovered.iter().any(|d| d.ptr_eq(dep))
                    {
                        discovered.push(dep.clone());
                    }
                    self.id_for_core(dep, prefix)
                })
                .collect();
            nodes.push(TopologyNode {
                id,
                name: None,
                factory: core.factory().unwrap_or_else(|| "?".to_owned()),
                kind: DescribeKind::of(&core),
                deps,
                quiet: core.is_quiet(),
                meta: None,
            });
        }
        let subgraphs = self
            .inner
            .mounts
            .borrow()
            .iter()
            .map(|m| {
                let mount_path = format!("{prefix}{}", m.at);
                let mut child = m.graph.topology_with_prefix(&format!("{mount_path}::"));
                child.name = Some(mount_path);
                child
            })
            .collect::<Vec<_>>();
        TopologySnapshot {
            name: self.inner.name.clone(),
            nodes,
            subgraphs: if subgraphs.is_empty() {
                None
            } else {
                Some(subgraphs)
            },
        }
    }

    fn contains_graph(&self, target: &Graph) -> bool {
        Rc::ptr_eq(&self.inner, &target.inner)
            || self
                .inner
                .mounts
                .borrow()
                .iter()
                .any(|m| m.graph.contains_graph(target))
    }
}

/// Construct a graph (D4 graph verb).
pub fn graph() -> Graph {
    Graph::new(GraphOptions::default())
}

pub fn graph_opts(opts: GraphOptions) -> Graph {
    Graph::new(opts)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopologyOpts {
    pub explain: Option<Explain>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Explain {
    pub from: String,
    pub to: String,
}

/// One run of a `derived` node: behind the gate, the callback's value is the node's
/// DATA. A callback that returns `None` gave a result that is not a value, which is
/// the node's ERROR as a panic in it is (O-common@2, R-messages, R-failure). Shared
/// with restore, so a restored derived is the same sugar.
pub(crate) fn run_derived<T: 'static>(ctx: &Ctx, f: &dyn Fn(&Values<'_>) -> Option<T>) {
    if !sugar_gate(ctx) {
        return;
    }
    let values = Values::new(ctx.dep_records());
    match f(&values) {
        Some(value) => ctx.down(crate::protocol::data_wave([value])),
        // The kernel makes the panic the node's ERROR, with this text as its payload.
        None => panic!("{DERIVED_RESULT_IS_NO_VALUE}"),
    }
}

/// The ERROR payload of a `derived` whose callback returned `None`.
const DERIVED_RESULT_IS_NO_VALUE: &str =
    "derived: its callback's result is not a value (O-common@2, R-messages)";

/// The gate of `derived` and `effect` (sugar, not kernel: graphrefly:D797 (9)):
/// the callback runs once every dependency has a value, and after that when a
/// dependency sent DATA in this invocation. A dependency's latest value is kept while
/// the gate waits, so the first callback sees every value. An effect with no
/// dependencies runs on its first run.
fn sugar_gate(ctx: &Ctx) -> bool {
    let mut fresh = ctx.dep_len() == 0;
    for dep in ctx.deps() {
        if !dep.has() {
            return false;
        }
        fresh |= dep.raw_waves().iter().any(|wave| !wave.is_empty());
    }
    fresh
}

/// Read-only value-level view over a node fn's dependency snapshot (D27/R-primary-api-clean).
///
/// Value-level sugar sees values only (R-primary-api-clean@2): each dependency's
/// latest value and the one before it. Arrays, terminals given as input, a manual
/// INVALIDATE and the policies belong to the ctx-level node ([`Graph::node`]).
///
/// ```compile_fail
/// let g = graphrefly::graph();
/// let s = g.state(1i32);
/// let _ = g.derived::<i32, _>(vec![s.erased()], |values| {
///     let _arrays = values.batches::<i32>(0); // arrays are ctx-level
///     Some(0)
/// });
/// ```
///
/// ```compile_fail
/// let g = graphrefly::graph();
/// let s = g.state(1i32);
/// let _ = g.derived::<i32, _>(vec![s.erased()], |values| {
///     let _ended = values.terminal(0); // a terminal given as input is ctx-level
///     Some(0)
/// });
/// ```
pub struct Values<'a> {
    records: &'a [DepRecord],
}

impl<'a> Values<'a> {
    fn new(records: &'a [DepRecord]) -> Self {
        Self { records }
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Dep `i`'s latest value: the last DATA it delivered, in this run or before. Once
    /// the gate has opened every dependency has one (`None` only if it is not a `T`).
    pub fn value<T: 'static>(&self, i: usize) -> Option<Rc<T>> {
        self.records
            .get(i)
            .and_then(|r| r.latest.clone())
            .and_then(|a| a.downcast::<T>().ok())
    }

    /// Value-level derived helper: last committed DATA before dep `i`'s current batch.
    /// This is graph sugar, not part of the raw `Ctx` dep-value surface (D77).
    pub fn prev<T: 'static>(&self, i: usize) -> Option<Rc<T>> {
        self.records
            .get(i)
            .and_then(|r| r.prev_data.clone())
            .and_then(|a| a.downcast::<T>().ok())
    }
}

/// A graph-layer erased node handle returned by [`Graph::find`].
///
/// This is intentionally not `Node<AnyValue>`: typed `Node<T>::cache()` downcasts to `T`,
/// while an erased cache should expose the raw `AnyValue` payload.
#[derive(Clone)]
pub struct GraphNode {
    core: Core,
}

impl GraphNode {
    fn new(core: Core) -> Self {
        Self { core }
    }

    pub fn core(&self) -> Core {
        self.core.clone()
    }

    /// The state handle of a found state node, the host's way to write it
    /// (graphrefly-rs:D3); `None` for a computed node. The value type is the caller's
    /// to know, as with every erased read.
    #[must_use]
    pub fn as_state<T: 'static>(&self) -> Option<State<T>> {
        self.core
            .is_state()
            .then(|| State::from_node(Node::from_core(self.core.clone())))
    }

    /// The typed handle of a found node, for reading and subscribing; the value type
    /// is the caller's to know, as with every erased read.
    #[must_use]
    pub fn as_node<T: 'static>(&self) -> Node<T> {
        Node::from_core(self.core.clone())
    }

    pub fn status(&self) -> Status {
        self.core.status()
    }

    pub fn cache_any(&self) -> Option<AnyValue> {
        self.core.cache_any()
    }

    pub fn deps(&self) -> Vec<Core> {
        self.core.deps()
    }

    /// Subscribes a sink, called once per array (R-wave).
    pub fn subscribe(&self, sink: impl Fn(&[Message<AnyValue>]) + 'static) -> Box<dyn FnOnce()> {
        Node::<AnyValue>::from_core(self.core.clone()).subscribe(sink)
    }
}

/// D39 describe snapshot: flat nodes/edges plus mounted subgraphs.
#[derive(Debug, Clone, PartialEq)]
pub struct TopologySnapshot {
    pub name: Option<String>,
    pub nodes: Vec<TopologyNode>,
    pub subgraphs: Option<Vec<TopologySnapshot>>,
}

impl TopologySnapshot {
    /// Derive edges from the ordered dependencies; nodes are the only stored source.
    pub fn edges(&self) -> Vec<TopologyEdge> {
        self.nodes
            .iter()
            .flat_map(|node| {
                node.deps.iter().map(|dep| TopologyEdge {
                    from: dep.clone(),
                    to: node.id.clone(),
                })
            })
            .collect()
    }
}

/// One node of [`Graph::describe`] (R-graph-surface@1): exactly its id, kind,
/// current dependencies and whether it is quiet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeNode {
    /// The node's id in the graph.
    pub id: String,
    /// A state or a computed node.
    pub kind: DescribeKind,
    /// The current dependencies' ids, in order.
    pub deps: Vec<String>,
    /// Whether the node is quiet (R-wave@2).
    pub quiet: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopologyNode {
    pub id: String,
    pub name: Option<String>,
    pub factory: String,
    /// Whether the node is a state or a computed node (R-node@2).
    pub kind: DescribeKind,
    /// The current dependencies, in order (R-node@2).
    pub deps: Vec<String>,
    /// Whether the node is quiet (R-node@2, R-wave@2).
    pub quiet: bool,
    pub meta: Option<BTreeMap<String, String>>,
}

/// What kind of node a [`TopologyNode`] is (R-node@2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DescribeKind {
    /// A state node: no function and no dependencies.
    State,
    /// A computed node.
    Node,
}

impl DescribeKind {
    fn of(core: &Core) -> Self {
        if core.is_state() {
            Self::State
        } else {
            Self::Node
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyEdge {
    pub from: String,
    pub to: String,
}

/// One array a node delivered to [`Graph::observe`] (R-graph-surface@1): no tier and
/// no sequence; events arrive in delivery order.
#[derive(Clone, Copy)]
pub struct ObserveEvent<'a> {
    /// The observed node's id.
    pub id: &'a str,
    /// The array, as the node delivered it.
    pub msgs: &'a [Message<AnyValue>],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopologyEventKind {
    NodeRegistered,
    DepsChanged,
    NodeReleased,
    MountChanged,
}

#[derive(Clone)]
pub struct TopologyEvent {
    pub kind: TopologyEventKind,
    pub path: String,
    pub deps: Vec<String>,
    pub prev_deps: Option<Vec<String>>,
    pub factory: Option<String>,
    pub seq: u64,
}

pub struct GraphTopologyObserver {
    graph: Graph,
    id: usize,
    active: bool,
}

#[derive(Clone)]
pub struct TopologyStream {
    graph: Graph,
    path: Option<String>,
}

impl TopologyStream {
    pub fn subscribe(&self, sink: impl Fn(TopologyEvent) + 'static) -> GraphTopologyObserver {
        let id = self
            .graph
            .inner
            .topology_observer_free
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| {
                let mut observers = self.graph.inner.topology_observers.borrow_mut();
                let id = observers.len();
                observers.push(None);
                id
            });
        let mut observers = self.graph.inner.topology_observers.borrow_mut();
        observers[id] = Some(TopologyObserverEntry {
            path: self.path.clone(),
            sink: Rc::new(sink),
        });
        self.graph
            .inner
            .topology_observer_active
            .set(self.graph.inner.topology_observer_active.get() + 1);
        self.graph.ensure_mounted_topology_forwarders();
        GraphTopologyObserver {
            graph: self.graph.clone(),
            id,
            active: true,
        }
    }
}

impl GraphTopologyObserver {
    pub fn unsubscribe(mut self) {
        self.unsubscribe_inner();
    }

    fn unsubscribe_inner(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let mut release_forwarders = false;
        if let Some(slot) = self
            .graph
            .inner
            .topology_observers
            .borrow_mut()
            .get_mut(self.id)
        {
            if slot.take().is_some() {
                let active = self
                    .graph
                    .inner
                    .topology_observer_active
                    .get()
                    .saturating_sub(1);
                self.graph.inner.topology_observer_active.set(active);
                release_forwarders = active == 0;
                self.graph
                    .inner
                    .topology_observer_free
                    .borrow_mut()
                    .push(self.id);
            }
        }
        if release_forwarders {
            self.graph.release_mounted_topology_forwarders();
        }
    }
}

impl Drop for GraphTopologyObserver {
    fn drop(&mut self) {
        self.unsubscribe_inner();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeProfile {
    pub invokes: u64,
    pub total_duration_ns: u128,
    pub last_duration_ns: u128,
    pub status: Status,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Profile {
    pub total_invokes: u64,
    pub nodes: BTreeMap<String, NodeProfile>,
}

fn explain_subset(snapshot: TopologySnapshot, explain: &Explain) -> TopologySnapshot {
    let snapshot = flatten_describe_snapshot(snapshot);
    let mut fwd: HashMap<String, Vec<String>> = HashMap::new();
    let mut rev: HashMap<String, Vec<String>> = HashMap::new();
    for edge in snapshot.edges() {
        fwd.entry(edge.from.clone())
            .or_default()
            .push(edge.to.clone());
        rev.entry(edge.to.clone())
            .or_default()
            .push(edge.from.clone());
    }
    let from_reach = reachable(&explain.from, &fwd);
    let to_reach = reachable(&explain.to, &rev);
    let on_path: HashSet<String> = from_reach.intersection(&to_reach).cloned().collect();
    TopologySnapshot {
        name: snapshot.name,
        nodes: snapshot
            .nodes
            .into_iter()
            .filter(|node| on_path.contains(&node.id))
            .map(|mut node| {
                node.deps.retain(|dep| on_path.contains(dep));
                node
            })
            .collect(),
        subgraphs: None,
    }
}

fn flatten_describe_snapshot(mut snapshot: TopologySnapshot) -> TopologySnapshot {
    if let Some(subgraphs) = snapshot.subgraphs.take() {
        for child in subgraphs {
            let mut child = flatten_describe_snapshot(child);
            snapshot.nodes.append(&mut child.nodes);
        }
    }
    snapshot
}

fn reachable(start: &str, adj: &HashMap<String, Vec<String>>) -> HashSet<String> {
    let mut seen = HashSet::from([start.to_owned()]);
    let mut stack = vec![start.to_owned()];
    while let Some(current) = stack.pop() {
        for next in adj.get(&current).into_iter().flatten() {
            if seen.insert(next.clone()) {
                stack.push(next.clone());
            }
        }
    }
    seen
}

fn topology_path_matches(event_path: &str, path: &str) -> bool {
    event_path == path || event_path.starts_with(&format!("{path}::"))
}

fn prefix_topology_path(prefix: &str, path: &str) -> String {
    format!("{prefix}::{path}")
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;

    use super::*;

    /// A producer whose lifetime cleanup runs `on_close`.
    fn producer_with_cleanup(g: &Graph, name: &str, on_close: Rc<dyn Fn()>) -> Node<i32> {
        g.producer_opts(
            |_| {},
            GraphNodeOpts::named(name).with_node(NodeOpts::default().with_setup(move |_| {
                let on_close = on_close.clone();
                crate::lifetime::cleanup(move |_| on_close())
            })),
        )
    }

    #[test]
    fn release_nodes_after_a_cleanup_panic_releases_every_node() {
        // R-failure@3: a cleanup's panic goes to the host reporter and the close
        // completes, so a later node's cleanup still runs and the release succeeds.
        let reports = Rc::new(RefCell::new(Vec::new()));
        let g = graph_opts(GraphOptions::default().with_report({
            let reports = reports.clone();
            move |f: &crate::HostFailure| reports.borrow_mut().push(f.clone())
        }));
        let panic_node = producer_with_cleanup(&g, "panic", Rc::new(|| panic!("cleanup boom")));
        let later_released = Rc::new(Cell::new(false));
        let later_node = producer_with_cleanup(&g, "later", {
            let flag = later_released.clone();
            Rc::new(move || flag.set(true))
        });
        let u1 = panic_node.subscribe(|_| {});
        let u2 = later_node.subscribe(|_| {});
        u1();
        u2();
        g.release_nodes(&[later_node.erased(), panic_node.erased()], "test");

        assert!(g.find("panic").is_none() && g.find("later").is_none());
        assert!(later_released.get());
        assert_eq!(
            *reports.borrow(),
            vec![crate::HostFailure {
                source: "cleanup".into(),
                error: "cleanup boom".into()
            }]
        );
    }

    #[test]
    fn release_nodes_emits_node_released_after_a_cleanup_panic() {
        let g = graph();
        let panic_node = producer_with_cleanup(&g, "panic", Rc::new(|| panic!("cleanup boom")));
        let u = panic_node.subscribe(|_| {});
        u();
        let events = Rc::new(RefCell::new(Vec::new()));
        let event_sink = events.clone();
        let observer = crate::topology::observe(&g)
            .subscribe(move |event| event_sink.borrow_mut().push(event));

        g.release_nodes(&[panic_node.erased()], "test");

        observer.unsubscribe();
        let events = events.borrow();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, TopologyEventKind::NodeReleased);
        assert_eq!(events[0].path, "panic");
        assert_eq!(events[0].factory.as_deref(), Some("producer"));
        assert_eq!(events[0].deps, Vec::<String>::new());
        assert_eq!(events[0].seq, 0);
        assert!(g.find("panic").is_none());
    }

    #[test]
    fn release_nodes_still_rejects_public_subscribers() {
        let g = graph();
        let group = crate::topology::group_opts(&g, TopologyGroupOptions::named("child"));
        let child = group.state_opts(1, GraphNodeOpts::named("child/value"));
        let public_subscriber = child.subscribe(|_| {});
        let observer = g.observe(&["child/value"], |_| {});

        let result = catch_unwind(AssertUnwindSafe(|| group.release()));

        observer();
        public_subscriber();
        group.release();
        assert!(result.is_err());
        assert!(
            g.find("child/value").is_none(),
            "after public subscriber detaches, release can proceed"
        );
    }
}

/// Optional topology and profiling utilities. They do not activate nodes.
pub mod topology {
    use super::*;

    use std::collections::BTreeSet;

    use crate::diagnostics::{DescribeChangeset, DescribeEvent};

    #[derive(Debug, Default)]
    struct FlatSnapshot {
        nodes: BTreeMap<String, TopologyNode>,
        edges: BTreeMap<(String, String), TopologyEdge>,
        subgraphs: BTreeSet<String>,
    }

    fn flatten_for_diff(snapshot: &TopologySnapshot) -> FlatSnapshot {
        fn visit(snapshot: &TopologySnapshot, index_path: &str, flat: &mut FlatSnapshot) {
            for node in &snapshot.nodes {
                flat.nodes.insert(node.id.clone(), node.clone());
            }
            for edge in &snapshot.edges() {
                flat.edges
                    .insert((edge.from.clone(), edge.to.clone()), edge.clone());
            }
            if let Some(children) = &snapshot.subgraphs {
                for (index, child) in children.iter().enumerate() {
                    let prefixed = child.nodes.iter().find_map(|node| {
                        node.id
                            .rsplit_once("::")
                            .map(|(prefix, _)| prefix.to_owned())
                    });
                    let key = prefixed.unwrap_or_else(|| {
                        child
                            .name
                            .clone()
                            .unwrap_or_else(|| format!("{index_path}{index}"))
                    });
                    flat.subgraphs.insert(key.clone());
                    visit(child, &format!("{key}/"), flat);
                }
            }
        }

        let mut flat = FlatSnapshot::default();
        visit(snapshot, "", &mut flat);
        flat
    }

    fn meta_or_empty(node: &TopologyNode) -> BTreeMap<String, String> {
        node.meta.clone().unwrap_or_default()
    }

    /// Pure topology delta from one [`snapshot`] result to another.
    ///
    /// Values/status changes are intentionally not topology events; use observe/profile for runtime
    /// data. This helper never reads live nodes and does not create a topology stream.
    ///
    /// ```compile_fail
    /// use graphrefly::topology_diff;
    /// ```
    /// ```compile_fail
    /// use graphrefly::diagnostics::topology_diff;
    /// ```
    pub fn diff(prev: &TopologySnapshot, next: &TopologySnapshot) -> DescribeChangeset {
        let prev = flatten_for_diff(prev);
        let next = flatten_for_diff(next);
        let mut events = Vec::new();

        for path in next.subgraphs.difference(&prev.subgraphs) {
            events.push(DescribeEvent::SubgraphMounted { path: path.clone() });
        }
        for (id, node) in next
            .nodes
            .iter()
            .filter(|(id, _)| !prev.nodes.contains_key(*id))
        {
            events.push(DescribeEvent::NodeAdded {
                id: id.clone(),
                node: node.clone(),
            });
        }
        for (id, node) in next
            .nodes
            .iter()
            .filter(|(id, _)| prev.nodes.contains_key(*id))
        {
            let prev_meta = meta_or_empty(
                prev.nodes
                    .get(id)
                    .expect("filtered to nodes present in the previous snapshot"),
            );
            let next_meta = meta_or_empty(node);
            if prev_meta != next_meta {
                events.push(DescribeEvent::NodeMetaChanged {
                    id: id.clone(),
                    prev_meta,
                    next_meta,
                });
            }
        }
        for ((from, to), _) in next
            .edges
            .iter()
            .filter(|(key, _)| !prev.edges.contains_key(*key))
        {
            events.push(DescribeEvent::EdgeAdded {
                from: from.clone(),
                to: to.clone(),
            });
        }
        for ((from, to), _) in prev
            .edges
            .iter()
            .filter(|(key, _)| !next.edges.contains_key(*key))
        {
            events.push(DescribeEvent::EdgeRemoved {
                from: from.clone(),
                to: to.clone(),
            });
        }
        for id in prev.nodes.keys().filter(|id| !next.nodes.contains_key(*id)) {
            events.push(DescribeEvent::NodeRemoved { id: id.clone() });
        }
        for path in prev.subgraphs.difference(&next.subgraphs) {
            events.push(DescribeEvent::SubgraphUnmounted { path: path.clone() });
        }

        DescribeChangeset { events }
    }

    pub fn name(graph: &Graph) -> Option<&str> {
        graph.inner.name.as_deref()
    }

    /// D152 graph-owned topology/release group. Members are ordinary registered
    /// graph nodes and release is quiescent-only; no protocol messages are synthesized.
    pub fn group(graph: &Graph) -> TopologyGroup {
        crate::topology::group_opts(graph, TopologyGroupOptions::default())
    }

    pub fn group_opts(graph: &Graph, opts: TopologyGroupOptions) -> TopologyGroup {
        TopologyGroup::new(graph.clone(), opts)
    }

    /// Mount a child graph under a stable `::` path prefix.
    pub fn mount(graph: &Graph, child: Graph, at: impl Into<String>) {
        let at = at.into();
        assert_local_name(&at);
        assert!(!at.is_empty(), "mount path must not be empty");
        assert!(
            !child.contains_graph(graph),
            "mount would create a graph cycle"
        );
        assert!(
            !graph.inner.mounts.borrow().iter().any(|m| m.at == at),
            "duplicate mount path '{at}'"
        );
        if graph.inner.profile_enabled.get() {
            child.enable_profile_recorder_recursive();
        }
        graph.inner.mounts.borrow_mut().push(Mount {
            at: at.clone(),
            graph: child,
            topology_observer: RefCell::new(None),
        });
        if graph.has_topology_observers() {
            graph.ensure_mounted_topology_forwarders();
        }
        graph.emit_topology_mount_changed(at);
    }

    /// This package's own topology view for rendering and diagnostics: describe's
    /// nodes with their factory, name and annotations, the edges and the mounted
    /// graphs (D39). Not part of R-graph-surface; values and status are read from the
    /// node.
    pub fn snapshot(graph: &Graph) -> TopologySnapshot {
        crate::topology::snapshot_opts(graph, TopologyOpts::default())
    }

    pub fn snapshot_opts(graph: &Graph, opts: TopologyOpts) -> TopologySnapshot {
        let snap = graph.topology_with_prefix("");
        if let Some(explain) = opts.explain {
            explain_subset(snap, &explain)
        } else {
            snap
        }
    }

    /// D145 read-only topology lifecycle egress over the existing graph registry.
    ///
    /// This is not a graph node, does not subscribe to nodes, and does not publish DATA.
    pub fn observe(graph: &Graph) -> TopologyStream {
        TopologyStream {
            graph: graph.clone(),
            path: None,
        }
    }

    /// Read-only topology lifecycle egress for one registered id or `::` subtree prefix.
    pub fn observe_at(graph: &Graph, path: &str) -> TopologyStream {
        TopologyStream {
            graph: graph.clone(),
            path: Some(path.to_owned()),
        }
    }

    /// Opt-in accumulated-counter snapshot (D39/R-profile).
    pub fn profile(graph: &Graph) -> Profile {
        let mut total_invokes = 0;
        let mut nodes = BTreeMap::new();
        graph.collect_profile("", &mut nodes, &mut total_invokes);
        Profile {
            total_invokes,
            nodes,
        }
    }
}
