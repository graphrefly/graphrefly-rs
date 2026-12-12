//! The kernel: a port of the root reference kernel (graphrefly:D817,
//! `reference/kernel/kernel.mjs` at the root commit pinned by
//! graphrefly-rs:CURRENT-RULES-OPERATORS-RS), in the shapes graphrefly-rs:D15 gives it.
//!
//! One [`Kernel`] is one graph's node table and request queue. Nodes are kept in
//! creation order and never deleted; a node's index is its place in creation order
//! (R-request-order). Every function below follows the reference function of the same
//! name; comments cite the rule a step implements.
//!
//! Borrows of a node's record are short: none is held while a node function, a setup,
//! a cleanup, a sink or a topology hook runs, so each of them may read any node.
//! Everything else they ask for is a request (K8).

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::rc::{Rc, Weak};

use crate::ctx::{Ctx, DepRecord, DepTerminal};
use crate::environment::EnvironmentDrivers;
use crate::lifetime::{AbortSignal, Cleanup, CleanupCtx, Setup};
use crate::node::{Core, Policy};
use crate::protocol::{AnyValue, ErrorPayload, Message};
use crate::report::HostReporter;

pub(crate) type Msg = Message<AnyValue>;
/// One array of messages.
pub(crate) type Frame = Vec<Msg>;
/// A node function (R-invocation): it reads its input and sends through its ctx.
pub type NodeFn = Rc<dyn Fn(&Ctx)>;
pub(crate) type Sink = Rc<dyn Fn(&[Msg])>;
/// Called with a node's old and new current dependencies when they change.
pub(crate) type TopologyHook = Rc<dyn Fn(&[Core], &[Core])>;
/// A staged write function: the state's value as the write takes its place, to the
/// value to write; `None` writes nothing (graphrefly-rs:D3 (4)).
pub(crate) type WriteFn = Box<dyn FnOnce(Option<&AnyValue>) -> Option<AnyValue>>;
/// Gives a rewire's new dependency list from the list current when it runs.
pub(crate) type RewireFn = Box<dyn FnOnce(&[usize]) -> Vec<usize>>;
/// Per dependency, the inputs and connections a node holds to it, in order.
type Held = Vec<(usize, VecDeque<(Input, Option<Rc<Sub>>)>)>;

/// A state node or a computed node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    State,
    Node,
}

/// One lifetime of a computed node (K7). Everything a function gets through its ctx
/// belongs to the lifetime of the invocation that received it.
pub(crate) struct Lifetime {
    pub(crate) open: Cell<bool>,
    pub(crate) signal: AbortSignal,
    setup_done: Cell<bool>,
    cleanup: RefCell<Option<Cleanup>>,
}

/// What a node holds of one dependency: its latest value and terminal, and this wave's
/// arrays.
#[derive(Clone, Default)]
struct Input {
    value: Option<AnyValue>,
    /// The value before this wave's arrays, for the derived sugar's `prev`.
    prev: Option<AnyValue>,
    ended: Option<Msg>,
    /// The values of the last array with values it received, for a checkpoint's
    /// `received` (a kernel extra the reference reads from the dependency instead).
    last_values: Vec<AnyValue>,
    frames: Vec<Frame>,
    invalidated: bool,
    /// The dependency got a new instance while this node stayed active, and the
    /// function has not run since (R-invocation@4).
    replaced: bool,
}

fn fresh_inputs(n: usize) -> Vec<Input> {
    (0..n).map(|_| Input::default()).collect()
}

/// One subscription: a sink, or a dependent node's input `dep`.
pub(crate) struct Sub {
    serial: u64,
    target: SubTarget,
}

enum SubTarget {
    Sink { cb: Sink },
    Node { idx: usize, dep: Cell<usize> },
}

/// What a restore gives a computed node (H4): its last array's values, terminal and
/// private state, the dependencies its first lifetime starts on (by id, possibly of
/// nodes made later, R-request-order@7), and a note for its first run.
#[derive(Default)]
pub(crate) struct Seed {
    pub(crate) values: Vec<AnyValue>,
    pub(crate) ended: Option<Msg>,
    pub(crate) state: Option<AnyValue>,
    pub(crate) deps: Option<Vec<String>>,
    pub(crate) note: Option<AnyValue>,
}

/// What makes a node, besides its id, kind and dependencies.
#[derive(Default)]
pub(crate) struct Make {
    pub(crate) fn_: Option<NodeFn>,
    pub(crate) setup: Option<Setup>,
    pub(crate) recipe: Option<serde_json::Value>,
    pub(crate) factory: Option<String>,
    pub(crate) complete: Policy,
    pub(crate) error: Policy,
    pub(crate) invalidate: Policy,
    pub(crate) quiet: bool,
    pub(crate) initial: Option<AnyValue>,
    pub(crate) seed: Option<Seed>,
}

/// A computed node's function: as its definition was given it (the reference's `realFn`),
/// and as it runs, which a restore or a profile wraps round it.
#[derive(Clone)]
pub(crate) struct NodeBody {
    pub(crate) given: NodeFn,
    pub(crate) run: NodeFn,
}

impl NodeBody {
    pub(crate) fn new(f: NodeFn) -> Self {
        Self {
            given: f.clone(),
            run: f,
        }
    }
}

pub(crate) struct NodeData {
    pub(crate) deps: Vec<usize>,
    /// The definition's dependencies (F7); `deps` is the current lifetime's.
    pub(crate) declared: Vec<usize>,
    /// The first lifetime's, from a restore, by id.
    seed_deps: Option<Vec<String>>,
    pub(crate) fn_: Option<NodeBody>,
    pub(crate) setup: Option<Setup>,
    pub(crate) recipe: Option<serde_json::Value>,
    pub(crate) factory: Option<String>,
    pub(crate) complete: Policy,
    pub(crate) error: Policy,
    pub(crate) invalidate: Policy,
    pub(crate) quiet: bool,
    pub(crate) seed_note: Option<AnyValue>,
    subs: Vec<Rc<Sub>>,
    pub(crate) active: bool,
    pub(crate) lifetime: Option<Rc<Lifetime>>,
    /// K3: the DATA values of the last array that had any.
    pub(crate) values: Vec<AnyValue>,
    pub(crate) cache: Option<AnyValue>,
    pub(crate) ended: Option<Msg>,
    pub(crate) private_state: Option<AnyValue>,
    pending: bool,
    pending_deps: Vec<usize>,
    inputs: Vec<Input>,
    hook: Option<TopologyHook>,
    /// Why a checkpoint does not carry this instance (a live connection, state held
    /// outside the graph): not a recipe, so a graph that requires one refuses the
    /// node when it is built (graphrefly-rs:D25 (4), D27). The kernel never reads it.
    pub(crate) not_restorable: Option<&'static str>,
}

pub(crate) struct KNode {
    pub(crate) id: String,
    pub(crate) kind: Kind,
    pub(crate) d: RefCell<NodeData>,
}

struct Queued {
    op: Box<dyn FnOnce()>,
    asked_in: u64,
    by: Option<usize>,
}

enum Staged {
    Msg(Msg),
    Fn(WriteFn),
}

struct StageEntry {
    idx: usize,
    msgs: Vec<Staged>,
    lifetime: Option<Rc<Lifetime>>,
}

/// One step of the kernel's work. The reference kernel recurses along the graph when
/// it activates, delivers and closes; this kernel keeps the same order with an explicit
/// stack of steps, so a long chain runs with a constant stack depth (graphrefly-rs:D15
/// (7), a kernel extra). A step that the reference runs after a recursive call is
/// pushed below the steps of that call.
enum Work {
    Activate(usize),
    Acquire {
        n: usize,
        k: usize,
    },
    AcquireRest {
        n: usize,
        k: usize,
    },
    FirstRunDown(usize),
    Deliver {
        n: usize,
        out: Vec<Frame>,
    },
    DeliverSubs {
        n: usize,
        out: Rc<Vec<Frame>>,
        subs: Rc<Vec<Rc<Sub>>>,
        i: usize,
    },
    CloseIfEnded(usize),
    Receive {
        m: usize,
        k: usize,
        frames: Rc<Vec<Frame>>,
    },
    ReleaseDep {
        n: usize,
        k: usize,
    },
    Release {
        dep: usize,
        sub: Rc<Sub>,
    },
    Deactivate(usize),
    DeactivateRest(usize),
    CloseRest {
        n: usize,
        lifetime: Rc<Lifetime>,
    },
    Then(Box<dyn FnOnce(&Kernel)>),
}

/// One graph's kernel.
pub(crate) struct Kernel {
    me: Weak<Kernel>,
    nodes: RefCell<Vec<Rc<KNode>>>,
    ids: RefCell<HashMap<String, usize>>,
    busy: Cell<bool>,
    queue: RefCell<VecDeque<Queued>>,
    serial: Cell<u64>,
    running: Cell<Option<usize>>,
    staging: RefCell<Option<Vec<StageEntry>>>,
    batch_requests: RefCell<Option<Vec<Queued>>>,
    reporter: Option<HostReporter>,
    require_recipe: Cell<bool>,
    environment: RefCell<EnvironmentDrivers>,
    next_sub: Cell<u64>,
    work: RefCell<Vec<Work>>,
    /// Every id a seed has named. Before a node exists, only a seed can make another
    /// node depend on it, so creation walks upstream only for these ids: the same
    /// answer as the reference's walk, without its cost on a long chain (measured:
    /// 315 s for the 20,000-node chain test without it).
    seed_named: RefCell<HashSet<String>>,
}

fn is_value(m: &Msg) -> bool {
    matches!(m, Message::Data(_) | Message::Resolved)
}

fn is_terminal(m: &Msg) -> bool {
    matches!(m, Message::Complete | Message::Error(_))
}

/// K2/K6: each of these releases a connection's pending membership.
fn settles(m: &Msg) -> bool {
    is_value(m) || is_terminal(m) || matches!(m, Message::Invalidate)
}

/// K2: an array carrying one of these marks the sender's cone pending.
fn marks(m: &Msg) -> bool {
    settles(m)
}

fn has_mark(frames: &[Frame]) -> bool {
    frames.iter().any(|f| f.iter().any(marks))
}

fn starts_with_invalidate(f: &Frame) -> bool {
    matches!(f.first(), Some(Message::Invalidate))
}

fn terminal_of(m: &Msg) -> DepTerminal {
    match m {
        Message::Error(payload) => DepTerminal::Error(payload.clone()),
        _ => DepTerminal::Complete,
    }
}

/// What a panic gives as its ERROR payload: its message when it is text, and the
/// empty string otherwise (R-failure@5, graphrefly:D814 (3), graphrefly-rs:D23).
pub(crate) fn error_payload(payload: &(dyn std::any::Any + Send)) -> ErrorPayload {
    payload
        .downcast_ref::<&str>()
        .map(|s| ErrorPayload::from(*s))
        .or_else(|| {
            payload
                .downcast_ref::<String>()
                .map(|s| ErrorPayload::from(s.as_str()))
        })
        .unwrap_or_else(|| ErrorPayload::from(""))
}

/// Checks the order of one submitted array (R-wave): START, PENDING and RESOLVED are
/// the kernel's, and a terminal must come last. An ERROR whose payload is a boolean is
/// an invalid array too (graphrefly:D814 (2), graphrefly-rs:D23). Panics before
/// anything is accepted.
pub(crate) fn check_shape(msgs: &[Msg]) {
    if let Some(m) = msgs.iter().find(|m| m.is_kernel_only()) {
        panic!(
            "node output may not contain {m:?}: START, PENDING and RESOLVED are sent only by the kernel (R-subscription, R-wave)"
        );
    }
    if let Some(end) = msgs.iter().position(is_terminal) {
        assert!(
            end + 1 == msgs.len(),
            "a terminal must be the last message of its array (R-wave)"
        );
        if let Message::Error(payload) = &msgs[end] {
            assert!(
                !payload.is_boolean(),
                "an ERROR payload may not be a boolean (graphrefly:D814 (2))"
            );
        }
    }
}

/// One submitted array, checked and split into the arrays that are published: an
/// INVALIDATE removes everything before it and goes out as an array of its own.
pub(crate) fn prepare(msgs: Frame) -> Vec<Frame> {
    check_shape(&msgs);
    let cut = msgs.iter().rposition(|m| matches!(m, Message::Invalidate));
    let mut frames = Vec::with_capacity(2);
    let rest: Frame = match cut {
        Some(at) => {
            frames.push(vec![Message::Invalidate]);
            msgs.into_iter().skip(at + 1).collect()
        }
        None => msgs,
    };
    if !rest.is_empty() {
        frames.push(rest);
    }
    frames
}

/// Runs `f`, giving back its panic instead of unwinding.
fn guarded<R>(f: impl FnOnce() -> R) -> Result<R, Box<dyn std::any::Any + Send>> {
    catch_unwind(AssertUnwindSafe(f))
}

impl Kernel {
    pub(crate) fn new(
        reporter: Option<HostReporter>,
        environment: EnvironmentDrivers,
    ) -> Rc<Kernel> {
        Rc::new_cyclic(|me| Kernel {
            me: me.clone(),
            nodes: RefCell::new(Vec::new()),
            ids: RefCell::new(HashMap::new()),
            busy: Cell::new(false),
            queue: RefCell::new(VecDeque::new()),
            serial: Cell::new(0),
            running: Cell::new(None),
            staging: RefCell::new(None),
            batch_requests: RefCell::new(None),
            reporter,
            require_recipe: Cell::new(false),
            environment: RefCell::new(environment),
            next_sub: Cell::new(1),
            work: RefCell::new(Vec::new()),
            seed_named: RefCell::new(HashSet::new()),
        })
    }

    fn rc(&self) -> Rc<Kernel> {
        self.me.upgrade().expect("a kernel in use is alive")
    }

    pub(crate) fn core(&self, idx: usize) -> Core {
        Core::from_parts(self.me.clone(), idx)
    }

    pub(crate) fn node(&self, idx: usize) -> Rc<KNode> {
        self.nodes.borrow()[idx].clone()
    }

    pub(crate) fn len(&self) -> usize {
        self.nodes.borrow().len()
    }

    pub(crate) fn index_of(&self, id: &str) -> Option<usize> {
        self.ids.borrow().get(id).copied()
    }

    pub(crate) fn environment(&self) -> EnvironmentDrivers {
        self.environment.borrow().clone()
    }

    pub(crate) fn set_require_recipe(&self, on: bool) {
        self.require_recipe.set(on);
    }

    /// P10: a failure with no caller to return to goes to the host reporter.
    pub(crate) fn report(&self, source: &str, payload: &(dyn std::any::Any + Send)) {
        crate::report::report(self.reporter.as_ref(), source, payload);
    }

    /// True while a request runs: the kernel is in a wave, activation or release.
    pub(crate) fn busy(&self) -> bool {
        self.busy.get()
    }

    /// True while a batch body runs.
    pub(crate) fn collecting(&self) -> bool {
        self.staging.borrow().is_some()
    }

    fn id_of(&self, idx: usize) -> String {
        self.node(idx).id.clone()
    }

    fn assert_recipe(&self, where_: &str, recipe: Option<&serde_json::Value>) {
        assert!(
            !self.require_recipe.get() || recipe.is_some(),
            "{where_}: this graph requires a recipe on every computed node"
        );
    }

    // ---- Structure ---------------------------------------------------------

    /// The names of the nodes `n` reaches in one step: current, declared and seed
    /// dependencies.
    fn edges_of(&self, idx: usize) -> Vec<String> {
        let node = self.node(idx);
        let d = node.d.borrow();
        let mut out: Vec<String> = Vec::new();
        for &i in d.deps.iter().chain(&d.declared) {
            let id = self.nodes.borrow()[i].id.clone();
            if !out.contains(&id) {
                out.push(id);
            }
        }
        for id in d.seed_deps.iter().flatten() {
            if !out.contains(id) {
                out.push(id.clone());
            }
        }
        out
    }

    /// True when node `idx` depends, directly or transitively, on the node named
    /// `target`, through current, declared or seed dependencies.
    fn depends_on(&self, idx: usize, target: &str) -> bool {
        let mut seen = HashSet::new();
        let mut stack = vec![idx];
        while let Some(i) = stack.pop() {
            if !seen.insert(i) {
                continue;
            }
            for e in self.edges_of(i) {
                if e == target {
                    return true;
                }
                if let Some(j) = self.index_of(&e) {
                    stack.push(j);
                }
            }
        }
        false
    }

    pub(crate) fn make_node(&self, id: String, kind: Kind, deps: Vec<usize>, make: Make) -> usize {
        crate::graph::assert_local_name(&id);
        assert!(self.index_of(&id).is_none(), "duplicate node {id}");
        if kind == Kind::Node {
            self.assert_recipe(&id, make.recipe.as_ref());
        }
        let len = self.len();
        for &d in &deps {
            assert!(d < len, "unknown node {d}");
        }
        // R-request-order@7: nothing depends on a node that does not exist yet, except
        // through a seed that named it.
        let seed_dep_ids = make.seed.as_ref().and_then(|s| s.deps.clone());
        let named: Vec<String> = deps
            .iter()
            .map(|&d| self.id_of(d))
            .chain(seed_dep_ids.iter().flatten().cloned())
            .collect();
        let reachable = self.seed_named.borrow().contains(&id);
        for d in &named {
            let cyclic = *d == id
                || (reachable && self.index_of(d).is_some_and(|j| self.depends_on(j, &id)));
            assert!(!cyclic, "node: {id} would depend on itself through {d}");
        }
        let seed_dep_ids_for_record = seed_dep_ids.clone();
        let mut seed = make.seed;
        if let Some(Some(ended)) = seed.as_ref().map(|s| &s.ended) {
            assert!(is_terminal(ended), "a seed's terminal is COMPLETE or ERROR");
        }
        let values = match &mut seed {
            Some(s) => std::mem::take(&mut s.values),
            None => make.initial.into_iter().collect(),
        };
        let idx = len;
        let n = KNode {
            id: id.clone(),
            kind,
            d: RefCell::new(NodeData {
                inputs: fresh_inputs(deps.len()),
                declared: deps.clone(),
                deps,
                seed_deps: seed_dep_ids,
                fn_: make.fn_.map(NodeBody::new),
                setup: make.setup,
                recipe: make.recipe,
                factory: make.factory,
                complete: make.complete,
                error: make.error,
                invalidate: make.invalidate,
                quiet: make.quiet,
                seed_note: seed.as_mut().and_then(|s| s.note.take()),
                subs: Vec::new(),
                active: false,
                lifetime: None,
                cache: values.last().cloned(),
                values,
                ended: seed.as_mut().and_then(|s| s.ended.take()),
                private_state: seed.as_mut().and_then(|s| s.state.take()),
                pending: false,
                pending_deps: Vec::new(),
                hook: None,
                not_restorable: None,
            }),
        };
        if let Some(ids) = &seed_dep_ids_for_record {
            self.seed_named.borrow_mut().extend(ids.iter().cloned());
        }
        self.nodes.borrow_mut().push(Rc::new(n));
        self.ids.borrow_mut().insert(id, idx);
        idx
    }

    pub(crate) fn set_hook(&self, idx: usize, hook: TopologyHook) {
        self.node(idx).d.borrow_mut().hook = Some(hook);
    }

    /// Tells a node's topology hook that its current dependencies changed.
    fn deps_changed(&self, idx: usize, old: &[usize]) {
        let node = self.node(idx);
        let (hook, new) = {
            let d = node.d.borrow();
            if d.deps == old {
                return;
            }
            (d.hook.clone(), d.deps.clone())
        };
        if let Some(hook) = hook {
            let old: Vec<Core> = old.iter().map(|&i| self.core(i)).collect();
            let new: Vec<Core> = new.iter().map(|&i| self.core(i)).collect();
            if let Err(p) = guarded(|| hook(&old, &new)) {
                self.report("topology hook", p.as_ref());
            }
        }
    }

    // ---- Staging (D808) ------------------------------------------------------

    fn stage(&self, idx: usize, lifetime: Option<Rc<Lifetime>>, msgs: Vec<Staged>) {
        let mut staging = self.staging.borrow_mut();
        let staging = staging.as_mut().expect("staging is open");
        let pos = match staging.iter().position(|e| e.idx == idx) {
            Some(p) => p,
            None => {
                staging.push(StageEntry {
                    idx,
                    msgs: Vec::new(),
                    lifetime,
                });
                staging.len() - 1
            }
        };
        let entry = &mut staging[pos];
        // The accumulated array must stay valid: a terminal is last (R-wave).
        let ended_at = entry
            .msgs
            .iter()
            .chain(msgs.iter())
            .position(|m| matches!(m, Staged::Msg(m) if is_terminal(m)));
        let total = entry.msgs.len() + msgs.len();
        if let Some(at) = ended_at {
            if at + 1 != total {
                let id = self.nodes.borrow()[idx].id.clone();
                panic!("{id}: a terminal must be the last message of its array (R-wave) (batch)");
            }
        }
        entry.msgs.extend(msgs);
    }

    // ---- Requests (P7, K8) -----------------------------------------------------

    /// Runs `op` now, or after the current request when the kernel is busy, or after
    /// the commit when a batch body is open. A request's work is done before the next
    /// one starts.
    pub(crate) fn request(&self, op: Box<dyn FnOnce()>) {
        {
            let mut br = self.batch_requests.borrow_mut();
            if let Some(reqs) = br.as_mut() {
                reqs.push(Queued {
                    op,
                    asked_in: 0,
                    by: None,
                });
                return;
            }
        }
        if self.busy.get() {
            self.queue.borrow_mut().push_back(Queued {
                op,
                asked_in: self.serial.get(),
                by: self.running.get(),
            });
            return;
        }
        let first = self.run_request(op);
        loop {
            self.functions_in_creation_order();
            let Some(next) = self.queue.borrow_mut().pop_front() else {
                break;
            };
            if let Err(p) = self.run_request(next.op) {
                // Its caller has returned. The reporter runs while the kernel is busy,
                // as in the reference, so what it asks for is queued.
                self.busy.set(true);
                self.report("queued request", p.as_ref());
                self.busy.set(false);
            }
        }
        if let Err(p) = first {
            resume_unwind(p);
        }
    }

    /// Runs one request and the work it leaves; a panic drops that work.
    fn run_request(&self, op: Box<dyn FnOnce()>) -> Result<(), Box<dyn std::any::Any + Send>> {
        self.busy.set(true);
        self.serial.set(self.serial.get() + 1);
        let result = guarded(|| {
            op();
            self.drive();
        });
        if result.is_err() {
            self.work.borrow_mut().clear();
        }
        self.busy.set(false);
        result
    }

    fn push(&self, w: Work) {
        self.work.borrow_mut().push(w);
    }

    /// Pushes `items` so that the first of them runs first.
    fn push_in_order(&self, items: Vec<Work>) {
        self.work.borrow_mut().extend(items.into_iter().rev());
    }

    /// Runs the work stack until it is empty.
    fn drive(&self) {
        loop {
            let Some(w) = self.work.borrow_mut().pop() else {
                return;
            };
            self.step(w);
        }
    }

    fn step(&self, w: Work) {
        match w {
            Work::Activate(n) => self.activate(n),
            Work::Acquire { n, k } => {
                let dep = self.node(n).d.borrow().deps[k];
                if self.node(dep).d.borrow().active {
                    self.acquire_rest(n, k);
                } else {
                    self.push(Work::AcquireRest { n, k });
                    self.push(Work::Activate(dep));
                }
            }
            Work::AcquireRest { n, k } => self.acquire_rest(n, k),
            Work::FirstRunDown(n) => {
                let out = self.first_run(n);
                self.down(n, out);
            }
            Work::Deliver { n, out } => self.deliver(n, out),
            Work::DeliverSubs { n, out, subs, i } => {
                let sub = subs[i].clone();
                if i + 1 < subs.len() {
                    self.push(Work::DeliverSubs {
                        n,
                        out: out.clone(),
                        subs,
                        i: i + 1,
                    });
                } else {
                    self.push(Work::CloseIfEnded(n));
                }
                match &sub.target {
                    SubTarget::Sink { cb } => {
                        for f in out.iter() {
                            self.deliver_to_sink(cb, f);
                        }
                    }
                    SubTarget::Node { idx: m, dep } => self.receive(*m, dep.get(), &out),
                }
            }
            Work::CloseIfEnded(n) => {
                if self.node(n).d.borrow().ended.is_some() {
                    self.close_lifetime(n); // K5/K7: an ended node closes its lifetime
                }
            }
            Work::Receive { m, k, frames } => self.receive(m, k, &frames),
            Work::ReleaseDep { n, k } => {
                let dep = self.node(n).d.borrow().deps.get(k).copied();
                if let Some(dep) = dep {
                    if let Some(sub) = self.sub_of(dep, n, k) {
                        self.release(dep, &sub);
                    }
                }
            }
            Work::Release { dep, sub } => self.release(dep, &sub),
            Work::Deactivate(n) => self.deactivate(n),
            Work::DeactivateRest(n) => {
                let node = self.node(n);
                let mut d = node.d.borrow_mut();
                let state = d.private_state.take();
                let n_deps = d.deps.len();
                let inputs = std::mem::replace(&mut d.inputs, fresh_inputs(n_deps));
                let output = if d.ended.is_none() {
                    // K7: a computed node clears its output for a fresh activation.
                    Some((d.cache.take(), std::mem::take(&mut d.values)))
                } else {
                    None
                };
                drop(d);
                drop((state, inputs, output)); // dropped with no borrow held
            }
            Work::CloseRest { n, lifetime } => self.close_rest(n, &lifetime),
            Work::Then(f) => f(self),
        }
    }

    /// R-request-order: the requests node functions made during the request that just
    /// ended run in the order their nodes were created, each node's own in the order
    /// it made them, at the places in the queue such requests were made at.
    fn functions_in_creation_order(&self) {
        let serial = self.serial.get();
        let mut q = self.queue.borrow_mut();
        let slots: Vec<usize> = q
            .iter()
            .enumerate()
            .filter(|(_, op)| op.by.is_some() && op.asked_in == serial)
            .map(|(i, _)| i)
            .collect();
        if slots.len() < 2 {
            return;
        }
        let mut taken: Vec<Queued> = slots
            .iter()
            .map(|&i| {
                std::mem::replace(
                    &mut q[i],
                    Queued {
                        op: Box::new(|| {}),
                        asked_in: 0,
                        by: None,
                    },
                )
            })
            .collect();
        // A stable sort keeps each node's own requests in the order it made them.
        taken.sort_by_key(|op| op.by);
        for (i, op) in slots.into_iter().zip(taken) {
            q[i] = op;
        }
    }

    // ---- Lifetimes (P6, K7) ----------------------------------------------------

    fn open_lifetime(&self, idx: usize) {
        self.node(idx).d.borrow_mut().lifetime = Some(Rc::new(Lifetime {
            open: Cell::new(true),
            signal: AbortSignal::new(),
            setup_done: Cell::new(false),
            cleanup: RefCell::new(None),
        }));
    }

    fn run_cleanup(&self, f: Cleanup, state: Option<AnyValue>) {
        let cctx = CleanupCtx { state };
        if let Err(p) = guarded(move || f(&cctx)) {
            self.report("cleanup", p.as_ref()); // P10: not the node's ERROR
        }
    }

    /// Closing a lifetime (last release or terminal) aborts its signal, releases the
    /// dependencies in declaration order, then runs the cleanup its setup returned.
    fn close_lifetime(&self, idx: usize) {
        let node = self.node(idx);
        let lifetime = match node.d.borrow().lifetime.clone() {
            Some(l) if l.open.get() => l,
            _ => return,
        };
        lifetime.open.set(false);
        lifetime.signal.abort();
        let len = node.d.borrow().deps.len();
        self.push(Work::CloseRest { n: idx, lifetime });
        self.push_in_order((0..len).map(|k| Work::ReleaseDep { n: idx, k }).collect());
    }

    fn close_rest(&self, idx: usize, lifetime: &Rc<Lifetime>) {
        let node = self.node(idx);
        // F7: the next lifetime starts from the declared dependencies.
        let old = {
            let mut d = node.d.borrow_mut();
            let declared = d.declared.clone();
            let old = std::mem::replace(&mut d.deps, declared);
            d.inputs = fresh_inputs(d.deps.len());
            old
        };
        self.deps_changed(idx, &old);
        let cleanup = lifetime.cleanup.borrow_mut().take();
        if let Some(cleanup) = cleanup {
            // It may still read the retiring private state.
            let state = node.d.borrow().private_state.clone();
            self.run_cleanup(cleanup, state);
        }
        let mut d = node.d.borrow_mut();
        let state = d.private_state.take();
        d.lifetime = None;
        drop(d);
        drop(state); // dropped with no borrow held
    }

    /// R-subscription@5: what a request would activate must be able to start.
    fn assert_startable(&self, idx: usize, seen: &mut HashSet<usize>) {
        enum Item {
            Node(usize),
            Name(String, String),
        }
        let mut stack = vec![Item::Node(idx)];
        while let Some(item) = stack.pop() {
            let i = match item {
                Item::Node(i) => i,
                Item::Name(owner, dep) => match self.index_of(&dep) {
                    Some(j) => j,
                    None => {
                        panic!("{owner} cannot start: its seed names {dep}, which does not exist")
                    }
                },
            };
            let node = self.node(i);
            let d = node.d.borrow();
            if d.active || node.kind == Kind::State || d.ended.is_some() || !seen.insert(i) {
                continue;
            }
            let deps: Vec<String> = match &d.seed_deps {
                Some(ids) => ids.clone(),
                None => d.deps.iter().map(|&j| self.id_of(j)).collect(),
            };
            for dep in deps.into_iter().rev() {
                stack.push(Item::Name(node.id.clone(), dep));
            }
        }
    }

    fn activate(&self, idx: usize) {
        let node = self.node(idx);
        {
            let mut d = node.d.borrow_mut();
            d.active = true;
            // P5: an ended node is connected and gives its snapshot, but never runs again.
            if node.kind == Kind::State || d.ended.is_some() {
                return;
            }
        }
        self.open_lifetime(idx);
        let seeded = node.d.borrow_mut().seed_deps.take();
        if let Some(ids) = seeded {
            let deps: Vec<usize> = ids
                .iter()
                .map(|id| self.index_of(id).expect("checked by assert_startable"))
                .collect();
            let old = {
                let mut d = node.d.borrow_mut();
                d.inputs = fresh_inputs(deps.len());
                std::mem::replace(&mut d.deps, deps)
            };
            self.deps_changed(idx, &old);
        }
        // Then the first run: nothing subscribes yet, so its output only sets what the
        // START snapshot carries.
        let len = node.d.borrow().deps.len();
        self.push(Work::FirstRunDown(idx));
        self.push_in_order((0..len).map(|k| Work::Acquire { n: idx, k }).collect());
    }

    /// The first invocation of a lifetime sees each dependency's snapshot as its input.
    fn first_run(&self, idx: usize) -> Vec<Frame> {
        let node = self.node(idx);
        let dep_error = {
            let d = node.d.borrow();
            let e = d
                .inputs
                .iter()
                .find_map(|i| i.ended.clone().filter(|t| matches!(t, Message::Error(_))));
            e.filter(|_| d.error == Policy::Auto)
        };
        let mut out = match dep_error {
            Some(e) => vec![vec![e]],
            None => self.invoke(idx),
        };
        let mut d = node.d.borrow_mut();
        for input in &mut d.inputs {
            input.frames.clear();
            input.prev = input.value.clone();
        }
        let all_ended = !d.deps.is_empty() && d.inputs.iter().all(|i| i.ended.is_some());
        if d.complete == Policy::Auto && all_ended {
            out.push(vec![Message::Complete]);
        }
        out
    }

    /// Connects input `k` of `idx` to its dependency, which is active.
    fn acquire_rest(&self, idx: usize, k: usize) {
        let dep = self.node(idx).d.borrow().deps[k];
        let serial = self.next_sub.get();
        self.next_sub.set(serial + 1);
        self.node(dep).d.borrow_mut().subs.push(Rc::new(Sub {
            serial,
            target: SubTarget::Node {
                idx,
                dep: Cell::new(k),
            },
        }));
        let input = self.snapshot_input(dep);
        self.node(idx).d.borrow_mut().inputs[k] = input;
    }

    /// K3: what a new subscriber gets after START: the retained values, then the
    /// terminal (P5).
    pub(crate) fn snapshot_of(&self, idx: usize) -> Frame {
        let node = self.node(idx);
        let d = node.d.borrow();
        let mut out: Frame = d.values.iter().cloned().map(Message::Data).collect();
        if let Some(t) = &d.ended {
            out.push(t.clone());
        }
        out
    }

    fn snapshot_input(&self, dep: usize) -> Input {
        let snapshot = self.snapshot_of(dep);
        let node = self.node(dep);
        let d = node.d.borrow();
        Input {
            value: d.cache.clone(),
            prev: None,
            ended: d.ended.clone(),
            last_values: d.values.clone(),
            frames: if snapshot.is_empty() {
                Vec::new()
            } else {
                vec![snapshot]
            },
            invalidated: false,
            replaced: false,
        }
    }

    fn release(&self, dep: usize, sub: &Rc<Sub>) {
        let node = self.node(dep);
        let deactivate = {
            let mut d = node.d.borrow_mut();
            if let Some(i) = d.subs.iter().position(|s| Rc::ptr_eq(s, sub)) {
                d.subs.remove(i);
            }
            d.subs.is_empty() && d.active
        };
        if deactivate {
            self.push(Work::Deactivate(dep));
        }
    }

    fn sub_of(&self, dep: usize, idx: usize, k: usize) -> Option<Rc<Sub>> {
        self.node(dep)
            .d
            .borrow()
            .subs
            .iter()
            .find(|s| matches!(&s.target, SubTarget::Node { idx: i, dep: j } if *i == idx && j.get() == k))
            .cloned()
    }

    fn deactivate(&self, idx: usize) {
        let node = self.node(idx);
        node.d.borrow_mut().active = false;
        if node.kind == Kind::State {
            return; // K7: plain state keeps its value across disconnect
        }
        self.push(Work::DeactivateRest(idx));
        self.close_lifetime(idx);
    }

    // ---- Invocation (K4, P4, P9, P10) -------------------------------------------

    fn invoke(&self, idx: usize) -> Vec<Frame> {
        let node = self.node(idx);
        let (lifetime, records, fn_, setup, seed) = {
            let mut d = node.d.borrow_mut();
            let lifetime = d.lifetime.clone().expect("an invoked node has a lifetime");
            let manual = d.invalidate == Policy::Manual;
            let records: Vec<DepRecord> = d
                .inputs
                .iter()
                .zip(&d.deps)
                .map(|(input, &dep)| DepRecord {
                    core: self.core(dep),
                    id: self.nodes.borrow()[dep].id.clone(),
                    wave_data: input
                        .frames
                        .iter()
                        .filter(|f| f.iter().any(is_value))
                        .map(|f| {
                            f.iter()
                                .filter_map(|m| match m {
                                    Message::Data(v) => Some(v.clone()),
                                    _ => None,
                                })
                                .collect()
                        })
                        .collect(),
                    prev_data: input.prev.clone(),
                    latest: input.value.clone(),
                    terminal: input
                        .frames
                        .iter()
                        .flatten()
                        .find(|m| is_terminal(m))
                        .map(terminal_of),
                    invalidated: manual && input.invalidated,
                    replaced: input.replaced,
                })
                .collect();
            for input in &mut d.inputs {
                input.replaced = false; // this run is told, and no later one
            }
            let setup = if lifetime.setup_done.get() {
                None
            } else {
                lifetime.setup_done.set(true);
                d.setup.clone()
            };
            (lifetime, records, d.fn_.clone(), setup, d.seed_note.take())
        };
        let ctx = Ctx::new(self.core(idx), records, lifetime.clone(), seed);
        let before = self.running.replace(Some(idx));
        let result = guarded(|| {
            // K7: the setup runs first, once per lifetime, in the same invocation.
            if let Some(setup) = setup {
                if let Some(cleanup) = (setup.0)(&ctx) {
                    *lifetime.cleanup.borrow_mut() = Some(cleanup);
                }
            }
            if let Some(NodeBody { run: f, .. }) = fn_ {
                f(&ctx);
            }
        });
        self.running.set(before);
        match result {
            // P10, R-failure@5: what it sent before the panic is dropped.
            Err(p) => vec![vec![Message::Error(error_payload(p.as_ref()))]],
            Ok(()) => ctx.take_out(),
        }
    }

    /// Output that is not part of the current wave: sent after an invocation returned
    /// (P9), or what a quiet node sends (H6). Only quiet output joins batch staging.
    pub(crate) fn later(
        &self,
        idx: usize,
        lifetime: Rc<Lifetime>,
        frames: Vec<Frame>,
        stage_with_batch: bool,
    ) {
        if frames.is_empty() {
            return;
        }
        if stage_with_batch && self.collecting() && lifetime.open.get() {
            let msgs = frames.into_iter().flatten().map(Staged::Msg).collect();
            self.stage(idx, Some(lifetime), msgs);
            return;
        }
        let k = self.rc();
        self.request(Box::new(move || {
            // R-lifetime: output through a closed lifetime is dropped.
            if !k.lifetime_is(idx, &lifetime) {
                return;
            }
            k.run_wave(vec![(idx, frames)]);
        }));
    }

    /// Whether `lifetime` is open and is node `idx`'s current one.
    pub(crate) fn lifetime_is(&self, idx: usize, lifetime: &Rc<Lifetime>) -> bool {
        lifetime.open.get()
            && self
                .node(idx)
                .d
                .borrow()
                .lifetime
                .as_ref()
                .is_some_and(|l| Rc::ptr_eq(l, lifetime))
    }

    // ---- Waves (P3, K2, K6, H6) -------------------------------------------------

    /// Marks every node reachable from `idx` pending, and records in each which inputs it
    /// waits on (P3). A quiet node records its own but does not pass the mark on (H6).
    fn mark_pending(&self, idx: usize) {
        let mut stack = vec![idx];
        while let Some(i) = stack.pop() {
            let subs = self.node(i).d.borrow().subs.clone();
            let mut next = Vec::new();
            for sub in subs {
                let SubTarget::Node { idx: m, dep } = &sub.target else {
                    continue;
                };
                let node = self.node(*m);
                let mut d = node.d.borrow_mut();
                if d.ended.is_some() {
                    continue;
                }
                if !d.pending_deps.contains(&dep.get()) {
                    d.pending_deps.push(dep.get());
                }
                if !d.pending {
                    d.pending = true;
                    if !d.quiet {
                        next.push(*m);
                    }
                }
            }
            stack.extend(next.into_iter().rev());
        }
    }

    fn deliver_to_sink(&self, cb: &Sink, msgs: &[Msg]) {
        if let Err(p) = guarded(|| cb(msgs)) {
            // P10: a sink failure has no node to end.
            self.report("sink", p.as_ref());
        }
    }

    /// A node's output for the wave is applied to what it holds, then delivered.
    fn down(&self, idx: usize, frames: Vec<Frame>) {
        let out = self.apply(idx, frames);
        self.push(Work::Deliver { n: idx, out });
    }

    /// Writes the node's own output into what it holds and returns the arrays that
    /// remain to be sent.
    fn apply(&self, idx: usize, frames: Vec<Frame>) -> Vec<Frame> {
        let node = self.node(idx);
        // Old values are dropped after the borrow ends: a value's Drop may read the node.
        let mut dropped: Vec<AnyValue> = Vec::new();
        let mut d = node.d.borrow_mut();
        let mut out = Vec::new();
        for frame in frames {
            if d.ended.is_some() {
                break; // P5: nothing after a terminal
            }
            let mut f = Vec::with_capacity(frame.len());
            let mut values = Vec::new();
            for m in frame {
                match &m {
                    Message::Data(v) => {
                        dropped.extend(d.cache.replace(v.clone()));
                        values.push(v.clone());
                    }
                    Message::Invalidate => {
                        // K6: effective only while a value is retained.
                        if d.cache.is_none() {
                            continue;
                        }
                        dropped.extend(d.cache.take());
                        dropped.append(&mut d.values);
                    }
                    m if is_terminal(m) => d.ended = Some(m.clone()),
                    _ => {}
                }
                f.push(m);
            }
            if !values.is_empty() {
                // K3: an array with values replaces the retained ones.
                dropped.extend(std::mem::replace(&mut d.values, values));
            }
            if !f.is_empty() {
                out.push(f);
            }
        }
        drop(d);
        drop(dropped);
        out
    }

    /// Sends arrays already applied to the node: all of them to one subscriber, then the
    /// next, so a dependent settles once on all of them.
    fn deliver(&self, idx: usize, mut out: Vec<Frame>) {
        let node = self.node(idx);
        let pending = node.d.borrow().pending;
        // P4: a pending node that ends up with nothing settling still settles.
        if pending && !out.iter().any(|f| f.iter().any(settles)) {
            out.push(vec![Message::Resolved]);
        }
        if out.is_empty() {
            return;
        }
        if has_mark(&out) && !pending {
            node.d.borrow_mut().pending = true;
            self.mark_pending(idx);
        }
        node.d.borrow_mut().pending = false;
        let out: Vec<Frame> = out
            .into_iter()
            .map(|f| {
                if f.iter().any(marks) {
                    let mut g = Vec::with_capacity(f.len() + 1);
                    g.push(Message::Pending);
                    g.extend(f);
                    g
                } else {
                    f
                }
            })
            .collect();
        // K3: deliver to the subscriber list as it was when publication began.
        let subs = node.d.borrow().subs.clone();
        if subs.is_empty() {
            self.push(Work::CloseIfEnded(idx));
        } else {
            self.push(Work::DeliverSubs {
                n: idx,
                out: Rc::new(out),
                subs: Rc::new(subs),
                i: 0,
            });
        }
    }

    fn receive(&self, m: usize, k: usize, frames: &[Frame]) {
        let node = self.node(m);
        let ready = {
            let mut d = node.d.borrow_mut();
            if d.ended.is_some() {
                return;
            }
            let input = &mut d.inputs[k];
            for frame in frames {
                let f: Frame = frame
                    .iter()
                    .filter(|x| !matches!(x, Message::Pending))
                    .cloned()
                    .collect();
                let mut values = Vec::new();
                for msg in &f {
                    match msg {
                        Message::Data(v) => {
                            input.value = Some(v.clone());
                            values.push(v.clone());
                        }
                        Message::Invalidate => {
                            input.value = None;
                            input.last_values.clear();
                        }
                        x if is_terminal(x) => input.ended = Some(x.clone()),
                        _ => {}
                    }
                }
                if !values.is_empty() {
                    input.last_values = values;
                }
                input.frames.push(f); // P2: every array boundary is kept
            }
            if frames.iter().any(|f| f.iter().any(settles)) {
                d.pending_deps.retain(|&x| x != k);
            }
            d.pending_deps.is_empty()
        };
        if ready {
            self.settle(m);
        }
    }

    fn clear_inputs(&self, m: usize) {
        let node = self.node(m);
        let mut d = node.d.borrow_mut();
        for input in &mut d.inputs {
            input.frames.clear();
            input.invalidated = false;
            input.prev = input.value.clone();
        }
    }

    fn settle(&self, m: usize) {
        let node = self.node(m);
        // K5, error=auto: a dependency ERROR ends this node without running its
        // function; an INVALIDATE before it in the wave takes effect first.
        let dep_error = {
            let d = node.d.borrow();
            if !d.inputs.iter().any(|i| !i.frames.is_empty()) {
                return;
            }
            let e = d
                .inputs
                .iter()
                .flat_map(|i| i.frames.iter().flatten())
                .find(|x| matches!(x, Message::Error(_)))
                .cloned();
            match e {
                Some(e) if d.error == Policy::Auto => {
                    let first = d
                        .inputs
                        .iter()
                        .any(|i| i.frames.iter().any(starts_with_invalidate));
                    Some((e, first))
                }
                _ => None,
            }
        };
        if let Some((e, invalidated_first)) = dep_error {
            self.clear_inputs(m);
            let lead = if invalidated_first {
                self.apply(m, vec![vec![Message::Invalidate]])
            } else {
                Vec::new()
            };
            self.settle_output(m, lead, vec![vec![e]]);
            return;
        }

        // K6: what came before an INVALIDATE on an input is gone.
        let (invalidated, auto_invalidate) = {
            let mut d = node.d.borrow_mut();
            let mut invalidated = false;
            for input in &mut d.inputs {
                if let Some(at) = input.frames.iter().rposition(starts_with_invalidate) {
                    input.frames.drain(..=at);
                    input.invalidated = true;
                    invalidated = true;
                }
            }
            (invalidated, d.invalidate == Policy::Auto)
        };
        let lead = if invalidated && auto_invalidate {
            self.apply(m, vec![vec![Message::Invalidate]])
        } else {
            Vec::new()
        };

        let (runs, all_ended, complete_auto) = {
            let d = node.d.borrow();
            let rest: Vec<&Msg> = d
                .inputs
                .iter()
                .flat_map(|i| i.frames.iter().flatten())
                .collect();
            let manual_terminal = rest.iter().any(|x| {
                is_terminal(x)
                    && match x {
                        Message::Complete => d.complete,
                        _ => d.error,
                    } == Policy::Manual
            });
            // K5, complete=auto: the node completes after the run that sees the last
            // terminal, so that run happens even when the terminal is its only input.
            let all_ended = d.inputs.iter().all(|i| i.ended.is_some());
            let complete_auto = d.complete == Policy::Auto;
            let last_auto_complete =
                complete_auto && all_ended && rest.iter().any(|x| is_terminal(x));
            let runs = rest.iter().any(|x| is_value(x))
                || manual_terminal
                || last_auto_complete
                || (invalidated && !auto_invalidate);
            (runs, all_ended, complete_auto)
        };
        let mut out = if runs { self.invoke(m) } else { Vec::new() };
        self.clear_inputs(m);
        // K5, complete=auto: a separate postlude once every dependency has ended.
        if complete_auto && all_ended && !out.iter().flatten().any(is_terminal) {
            out.push(vec![Message::Complete]);
        }
        self.settle_output(m, lead, out);
    }

    fn settle_output(&self, m: usize, lead: Vec<Frame>, out: Vec<Frame>) {
        let node = self.node(m);
        let (quiet, lifetime) = {
            let d = node.d.borrow();
            (d.quiet, d.lifetime.clone())
        };
        if quiet {
            // H6: a quiet node's output is a later wave; only an auto INVALIDATE goes on
            // now, after its pending mark is cleared.
            node.d.borrow_mut().pending = false;
            if let Some(lifetime) = lifetime {
                self.push(Work::Then(Box::new(move |k: &Kernel| {
                    k.later(m, lifetime, out, true);
                })));
            }
            if !lead.is_empty() {
                self.push(Work::Deliver { n: m, out: lead });
            }
            return;
        }
        // The postlude goes out in the same delivery as the run's output.
        let mut all = lead;
        all.extend(self.apply(m, out));
        self.push(Work::Deliver { n: m, out: all });
    }

    fn run_wave(&self, entries: Vec<(usize, Vec<Frame>)>) {
        // P5: input to an ended source is dropped.
        let entries: Vec<_> = entries
            .into_iter()
            .filter(|(i, _)| self.node(*i).d.borrow().ended.is_none())
            .collect();
        if entries.is_empty() {
            return;
        }
        let applied: Vec<(usize, Vec<Frame>)> = entries
            .into_iter()
            .map(|(i, frames)| (i, self.apply(i, frames)))
            .collect();
        // P3: mark every source of the wave pending before any settlement.
        for (i, out) in &applied {
            let node = self.node(*i);
            if has_mark(out) && !node.d.borrow().pending {
                node.d.borrow_mut().pending = true;
                self.mark_pending(*i);
            }
        }
        self.push_in_order(
            applied
                .into_iter()
                .map(|(n, out)| Work::Deliver { n, out })
                .collect(),
        );
    }

    // ---- Replace and rewire --------------------------------------------------------

    /// A replace or rewire must not make `idx` depend on itself.
    pub(crate) fn assert_acyclic(&self, op: &str, idx: usize, deps: &[usize]) {
        let id = self.id_of(idx);
        for &d in deps {
            let did = self.id_of(d);
            assert!(
                d != idx && !self.depends_on(d, &id),
                "{op}: {id} would depend on itself through {did}"
            );
        }
    }

    fn replace_node(
        &self,
        idx: usize,
        deps: Vec<usize>,
        fn_: NodeBody,
        setup: Option<Setup>,
        recipe: Option<serde_json::Value>,
    ) {
        let node = self.node(idx);
        let old = node.d.borrow().lifetime.clone(); // none when inactive or ended
        let before = node.d.borrow().deps.clone();
        if let Some(old) = &old {
            old.open.set(false);
            old.signal.abort();
        } else {
            node.d.borrow_mut().deps.clear(); // an ended instance has released its deps
        }
        let (_, work) = self.exchange(idx, deps.clone());
        self.push(Work::Then(Box::new(move |k: &Kernel| {
            k.replace_rest(idx, deps, fn_, setup, recipe, old, &before);
        })));
        self.push_in_order(work);
    }

    #[allow(clippy::too_many_arguments)]
    fn replace_rest(
        &self,
        idx: usize,
        deps: Vec<usize>,
        fn_: NodeBody,
        setup: Option<Setup>,
        recipe: Option<serde_json::Value>,
        old: Option<Rc<Lifetime>>,
        before: &[usize],
    ) {
        let node = self.node(idx);
        if let Some(old) = &old {
            let cleanup = old.cleanup.borrow_mut().take();
            if let Some(cleanup) = cleanup {
                let state = node.d.borrow().private_state.clone();
                self.run_cleanup(cleanup, state);
            }
        }
        let active = {
            let mut d = node.d.borrow_mut();
            // The old instance's parts are dropped with no borrow held.
            let old_parts = (
                d.fn_.replace(fn_),
                std::mem::replace(&mut d.setup, setup),
                d.seed_note.take(),
                std::mem::take(&mut d.values),
                d.cache.take(),
                d.private_state.take(),
            );
            d.recipe = recipe;
            d.not_restorable = None;
            d.declared = deps.clone();
            d.seed_deps = None;
            d.lifetime = None;
            d.ended = None;
            d.pending = false;
            d.pending_deps.clear();
            let active = d.active;
            drop(d);
            drop(old_parts);
            active
        };
        self.deps_changed(idx, before);
        if !active {
            return; // the next subscription activates the new instance
        }
        self.open_lifetime(idx);
        let inputs: Vec<Input> = deps.iter().map(|&d| self.snapshot_input(d)).collect();
        let old_inputs = std::mem::replace(&mut node.d.borrow_mut().inputs, inputs);
        drop(old_inputs);
        let out = self.first_run(idx);
        self.apply(idx, out); // the retained value only, as at a first activation

        let snap = self.snapshot_of(idx);
        let subs = node.d.borrow().subs.clone();
        let mut node_subs = Vec::new();
        for sub in &subs {
            match &sub.target {
                SubTarget::Sink { cb } => {
                    let mut msgs = Vec::with_capacity(snap.len() + 1);
                    msgs.push(Message::Start);
                    msgs.extend(snap.iter().cloned());
                    self.deliver_to_sink(cb, &msgs);
                }
                SubTarget::Node { idx: m, dep } => {
                    self.node(*m).d.borrow_mut().inputs[dep.get()] = Input {
                        replaced: true,
                        ..Input::default()
                    };
                    node_subs.push((*m, dep.get()));
                }
            }
        }
        self.push(Work::CloseIfEnded(idx));
        if !snap.is_empty() {
            let frames = Rc::new(vec![snap]);
            if has_mark(&frames) {
                node.d.borrow_mut().pending = true;
                self.mark_pending(idx);
                node.d.borrow_mut().pending = false;
            }
            self.push_in_order(
                node_subs
                    .into_iter()
                    .map(|(m, k)| Work::Receive {
                        m,
                        k,
                        frames: frames.clone(),
                    })
                    .collect(),
            );
        }
    }

    fn rewire_node(&self, idx: usize, deps: Vec<usize>) {
        let before = self.node(idx).d.borrow().deps.clone();
        let (added, work) = self.exchange(idx, deps);
        self.push(Work::Then(Box::new(move |k: &Kernel| {
            k.deps_changed(idx, &before);
            let node = k.node(idx);
            let any = added
                .iter()
                .any(|&i| !node.d.borrow().inputs[i].frames.is_empty());
            if any {
                k.settle(idx);
            }
        })));
        self.push_in_order(work);
    }

    /// Gives `idx` the dependency list `deps`; shared by replace and rewire. A
    /// dependency in both lists keeps its connection and input at its new position; one
    /// given more than once is matched in order (R-request-order@5, graphrefly:D821);
    /// added ones are acquired before removed ones are released. Returns the added
    /// positions and
    /// the work that acquires and releases.
    fn exchange(&self, idx: usize, deps: Vec<usize>) -> (Vec<usize>, Vec<Work>) {
        let node = self.node(idx);
        if !node.d.borrow().active {
            let mut d = node.d.borrow_mut();
            d.inputs = fresh_inputs(deps.len());
            d.deps = deps;
            return (Vec::new(), Vec::new());
        }
        let (old_deps, old_inputs) = {
            let d = node.d.borrow();
            (d.deps.clone(), d.inputs.clone())
        };
        let mut held: Held = Vec::new();
        for (k, (&dep, input)) in old_deps.iter().zip(old_inputs).enumerate() {
            let sub = self.sub_of(dep, idx, k);
            match held.iter_mut().find(|(d, _)| *d == dep) {
                Some((_, list)) => list.push_back((input, sub)),
                None => held.push((dep, VecDeque::from([(input, sub)]))),
            }
        }
        let mut added = Vec::new();
        let mut inputs = Vec::with_capacity(deps.len());
        for (i, &dep) in deps.iter().enumerate() {
            let kept = held
                .iter_mut()
                .find(|(d, _)| *d == dep)
                .and_then(|(_, list)| list.pop_front());
            match kept {
                Some((input, sub)) => {
                    if let Some(SubTarget::Node { dep: at, .. }) = sub.as_ref().map(|s| &s.target) {
                        at.set(i);
                    }
                    inputs.push(input);
                }
                None => {
                    added.push(i);
                    inputs.push(Input::default());
                }
            }
        }
        {
            let mut d = node.d.borrow_mut();
            d.inputs = inputs;
            d.deps = deps;
        }
        let mut work: Vec<Work> = added.iter().map(|&k| Work::Acquire { n: idx, k }).collect();
        for (dep, left) in held {
            for (_, sub) in left {
                if let Some(sub) = sub {
                    work.push(Work::Release { dep, sub });
                }
            }
        }
        (added, work)
    }

    // ---- Host input ---------------------------------------------------------------

    fn current_of(&self, idx: usize) -> Option<AnyValue> {
        self.node(idx).d.borrow().cache.clone()
    }

    fn resolve_staged(&self, idx: usize, msgs: Vec<Staged>) -> Frame {
        let mut cur = self.current_of(idx);
        let mut out = Vec::new();
        for m in msgs {
            match m {
                Staged::Msg(m) => {
                    match &m {
                        Message::Invalidate => cur = None,
                        Message::Data(v) => cur = Some(v.clone()),
                        _ => {}
                    }
                    out.push(m);
                }
                // A function that writes nothing (None) is skipped (graphrefly-rs:D3 (4)).
                Staged::Fn(f) => {
                    if let Some(v) = f(cur.as_ref()) {
                        cur = Some(v.clone());
                        out.push(Message::Data(v));
                    }
                }
            }
        }
        out
    }

    fn assert_host_target(&self, idx: usize) {
        let node = self.node(idx);
        assert!(node.kind == Kind::State, "{} is not a state node", node.id);
        assert!(
            node.d.borrow().ended.is_none(),
            "{} has ended: host input to an ended node is refused (R-terminals)",
            node.id
        );
    }

    /// Host input to a state node: one array of messages, or a write function
    /// (graphrefly-rs:D3). Inside a batch body it is staged; otherwise it is a request.
    pub(crate) fn host_input(&self, idx: usize, msgs: Vec<Msg>, write: Option<WriteFn>) {
        self.assert_host_target(idx);
        check_shape(&msgs);
        let mut staged: Vec<Staged> = msgs.into_iter().map(Staged::Msg).collect();
        if let Some(f) = write {
            staged.push(Staged::Fn(f));
        }
        if staged.is_empty() {
            return;
        }
        if self.collecting() {
            self.stage(idx, None, staged);
            return;
        }
        let k = self.rc();
        self.request(Box::new(move || {
            // Checked again: a queued input may find its node ended by an earlier request.
            k.assert_host_target(idx);
            let msgs = k.resolve_staged(idx, staged);
            if !msgs.is_empty() {
                k.run_wave(vec![(idx, prepare(msgs))]);
            }
        }));
    }

    /// Runs one wave from node `idx` now: for a request that is already running.
    pub(crate) fn run_wave_now(&self, idx: usize, frames: Vec<Frame>) {
        self.run_wave(vec![(idx, frames)]);
    }

    /// Subscribes `cb` to node `idx` as a request; returns the subscription's serial.
    pub(crate) fn subscribe(&self, idx: usize, cb: Sink) -> u64 {
        let serial = self.next_sub.get();
        self.next_sub.set(serial + 1);
        let k = self.rc();
        self.request(Box::new(move || {
            k.push(Work::Then(Box::new(move |k: &Kernel| {
                let sub = Rc::new(Sub {
                    serial,
                    target: SubTarget::Sink { cb: cb.clone() },
                });
                k.node(idx).d.borrow_mut().subs.push(sub);
                let mut msgs = vec![Message::Start];
                msgs.extend(k.snapshot_of(idx));
                k.deliver_to_sink(&cb, &msgs);
            })));
            if !k.node(idx).d.borrow().active {
                k.assert_startable(idx, &mut HashSet::new());
                k.push(Work::Activate(idx));
            }
        }));
        serial
    }

    pub(crate) fn unsubscribe(&self, idx: usize, serial: u64) {
        let k = self.rc();
        self.request(Box::new(move || {
            let sub = k
                .node(idx)
                .d
                .borrow()
                .subs
                .iter()
                .find(|s| s.serial == serial)
                .cloned();
            if let Some(sub) = sub {
                k.release(idx, &sub);
            }
        }));
    }

    /// A new instance of computed node `idx` with this definition, as a request.
    pub(crate) fn replace(
        &self,
        idx: usize,
        deps: Vec<usize>,
        fn_: NodeBody,
        setup: Option<Setup>,
        recipe: Option<serde_json::Value>,
        on_run: Box<dyn FnOnce()>,
    ) {
        let node = self.node(idx);
        assert!(
            node.kind == Kind::Node,
            "{} is not a computed node",
            node.id
        );
        self.assert_recipe(&format!("replace: {}", node.id), recipe.as_ref());
        self.assert_acyclic("replace", idx, &deps);
        let k = self.rc();
        self.request(Box::new(move || {
            k.assert_acyclic("replace", idx, &deps);
            if k.node(idx).d.borrow().active {
                for &d in &deps {
                    k.assert_startable(d, &mut HashSet::new());
                }
            }
            on_run();
            k.replace_node(idx, deps, fn_, setup, recipe);
        }));
    }

    /// ctx.rewire through `lifetime`: a request, dropped once the lifetime has closed.
    /// `compute` gives the new list from the current one when the request runs.
    pub(crate) fn rewire(
        &self,
        idx: usize,
        lifetime: Rc<Lifetime>,
        compute: RewireFn,
        now: Option<Vec<usize>>,
    ) {
        if !lifetime.open.get() {
            return;
        }
        if let Some(deps) = &now {
            self.assert_acyclic("rewire", idx, deps);
        }
        let k = self.rc();
        self.request(Box::new(move || {
            if !k.lifetime_is(idx, &lifetime) {
                return;
            }
            let current = k.node(idx).d.borrow().deps.clone();
            let deps = compute(&current);
            k.assert_acyclic("rewire", idx, &deps);
            for &d in &deps {
                k.assert_startable(d, &mut HashSet::new());
            }
            k.rewire_node(idx, deps);
        }));
    }

    /// DS-17 O3: a batch is one synchronous wave. `Err` or a panic from the outermost
    /// body drops its writes and requests; a nested batch shares the outer staging.
    pub(crate) fn batch<R, E>(&self, body: impl FnOnce() -> Result<R, E>) -> Result<R, E> {
        if self.collecting() {
            return body();
        }
        *self.staging.borrow_mut() = Some(Vec::new());
        *self.batch_requests.borrow_mut() = Some(Vec::new());
        let result = guarded(body);
        let staged = self.staging.borrow_mut().take().unwrap_or_default();
        let requests = self.batch_requests.borrow_mut().take().unwrap_or_default();
        let value = match result {
            Err(p) => resume_unwind(p),
            Ok(Err(e)) => return Err(e),
            Ok(Ok(v)) => v,
        };
        let k = self.rc();
        self.request(Box::new(move || {
            // The body's requests run after the commit, before the commit wave's own.
            {
                let mut q = k.queue.borrow_mut();
                for r in requests.into_iter().rev() {
                    q.push_front(r);
                }
            }
            for e in &staged {
                if e.lifetime.is_none() {
                    k.assert_host_target(e.idx);
                }
            }
            let mut entries = Vec::new();
            for e in staged {
                let live = e.lifetime.as_ref().is_none_or(|l| k.lifetime_is(e.idx, l));
                if !live {
                    continue;
                }
                let msgs = k.resolve_staged(e.idx, e.msgs);
                if msgs.is_empty() {
                    continue;
                }
                entries.push((e.idx, prepare(msgs), e.lifetime));
            }
            let entries = entries
                .into_iter()
                .filter(|(i, _, l)| l.as_ref().is_none_or(|l| k.lifetime_is(*i, l)))
                .map(|(i, f, _)| (i, f))
                .collect();
            k.run_wave(entries);
        }));
        Ok(value)
    }

    // ---- Reads ------------------------------------------------------------------------

    pub(crate) fn subscriber_count(&self, idx: usize) -> usize {
        self.node(idx).d.borrow().subs.len()
    }

    pub(crate) fn pending(&self, idx: usize) -> bool {
        self.node(idx).d.borrow().pending
    }

    /// What a node received from each current dependency, for a checkpoint: the
    /// values of the dependency's last array and its terminal, and whether it was
    /// replaced since the function last ran.
    pub(crate) fn received(&self, idx: usize) -> Vec<(Vec<AnyValue>, Option<Msg>)> {
        self.node(idx)
            .d
            .borrow()
            .inputs
            .iter()
            .map(|i| (i.last_values.clone(), i.ended.clone()))
            .collect()
    }

    pub(crate) fn seed_deps(&self, idx: usize) -> Option<Vec<String>> {
        self.node(idx).d.borrow().seed_deps.clone()
    }

    pub(crate) fn replaced_inputs(&self, idx: usize) -> Vec<bool> {
        self.node(idx)
            .d
            .borrow()
            .inputs
            .iter()
            .map(|i| i.replaced)
            .collect()
    }
}

/// A freed graph (graphrefly-rs:D17 (12)) closes the lifetimes still open: each
/// signal aborts and each cleanup runs, so what a setup opened outside the graph is
/// closed, and the graph's checkpoint registrations go with it.
impl Drop for Kernel {
    fn drop(&mut self) {
        crate::checkpoint::forget_graph_contributors(std::ptr::from_ref::<Kernel>(self) as usize);
        let nodes = std::mem::take(&mut *self.nodes.borrow_mut());
        for node in &nodes {
            let (lifetime, state) = {
                let mut d = node.d.borrow_mut();
                (d.lifetime.take(), d.private_state.take())
            };
            let Some(lifetime) = lifetime.filter(|l| l.open.get()) else {
                continue;
            };
            lifetime.open.set(false);
            lifetime.signal.abort();
            let cleanup = lifetime.cleanup.borrow_mut().take();
            if let Some(cleanup) = cleanup {
                self.run_cleanup(cleanup, state);
            }
        }
    }
}

/// C-58 and C-59 (graphrefly:D826, D827) need a seed given at construction, which only
/// a restore gives; seeds stay crate-internal, so these scenarios are tested here
/// (graphrefly-rs:D15 (5)).
#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;

    use crate::ctx::Ctx;
    use crate::environment::EnvironmentDrivers;
    use crate::node::{Core, GraphKernel, Node, NodeOpts, NodeSeed};
    use crate::protocol::{AnyValue, Message};
    use crate::report::HostFailure;

    type Reports = Rc<RefCell<Vec<HostFailure>>>;

    fn kernel() -> (GraphKernel, Reports) {
        let reports: Reports = Rc::new(RefCell::new(Vec::new()));
        let r = reports.clone();
        let reporter: crate::report::HostReporter =
            Rc::new(move |f: &HostFailure| r.borrow_mut().push(f.clone()));
        (
            GraphKernel::new(Some(reporter), EnvironmentDrivers::default()),
            reports,
        )
    }

    fn state(g: &GraphKernel, id: &str, v: i32) -> Node<i32> {
        g.state(Some(id.to_owned()), Some(v), NodeOpts::default(), None)
    }

    /// Sends what its first dependency holds, plus one.
    fn plus_one(ctx: &Ctx) {
        if let Some(v) = ctx.deps().next().and_then(|d| d.value::<i32>()) {
            ctx.down(vec![Message::Data(Rc::new(*v + 1) as AnyValue)]);
        }
    }

    fn node(g: &GraphKernel, id: &str, deps: &[&Node<i32>], seed: Option<NodeSeed>) -> Node<i32> {
        g.node(
            Some(id.to_owned()),
            deps.iter().map(|d| d.erased()).collect(),
            NodeOpts::default(),
            Rc::new(plus_one),
            None,
            seed,
        )
    }

    fn seed_naming(ids: &[&str]) -> Option<NodeSeed> {
        Some(NodeSeed {
            values: vec![Rc::new(100i32) as AnyValue],
            lifetime_deps: Some(ids.iter().map(|s| (*s).to_owned()).collect()),
            ..NodeSeed::default()
        })
    }

    fn refused(f: impl FnOnce()) -> String {
        let p = catch_unwind(AssertUnwindSafe(f)).expect_err("refused");
        crate::report::panic_message(p.as_ref())
    }

    fn data(log: &Rc<RefCell<Vec<i32>>>) -> impl Fn(&[Message<AnyValue>]) + 'static {
        let log = log.clone();
        move |msgs| {
            for m in msgs {
                if let Message::Data(v) = m {
                    log.borrow_mut().push(*v.downcast_ref::<i32>().unwrap());
                }
            }
        }
    }

    fn ids(deps: &[Core]) -> Vec<String> {
        deps.iter().map(Core::graph_id).collect()
    }

    // C-58 (graphrefly:D826).
    #[test]
    fn c58_creating_a_node_a_seed_named_is_checked_for_cycles() {
        // L over [X], where X's seed names L.
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let x = node(&g, "X", &[&a], seed_naming(&["L"]));
        let before = g.0.len();
        let msg = refused(|| {
            node(&g, "L", &[&x], None);
        });
        assert!(msg.contains("L would depend on itself through X"), "{msg}");
        assert_eq!(g.0.len(), before);
        assert!(g.0.index_of("L").is_none());

        // M over [X], then L over [M].
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let x = node(&g, "X", &[&a], seed_naming(&["L"]));
        let m = node(&g, "M", &[&x], None);
        let before = g.0.len();
        let msg = refused(|| {
            node(&g, "L", &[&m], None);
        });
        assert!(msg.contains("L would depend on itself through M"), "{msg}");
        assert_eq!(g.0.len(), before);

        // L over [a] with a seed naming X.
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        node(&g, "X", &[&a], seed_naming(&["L"]));
        let before = g.0.len();
        let msg = refused(|| {
            node(&g, "L", &[&a], seed_naming(&["X"]));
        });
        assert!(msg.contains("L would depend on itself through X"), "{msg}");
        assert_eq!(g.0.len(), before);

        // A node whose own seed names itself.
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let before = g.0.len();
        let msg = refused(|| {
            node(&g, "N", &[&a], seed_naming(&["N"]));
        });
        assert!(msg.contains("N would depend on itself through N"), "{msg}");
        assert_eq!(g.0.len(), before);

        // L over [a] is taken: X starts on [L], and a write of a reaches X through L.
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let x = node(&g, "X", &[&a], seed_naming(&["L"]));
        node(&g, "L", &[&a], None);
        let seen = Rc::new(RefCell::new(Vec::new()));
        let _stop = x.subscribe(data(&seen));
        assert_eq!(ids(&x.erased().deps()), vec!["L"]);
        a.down(vec![Message::Data(Rc::new(5i32) as AnyValue)]);
        // X sends L's value plus one: 1+1+1 at activation, then 5+1+1.
        assert_eq!(*seen.borrow(), vec![3, 7]);
    }

    // C-59 (graphrefly:D827).
    #[test]
    fn c59_a_request_that_would_start_a_seed_naming_a_missing_node_is_refused() {
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let _b = state(&g, "b", 2);
        let x = node(&g, "X", &[&a], seed_naming(&["G"]));
        for _ in 0..2 {
            let msg = refused(|| {
                let _ = x.subscribe(|_| {});
            });
            assert!(
                msg.contains("X cannot start: its seed names G, which does not exist"),
                "{msg}"
            );
            assert!(!x.erased().is_active());
            assert!(!a.erased().is_active());
            assert_eq!(ids(&x.erased().deps()), vec!["a"]);
        }
        node(&g, "G", &[&a], None);
        let seen = Rc::new(RefCell::new(Vec::new()));
        let _stop = x.subscribe(data(&seen));
        assert_eq!(ids(&x.erased().deps()), vec!["G"]);
        a.down(vec![Message::Data(Rc::new(5i32) as AnyValue)]);
        assert_eq!(*seen.borrow(), vec![3, 7]);

        // Y over [b, X]: refused the same way; nothing is activated.
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let b = state(&g, "b", 2);
        let x = node(&g, "X", &[&a], seed_naming(&["G"]));
        let y = node(&g, "Y", &[&b, &x], None);
        let msg = refused(|| {
            let _ = y.subscribe(|_| {});
        });
        assert!(msg.contains("X cannot start"), "{msg}");
        for n in [&y, &x, &a, &b] {
            assert!(!n.erased().is_active());
        }
        assert_eq!(ids(&y.erased().deps()), vec!["b", "X"]);
        assert_eq!(ids(&x.erased().deps()), vec!["a"]);

        // Z over [a], active: its rewire to [a, X] and a replace onto [a, X] are refused.
        let (g, reports) = kernel();
        let a = state(&g, "a", 1);
        let x = node(&g, "X", &[&a], seed_naming(&["G"]));
        let x_core = x.erased();
        let a_core = a.erased();
        let z: Node<i32> = g.node(
            Some("Z".to_owned()),
            vec![a.erased()],
            NodeOpts::default(),
            Rc::new(move |ctx: &Ctx| {
                if ctx.dep_len() == 1 && ctx.dep(0).value::<i32>().is_some_and(|v| *v == 1) {
                    ctx.rewire(vec![a_core.clone(), x_core.clone()]);
                }
                plus_one(ctx);
            }),
            None,
            None,
        );
        let seen = Rc::new(RefCell::new(Vec::new()));
        let _stop = z.subscribe(data(&seen));
        assert!(
            reports
                .borrow()
                .iter()
                .any(|r| r.source == "queued request" && r.error.contains("X cannot start")),
            "{:?}",
            reports.borrow()
        );
        assert_eq!(ids(&z.erased().deps()), vec!["a"]);
        assert!(z.erased().is_active());
        let msg = refused(|| {
            z.replace(
                vec![a.erased(), x.erased()],
                plus_one,
                crate::node::ReplaceOpts::default(),
            )
        });
        assert!(msg.contains("X cannot start"), "{msg}");
        assert_eq!(ids(&z.erased().deps()), vec!["a"]);
        assert!(z.erased().is_active());
        a.down(vec![Message::Data(Rc::new(5i32) as AnyValue)]);
        assert_eq!(*seen.borrow(), vec![2, 6]);
    }

    // H4, R-invocation: the seed's note reaches only the seeded instance's first run.
    #[test]
    fn seed_note_reaches_only_the_seeded_first_run() {
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let notes = Rc::new(RefCell::new(Vec::new()));
        let log = notes.clone();
        let x: Node<i32> = g.node(
            Some("X".to_owned()),
            vec![a.erased()],
            NodeOpts::default(),
            Rc::new(move |ctx: &Ctx| log.borrow_mut().push(ctx.seed::<&str>().map(|n| *n))),
            None,
            Some(NodeSeed {
                note: Some(Rc::new("saved") as AnyValue),
                ..NodeSeed::default()
            }),
        );
        let stop = x.subscribe(|_| {});
        a.down(vec![Message::Data(Rc::new(2i32) as AnyValue)]);
        stop();
        let _again = x.subscribe(|_| {});
        assert_eq!(*notes.borrow(), vec![Some("saved"), None, None]);
    }

    // P10 (reference request(): the reporter runs while the kernel is busy): what the
    // host reporter asks for is queued after the requests already waiting.
    #[test]
    fn a_request_the_reporter_makes_waits_for_the_queue() {
        let order: Rc<RefCell<Vec<&'static str>>> = Rc::new(RefCell::new(Vec::new()));
        let w_slot: Rc<RefCell<Option<Node<i32>>>> = Rc::new(RefCell::new(None));
        let reporter: crate::report::HostReporter = {
            let (order, w_slot) = (order.clone(), w_slot.clone());
            Rc::new(move |_: &HostFailure| {
                order.borrow_mut().push("report");
                if let Some(w) = w_slot.borrow().as_ref() {
                    w.down(vec![Message::Data(Rc::new(1i32) as AnyValue)]);
                }
            })
        };
        let g = GraphKernel::new(Some(reporter), EnvironmentDrivers::default());
        let trigger = state(&g, "trigger", 0);
        let ended = state(&g, "ended", 0);
        let other = state(&g, "other", 0);
        let w = state(&g, "w", 0);
        *w_slot.borrow_mut() = Some(w.clone());
        let sink = |name: &'static str| {
            let order = order.clone();
            move |msgs: &[Message<AnyValue>]| {
                if !msgs.iter().any(|m| matches!(m, Message::Start)) {
                    order.borrow_mut().push(name);
                }
            }
        };
        let _o = other.subscribe(sink("other"));
        let _w = w.subscribe(sink("w"));
        let _t = trigger.subscribe({
            let (ended, other) = (ended.clone(), other.clone());
            move |msgs: &[Message<AnyValue>]| {
                if msgs.iter().any(|m| matches!(m, Message::Start)) {
                    return;
                }
                ended.down(vec![Message::Complete]);
                ended.down(vec![Message::Data(Rc::new(1i32) as AnyValue)]);
                other.down(vec![Message::Data(Rc::new(2i32) as AnyValue)]);
            }
        });
        // The write queued behind the COMPLETE is refused when it runs.
        let refused = catch_unwind(AssertUnwindSafe(|| {
            trigger.down(vec![Message::Data(Rc::new(1i32) as AnyValue)]);
        }));
        assert!(refused.is_ok());
        assert_eq!(*order.borrow(), vec!["report", "other", "w"]);
    }

    // R-lifetime (reference ctx.rewire): a rewire through a closed lifetime is dropped
    // before any check.
    #[test]
    fn a_rewire_through_a_closed_lifetime_is_dropped_before_any_check() {
        let (g, _) = kernel();
        let kept: Rc<RefCell<Option<crate::ctx::DeferredCtx>>> = Rc::new(RefCell::new(None));
        let slot = kept.clone();
        let p: Node<i32> = g.node(
            Some("p".to_owned()),
            Vec::new(),
            NodeOpts::default(),
            Rc::new(move |ctx: &Ctx| *slot.borrow_mut() = Some(ctx.defer())),
            None,
            None,
        );
        let stop = p.subscribe(|_| {});
        stop();
        let later = kept.borrow_mut().take().expect("the function ran");
        later.rewire(vec![p.erased()]); // would depend on itself: still no panic
        assert!(p.erased().deps().is_empty());
    }

    // A value's Drop may read its node: nothing is dropped while a node's record is
    // borrowed.
    #[test]
    fn a_value_dropped_by_the_kernel_may_read_its_node() {
        struct ReadsOnDrop(Rc<RefCell<Option<Core>>>);
        impl Drop for ReadsOnDrop {
            fn drop(&mut self) {
                if let Some(core) = self.0.borrow().as_ref() {
                    let _ = core.status();
                    let _ = core.cache_any();
                }
            }
        }
        let (g, _) = kernel();
        let core_slot = Rc::new(RefCell::new(None));
        let s: Node<ReadsOnDrop> = g.state(
            Some("s".to_owned()),
            Some(ReadsOnDrop(core_slot.clone())),
            NodeOpts::default(),
            None,
        );
        *core_slot.borrow_mut() = Some(s.erased());
        s.down(vec![Message::Data(
            Rc::new(ReadsOnDrop(core_slot.clone())) as AnyValue
        )]);
        s.down(vec![Message::Invalidate]);
        *core_slot.borrow_mut() = None;
    }

    // A topology hook's panic goes to the host reporter and the work goes on: the
    // closing lifetime's cleanup runs and the node ends inactive.
    #[test]
    fn a_panicking_topology_hook_is_reported_and_the_close_goes_on() {
        let (g, reports) = kernel();
        let a = state(&g, "a", 1);
        let b = state(&g, "b", 2);
        let b_core = b.erased();
        let cleaned = Rc::new(std::cell::Cell::new(false));
        let flag = cleaned.clone();
        let opts = NodeOpts::default().with_setup(move |_| {
            let flag = flag.clone();
            crate::lifetime::cleanup(move |_| flag.set(true))
        });
        let x: Node<i32> = g.node(
            Some("X".to_owned()),
            vec![a.erased()],
            opts,
            Rc::new(move |ctx: &Ctx| {
                if ctx.dep(0).is(&b_core) {
                    return;
                }
                ctx.rewire(vec![b_core.clone()]);
            }),
            None,
            None,
        );
        x.erased()
            .set_topology_deps_changed_observer(Rc::new(|_, _| panic!("hook failed")));
        let stop = x.subscribe(|_| {});
        stop();
        assert!(cleaned.get(), "the cleanup ran");
        assert_eq!(x.status().lifecycle, crate::node::Lifecycle::Inactive);
        assert!(reports
            .borrow()
            .iter()
            .any(|r| r.source == "topology hook" && r.error == "hook failed"));
    }

    // What a replace does when it runs (revoking a checkpoint contribution) is not
    // done for a replace that is refused, when it is asked for or when it runs.
    #[test]
    fn a_refused_replace_does_not_run_its_on_run() {
        let (g, _) = kernel();
        let a = state(&g, "a", 1);
        let x = node(&g, "X", &[&a], seed_naming(&["G"]));
        let y = node(&g, "Y", &[&a], None);
        let _keep = y.subscribe(|_| {});
        let ran = Rc::new(std::cell::Cell::new(0));
        let on_run = |ran: &Rc<std::cell::Cell<i32>>| -> Box<dyn FnOnce()> {
            let ran = ran.clone();
            Box::new(move || ran.set(ran.get() + 1))
        };
        // Refused when asked: Y would depend on itself.
        let _ = refused(|| {
            g.0.replace(
                y.erased().idx,
                vec![y.erased().idx],
                super::NodeBody::new(Rc::new(plus_one)),
                None,
                None,
                on_run(&ran),
            )
        });
        // Refused when it runs: X cannot start, its seed names G.
        let _ = refused(|| {
            g.0.replace(
                y.erased().idx,
                vec![x.erased().idx],
                super::NodeBody::new(Rc::new(plus_one)),
                None,
                None,
                on_run(&ran),
            )
        });
        assert_eq!(ran.get(), 0);
        g.0.replace(
            y.erased().idx,
            vec![a.erased().idx],
            super::NodeBody::new(Rc::new(plus_one)),
            None,
            None,
            on_run(&ran),
        );
        assert_eq!(ran.get(), 1);
    }
}
