//! Checkpoint scenarios written to the CURRENT root conformance texts.
//!
//! Source: `graphrefly/spec/conformance.jsonl` at root commit 6548b07: C-38, C-50, C-52,
//! C-54 and C-57 whole, and the restore/checkpoint clauses of C-51, C-53 and C-55, under
//! R-checkpoint@3 and the rules those scenarios cite.
//!
//! Each test names its scenario and clause, quotes the sentence it checks, and asserts
//! what the expect text says. A scenario whose topology holds many nodes is split by
//! clause: each test builds the part of the topology its clause needs.
//!
//! Rust readings used throughout:
//! - A refusal of a request (a node or replace without a recipe in a requiring graph, a
//!   replace or rewire that closes a cycle) is a panic (graphrefly-rs:D17 (5)); a test
//!   catches it with `catch_unwind`. A function that does not catch it ends its node
//!   with ERROR, as any panic of a function does.
//! - "A value that is not JSON" is a `serde_json::Value` the strict codec refuses
//!   (`-0.0`), or a Rust value no checkpoint encoder knows (`Duration`).
//! - A refusal names a node as `not restorable: <id>: <reason>`.
//! - The timers of the scenarios are a manual clock the test advances.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::time::Duration;

use graphrefly::Policy::Manual;
use graphrefly::{
    graph, graph_opts, restore_graph, restore_registry, restored_opts, AnyValue, Core, Ctx,
    DeferredCtx, DepTerminal, DepView, DescribeKind, Graph, GraphCheckpoint,
    GraphCheckpointFactory, GraphCheckpointInput, GraphCheckpointNode, GraphCheckpointTerminal,
    GraphNodeOpts, GraphOptions, GraphRestoreDescriptor, GraphRestoreEntry, GraphRestoreRegistry,
    GraphRestoreResult, Lifecycle, Message, Node, NodeFn, NodeOpts, OutputStatus, ReplaceOpts,
    RestoreDefineCtx, RestoreFactoryMeta, RestoreGraphOptions, RestoreNodeDefinition,
    RestoreNodeKind, Setup, State, StateRestoreDescriptor,
};
use serde_json::{json, Value as Json};

// ── helpers ─────────────────────────────────────────────────────────────────

type Unsub = Box<dyn FnOnce()>;
type Rec = Rc<RefCell<Vec<Vec<String>>>>;

macro_rules! cl {
    ($($n:ident),*) => { $(let $n = $n.clone();)* };
}

fn fmt_msg(m: &Message<AnyValue>) -> String {
    match m {
        Message::Data(v) => match v.downcast_ref::<Json>() {
            Some(j) => format!("DATA {j}"),
            None => "DATA ?".to_owned(),
        },
        Message::Error(e) => format!("ERROR {}", e.as_str().expect("a text payload")),
        other => format!("{other:?}"),
    }
}

/// Subscribes a recorder of every array the node delivers.
fn rec(node: &Node<Json>) -> (Rec, Unsub) {
    let log: Rec = Rc::new(RefCell::new(Vec::new()));
    let sink = log.clone();
    let unsub = node.subscribe(move |msgs: &[Message<AnyValue>]| {
        sink.borrow_mut().push(msgs.iter().map(fmt_msg).collect());
    });
    (log, unsub)
}

fn take(r: &Rec) -> Vec<Vec<String>> {
    std::mem::take(&mut *r.borrow_mut())
}

fn arrays(xs: &[&[&str]]) -> Vec<Vec<String>> {
    xs.iter()
        .map(|a| a.iter().map(|s| (*s).to_owned()).collect())
        .collect()
}

/// The DATA messages of recorded arrays, flattened.
fn datas(xs: &[Vec<String>]) -> Vec<String> {
    xs.iter()
        .flatten()
        .filter(|m| m.starts_with("DATA"))
        .cloned()
        .collect()
}

fn named(id: &str) -> GraphNodeOpts {
    GraphNodeOpts::named(id)
}

fn jdata(v: Json) -> Message<AnyValue> {
    Message::Data(Rc::new(v) as AnyValue)
}

fn panics<R>(f: impl FnOnce() -> R) -> bool {
    catch_unwind(AssertUnwindSafe(f)).is_err()
}

fn term(t: Option<&DepTerminal>) -> String {
    match t {
        None => "-".to_owned(),
        Some(DepTerminal::Complete) => "COMPLETE".to_owned(),
        Some(DepTerminal::Error(e)) => format!("ERROR {}", e.as_str().expect("a text payload")),
    }
}

/// One dependency as a function saw it in one run.
fn view(d: DepView<'_>) -> String {
    let values: Vec<Json> = d.values::<Json>().iter().map(|v| (**v).clone()).collect();
    format!(
        "{} values={} has={} inv={} end={} replaced={}",
        d.id(),
        Json::from(values),
        d.has(),
        d.invalidated(),
        term(d.terminal()),
        d.replaced()
    )
}

fn int(v: &Json) -> i64 {
    v.as_i64().unwrap_or(0)
}

/// The value the strict checkpoint codec refuses.
fn not_json() -> Json {
    json!(-0.0)
}

/// A manual clock: timers fire only when the test advances it.
#[derive(Clone, Default)]
struct Clock(Rc<ClockInner>);

#[derive(Default)]
struct ClockInner {
    now: Cell<u64>,
    next: Cell<u64>,
    timers: RefCell<Vec<Timer>>,
}

struct Timer {
    id: u64,
    due: u64,
    period: Option<u64>,
    f: Rc<dyn Fn()>,
}

impl Clock {
    fn start(&self, after: u64, period: Option<u64>, f: impl Fn() + 'static) -> u64 {
        let id = self.0.next.get();
        self.0.next.set(id + 1);
        self.0.timers.borrow_mut().push(Timer {
            id,
            due: self.0.now.get() + after,
            period,
            f: Rc::new(f),
        });
        id
    }

    fn stop(&self, id: u64) {
        self.0.timers.borrow_mut().retain(|t| t.id != id);
    }

    fn advance(&self, ms: u64) {
        let target = self.0.now.get() + ms;
        loop {
            let next = self
                .0
                .timers
                .borrow()
                .iter()
                .filter(|t| t.due <= target)
                .min_by_key(|t| (t.due, t.id))
                .map(|t| t.id);
            let Some(id) = next else { break };
            let (f, due) = {
                let mut timers = self.0.timers.borrow_mut();
                let i = timers.iter().position(|t| t.id == id).unwrap();
                let (f, due) = (timers[i].f.clone(), timers[i].due);
                match timers[i].period {
                    Some(p) => timers[i].due += p,
                    None => {
                        timers.remove(i);
                    }
                }
                (f, due)
            };
            self.0.now.set(due);
            f();
        }
        self.0.now.set(target);
    }
}

/// What the recipes of one graph record: runs per node, what functions saw, kept
/// ctxs, a log, and pending work kept outside private state.
#[derive(Clone, Default)]
struct Env {
    clock: Clock,
    runs: Rc<RefCell<BTreeMap<String, usize>>>,
    seen: Rc<RefCell<Vec<String>>>,
    ctxs: Rc<RefCell<BTreeMap<String, DeferredCtx>>>,
    log: Rc<RefCell<Vec<String>>>,
    outside: Rc<RefCell<Option<Json>>>,
}

impl Env {
    fn run(&self, id: &str) {
        *self.runs.borrow_mut().entry(id.to_owned()).or_default() += 1;
    }
    fn runs(&self, id: &str) -> usize {
        self.runs.borrow().get(id).copied().unwrap_or(0)
    }
    fn keep(&self, id: &str, ctx: &Ctx) {
        self.ctxs.borrow_mut().insert(id.to_owned(), ctx.defer());
    }
    fn ctx(&self, id: &str) -> DeferredCtx {
        self.ctxs
            .borrow()
            .get(id)
            .cloned()
            .unwrap_or_else(|| panic!("{id} has run"))
    }
    fn seen(&self) -> Vec<String> {
        std::mem::take(&mut *self.seen.borrow_mut())
    }
    fn log(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.borrow_mut())
    }
}

/// What a recipe gives: the function and any setup.
struct Built {
    f: NodeFn,
    setup: Option<Setup>,
}

fn fnb(f: impl Fn(&Ctx) + 'static) -> Built {
    Built {
        f: Rc::new(f),
        setup: None,
    }
}

type Make = Rc<dyn Fn(Option<&Json>, &str) -> Built>;

/// A set of recipes: the original graph builds its nodes from them, and their registry
/// rebuilds them at a restore, the same way.
#[derive(Clone, Default)]
struct Recipes(Rc<RefCell<BTreeMap<String, Make>>>);

impl Recipes {
    fn add(&self, ref_: &str, make: impl Fn(Option<&Json>, &str) -> Built + 'static) {
        self.0.borrow_mut().insert(ref_.to_owned(), Rc::new(make));
    }

    fn build(&self, ref_: &str, config: Option<&Json>, id: &str) -> Built {
        let make = self.0.borrow().get(ref_).cloned().expect("known recipe");
        make(config, id)
    }

    fn registry(&self) -> GraphRestoreRegistry {
        self.registry_with(Vec::new())
    }

    fn registry_with(&self, more: Vec<GraphRestoreEntry>) -> GraphRestoreRegistry {
        let mut entries = vec![GraphRestoreEntry::descriptor(StateRestoreDescriptor)];
        for (ref_, make) in self.0.borrow().iter() {
            entries.push(GraphRestoreEntry::descriptor(Desc {
                ref_: ref_.clone(),
                make: make.clone(),
            }));
        }
        entries.extend(more);
        restore_registry(entries)
    }
}

struct Desc {
    ref_: String,
    make: Make,
}

impl GraphRestoreDescriptor for Desc {
    fn ref_(&self) -> &str {
        &self.ref_
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        // The factory supplies default construction options; restore owns the policies.
        let mut opts = restored_opts(ctx.checkpoint)?;
        let built = (self.make)(ctx.config, ctx.id);
        opts.node.setup = built.setup;
        Ok(RestoreNodeDefinition {
            factory: self.ref_.clone(),
            kind: RestoreNodeKind::NodeJson(built.f),
            opts,
        })
    }
}

fn recipe(ref_: &str, config: Option<Json>) -> Json {
    match config {
        Some(config) => json!({ "ref": ref_, "config": config }),
        None => json!({ "ref": ref_ }),
    }
}

/// Makes node `id` in `g` from recipe `ref_`, as restore builds it, carrying the recipe.
fn make(
    g: &Graph,
    rs: &Recipes,
    id: &str,
    deps: Vec<Core>,
    ref_: &str,
    config: Option<Json>,
    base: NodeOpts,
) -> Node<Json> {
    let built = rs.build(ref_, config.as_ref(), id);
    let f = built.f;
    let opts = named(id).with_node(NodeOpts {
        setup: built.setup,
        recipe: Some(recipe(ref_, config)),
        ..base
    });
    g.node_opts::<Json, _>(deps, move |ctx| f(ctx), opts)
}

/// Replaces `node` with recipe `ref_` built for `id`.
fn replace_with(node: &Node<Json>, rs: &Recipes, id: &str, deps: Vec<Core>, ref_: &str) {
    let built = rs.build(ref_, None, id);
    let f = built.f;
    node.replace(
        deps,
        move |ctx| f(ctx),
        ReplaceOpts {
            setup: built.setup,
            recipe: Some(recipe(ref_, None)),
        },
    );
}

fn restore(cp: &GraphCheckpoint, rs: &Recipes) -> Graph {
    restore_with(cp, rs.registry(), GraphOptions::default())
}

fn restore_with(cp: &GraphCheckpoint, registry: GraphRestoreRegistry, opts: GraphOptions) -> Graph {
    let mut options = RestoreGraphOptions::new(registry);
    options.graph = opts;
    match restore_graph(cp.clone(), options) {
        Ok(g) => g,
        Err(e) => panic!("restore failed: {e}"),
    }
}

/// The restore's refusal; a restore that succeeds fails the test.
fn restore_err(cp: &GraphCheckpoint, registry: GraphRestoreRegistry) -> String {
    match restore_graph(cp.clone(), RestoreGraphOptions::new(registry)) {
        Ok(_) => panic!("the restore was expected to be refused"),
        Err(e) => e.to_string(),
    }
}

fn capture_err(g: &Graph) -> String {
    g.checkpoint().unwrap_err().to_string()
}

fn st(g: &Graph, id: &str) -> State<Json> {
    g.find(id)
        .and_then(|n| n.as_state::<Json>())
        .unwrap_or_else(|| panic!("{id} is a JSON state"))
}

fn nd(g: &Graph, id: &str) -> Node<Json> {
    g.find(id)
        .unwrap_or_else(|| panic!("no node {id}"))
        .as_node::<Json>()
}

fn describe(g: &Graph) -> Vec<(String, DescribeKind, Vec<String>, bool)> {
    g.describe()
        .into_iter()
        .map(|n| (n.id, n.kind, n.deps, n.quiet))
        .collect()
}

fn ids(g: &Graph) -> Vec<String> {
    g.describe().into_iter().map(|n| n.id).collect()
}

fn deps_of(g: &Graph, id: &str) -> Vec<String> {
    g.describe()
        .into_iter()
        .find(|n| n.id == id)
        .unwrap_or_else(|| panic!("no node {id}"))
        .deps
}

/// The ids of `id`'s declared dependencies, as its definition holds them.
fn def_deps(g: &Graph, id: &str) -> Vec<String> {
    let all = ids(g);
    nd(g, id)
        .definition()
        .deps
        .iter()
        .map(|c| {
            all.iter()
                .find(|i| g.find(i).unwrap().core().ptr_eq(c))
                .cloned()
                .unwrap_or_else(|| "?".to_owned())
        })
        .collect()
}

fn saved<'a>(cp: &'a GraphCheckpoint, id: &str) -> &'a GraphCheckpointNode {
    cp.nodes
        .iter()
        .find(|n| n.id == id)
        .unwrap_or_else(|| panic!("no record {id}"))
}

fn saved_mut<'a>(cp: &'a mut GraphCheckpoint, id: &str) -> &'a mut GraphCheckpointNode {
    cp.nodes
        .iter_mut()
        .find(|n| n.id == id)
        .unwrap_or_else(|| panic!("no record {id}"))
}

/// The records of a checkpoint by id, whatever their order.
fn by_id(cp: &GraphCheckpoint) -> BTreeMap<String, GraphCheckpointNode> {
    cp.nodes.iter().map(|n| (n.id.clone(), n.clone())).collect()
}

fn local_only(id: &str) -> String {
    format!("not restorable: {id}: local-only, built or replaced without a recipe")
}

// ── recipes ─────────────────────────────────────────────────────────────────

/// The recipes the scenarios share, recording into `env`:
/// - `p`: adds every nonzero value it receives to its private state and sends each new
///   total; a run that adds nothing sends nothing.
/// - `fwd`: sends the last value its first dependency delivered in the run.
/// - `sum`: keeps its ctx and sends the sum of what its dependencies hold.
/// - `once`: given a dependency, sends 1 and completes.
/// - `pass`: sends each array its first dependency delivered.
/// - `scan`: adds every value it receives to its private state and sends the total.
fn recipes(env: &Env) -> Recipes {
    let rs = Recipes::default();
    rs.add("p", {
        cl!(env);
        move |_, id| {
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.run(&id);
                env.seen.borrow_mut().push(view(ctx.dep(0)));
                let mut total = ctx.state_get::<Json>().map_or(0, |v| int(&v));
                let mut out = Vec::new();
                for v in ctx.dep(0).values::<Json>() {
                    if int(&v) != 0 {
                        total += int(&v);
                        out.push(jdata(json!(total)));
                    }
                }
                ctx.state_set(json!(total));
                if !out.is_empty() {
                    ctx.down(out);
                }
            })
        }
    });
    rs.add("fwd", {
        cl!(env);
        move |_, id| {
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.run(&id);
                if let Some(v) = ctx.dep(0).values::<Json>().last() {
                    ctx.down(vec![jdata((**v).clone())]);
                }
            })
        }
    });
    rs.add("sum", {
        cl!(env);
        move |_, id| {
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.run(&id);
                env.keep(&id, ctx);
                env.seen
                    .borrow_mut()
                    .push(ctx.deps().map(view).collect::<Vec<_>>().join(" | "));
                if ctx.deps().any(|d| d.has()) {
                    let total: i64 = ctx
                        .deps()
                        .filter_map(|d| d.value::<Json>())
                        .map(|v| int(&v))
                        .sum();
                    ctx.down(vec![jdata(json!(total))]);
                }
            })
        }
    });
    rs.add("once", {
        cl!(env);
        move |_, id| {
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.run(&id);
                if ctx.dep_len() > 0 {
                    ctx.down(vec![jdata(json!(1)), Message::Complete]);
                }
            })
        }
    });
    rs.add("pass", {
        cl!(env);
        move |_, id| {
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.run(&id);
                for wave in ctx.dep(0).waves::<Json>() {
                    if !wave.is_empty() {
                        ctx.down(wave.iter().map(|v| jdata((**v).clone())).collect());
                    }
                }
            })
        }
    });
    rs.add("scan", {
        cl!(env);
        move |_, id| {
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.run(&id);
                let values = ctx.dep(0).values::<Json>();
                if values.is_empty() {
                    return;
                }
                let acc = ctx.state_get::<Json>().map_or(0, |v| int(&v))
                    + values.iter().map(|v| int(v)).sum::<i64>();
                ctx.state_set(json!(acc));
                ctx.down(vec![jdata(json!(acc))]);
            })
        }
    });
    rs
}

// ── C-38 ────────────────────────────────────────────────────────────────────

/// The C-38 graph for the restore clauses: state a; p over a; a quiet node q over a;
/// state z and the ended node e over z; state b and r over [a], which rewires itself to
/// [a, b] for its lifetime. p, e, q and r are subscribed; z completes; a is written
/// twice in one batch, so its last array and p's hold two values.
struct C38 {
    g: Graph,
    _keep: Vec<Unsub>,
}

fn c38_build() -> C38 {
    let env = Env::default();
    let rs = recipes(&env);
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let p = make(
        &g,
        &rs,
        "p",
        vec![a.erased()],
        "p",
        None,
        NodeOpts::default(),
    );
    let q = make(
        &g,
        &rs,
        "q",
        vec![a.erased()],
        "fwd",
        None,
        NodeOpts {
            quiet: true,
            ..NodeOpts::default()
        },
    );
    let z = g.state_opts(json!(7), named("z"));
    let e = make(
        &g,
        &rs,
        "e",
        vec![z.erased()],
        "fwd",
        None,
        NodeOpts::default(),
    );
    let b = g.state_opts(json!(2), named("b"));
    let r = make(
        &g,
        &rs,
        "r",
        vec![a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let keep: Vec<Unsub> = [&p, &q, &e, &r]
        .iter()
        .map(|n| n.subscribe(|_| {}))
        .collect();
    z.complete();
    g.batch(|| -> Result<(), ()> {
        a.set(json!(2));
        a.set(json!(3));
        Ok(())
    })
    .unwrap();
    env.ctx("r").rewire(vec![a.erased(), b.erased()]);
    C38 { g, _keep: keep }
}

/// A fresh registry and its env for a restore.
fn fresh() -> (Env, Recipes) {
    let env = Env::default();
    let rs = recipes(&env);
    (env, rs)
}

/// C-38 — "Restore runs no function, sends nothing and gives a topology description with
/// the same nodes, kinds and quiet flags, and the same dependencies but for a node that
/// had rewired itself, which is described with its declared dependencies until its first
/// activation" (R-checkpoint@3).
#[test]
fn c38_restore_runs_no_function_and_describes_the_same_topology() {
    let c = c38_build();
    let cp = c.g.checkpoint().expect("capture at a wave boundary");
    // The fixture: a's and p's last arrays hold two values.
    assert_eq!(saved(&cp, "a").values, vec![json!(2), json!(3)]);
    assert_eq!(saved(&cp, "p").values, vec![json!(3), json!(6)]);
    assert_eq!(deps_of(&c.g, "r"), vec!["a", "b"]);

    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    assert!(env.runs.borrow().is_empty(), "no function runs");
    let mut expected = describe(&c.g);
    for node in &mut expected {
        if node.0 == "r" {
            node.2 = vec!["a".to_owned()];
        }
    }
    assert_eq!(describe(&r), expected);
    let _u = nd(&r, "r").subscribe(|_| {});
    assert_eq!(
        deps_of(&r, "r"),
        vec!["a", "b"],
        "after its first activation"
    );
    assert!(env.runs.borrow().is_empty(), "no function runs");
}

/// C-38 — "The first subscription to p receives p's saved last-array values, and p has its
/// saved private state, without p's function running." (R-checkpoint@3)
#[test]
fn c38_the_first_subscription_to_p_receives_its_saved_values_without_a_run() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    let (pl, _u) = rec(&nd(&r, "p"));
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 3", "DATA 6"]]));
    assert_eq!(env.runs("p"), 0);
    // The saved private state is 6: the next value adds to it.
    st(&r, "a").set(json!(4));
    assert_eq!(take(&pl), arrays(&[&["PENDING", "DATA 10"]]));
}

/// C-38 — "After a changed a, p's function runs once with only a as input; a run that
/// sends nothing keeps the saved value." (R-checkpoint@3)
#[test]
fn c38_a_changed_input_runs_p_once_and_a_silent_run_keeps_the_saved_value() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();

    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    st(&r, "a").set(json!(5));
    assert_eq!(env.runs("p"), 0, "no subscriber yet");
    let (pl, _u) = rec(&nd(&r, "p"));
    assert_eq!(env.runs("p"), 1);
    assert_eq!(
        env.seen(),
        vec!["a values=[5] has=true inv=false end=- replaced=false"]
    );
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 11"]]));

    // a set to 0: p runs and sends nothing, so it keeps its saved value.
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    st(&r, "a").set(json!(0));
    let (pl, _u) = rec(&nd(&r, "p"));
    assert_eq!(env.runs("p"), 1);
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 3", "DATA 6"]]));
}

/// C-38 — "The INVALIDATE followed by a set before the first subscription is seen as the
/// set alone, and not at all when the value set is the one p had received: p then does
/// not run." (R-checkpoint@3)
#[test]
fn c38_an_invalidate_then_a_set_is_seen_as_the_set_alone() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();

    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    let a = st(&r, "a");
    a.invalidate();
    a.set(json!(7));
    let (pl, _u) = rec(&nd(&r, "p"));
    assert_eq!(env.runs("p"), 1);
    assert_eq!(
        env.seen(),
        vec!["a values=[7] has=true inv=false end=- replaced=false"]
    );
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 13"]]));

    // The value p had received, [2, 3], set again after the INVALIDATE: not seen.
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    let a = st(&r, "a");
    a.invalidate();
    r.batch(|| -> Result<(), ()> {
        a.set(json!(2));
        a.set(json!(3));
        Ok(())
    })
    .unwrap();
    let (pl, _u) = rec(&nd(&r, "p"));
    assert_eq!(env.runs("p"), 0, "p does not run");
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 3", "DATA 6"]]));
}

/// C-38 — "After the INVALIDATE alone p is told that a holds no value, not that it was
/// invalidated: its function runs once, and p keeps its saved value unless that run sends
/// another." (R-checkpoint@3)
#[test]
fn c38_an_invalidate_alone_is_seen_as_a_dependency_without_a_value() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    st(&r, "a").invalidate();
    let (pl, _u) = rec(&nd(&r, "p"));
    assert_eq!(env.runs("p"), 1);
    assert_eq!(
        env.seen(),
        vec!["a values=[] has=false inv=false end=- replaced=false"]
    );
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 3", "DATA 6"]]));
}

/// C-38 — "A dependency that only completed before the first subscription brings its
/// COMPLETE without its values again." (R-checkpoint@3)
#[test]
fn c38_a_dependency_that_only_completed_brings_its_complete_without_its_values() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    st(&r, "a").complete();
    let _u = nd(&r, "p").subscribe(|_| {});
    assert_eq!(env.runs("p"), 1);
    assert_eq!(
        env.seen(),
        vec!["a values=[] has=true inv=false end=COMPLETE replaced=false"]
    );
}

/// C-38 — "The ended node comes back ended with its dependencies and without private
/// state, and a subscriber receives its terminal snapshot" (R-checkpoint@3).
#[test]
fn c38_the_ended_node_comes_back_ended_with_its_dependencies() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    let e = saved(&cp, "e");
    assert_eq!(e.terminal, GraphCheckpointTerminal::Complete);
    assert_eq!(e.deps, vec!["z".to_owned()]);
    assert_eq!(e.private_state, None);
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    assert_eq!(nd(&r, "e").status().output, OutputStatus::Completed);
    assert_eq!(def_deps(&r, "e"), vec!["z"]);
    let (el, _u) = rec(&nd(&r, "e"));
    assert_eq!(take(&el), arrays(&[&["START", "DATA 7", "COMPLETE"]]));
    assert_eq!(env.runs("e"), 0);
    assert_eq!(by_id(&r.checkpoint().unwrap())["e"].private_state, None);
}

/// n made over nothing; late made after it; n replaced onto [late] with `once`, which
/// sends 1 and completes; n subscribed.
fn c38_ended_before_its_dependency() -> (Graph, Recipes, Unsub) {
    let (_env, rs) = fresh();
    let g = graph();
    let n = make(&g, &rs, "n", vec![], "once", None, NodeOpts::default());
    let late = g.state_opts(json!(1), named("late"));
    replace_with(&n, &rs, "n", vec![late.erased()], "once");
    let u = n.subscribe(|_| {});
    assert_eq!(n.status().output, OutputStatus::Completed);
    (g, rs, u)
}

/// C-38 — "The ended node is saved with its values and its terminal and nothing it
/// received: the value written to its dependency after it ended is not in its record, and
/// the capture refused for the dependency's value names the dependency, not the ended
/// node made before it." (R-checkpoint@3)
#[test]
fn c38_an_ended_node_is_saved_with_its_values_and_terminal_alone() {
    let (g, rs, _u) = c38_ended_before_its_dependency();
    st(&g, "late").set(json!(3));
    let cp = g.checkpoint().unwrap();
    let n = saved(&cp, "n");
    assert_eq!(n.values, vec![json!(1)]);
    assert_eq!(n.terminal, GraphCheckpointTerminal::Complete);
    assert_eq!(n.received, None, "nothing it received");
    assert_eq!(n.private_state, None);
    let r = restore(&cp, &rs);
    let (nl, _un) = rec(&nd(&r, "n"));
    assert_eq!(take(&nl), arrays(&[&["START", "DATA 1", "COMPLETE"]]));

    st(&g, "late").set(not_json());
    assert_eq!(
        capture_err(&g),
        "not restorable: late: its retained values are not JSON"
    );
}

/// C-38 — "received records or private state that its record in a checkpoint holds
/// besides its values and terminal are not read, and neither is anything a state's record
/// holds besides them." (R-checkpoint@3)
#[test]
fn c38_a_restore_reads_only_the_values_and_terminal_of_an_ended_node_or_a_state() {
    let (g, rs, _u) = c38_ended_before_its_dependency();
    let cp = g.checkpoint().unwrap();
    let input = |v: Json| GraphCheckpointInput {
        values: vec![v],
        terminal: GraphCheckpointTerminal::None,
        replaced: false,
    };
    type Edit = Box<dyn Fn(&mut GraphCheckpointNode)>;
    let edits: Vec<(&str, &str, Edit)> = vec![
        (
            "n",
            "private state",
            Box::new(|n| n.private_state = Some(json!({ "k": 1 }))),
        ),
        (
            "n",
            "received",
            Box::new(move |n| n.received = Some(vec![input(json!(99))])),
        ),
        (
            "n",
            "received of another length",
            Box::new(move |n| n.received = Some(vec![input(json!(1)), input(json!(2))])),
        ),
        (
            "n",
            "lifetime dependencies",
            Box::new(|n| n.lifetime_deps = Some(vec!["late".to_owned()])),
        ),
        (
            "late",
            "private state",
            Box::new(|n| n.private_state = Some(json!(5))),
        ),
        (
            "late",
            "received",
            Box::new(move |n| n.received = Some(vec![input(json!(99))])),
        ),
        (
            "late",
            "lifetime dependencies",
            Box::new(|n| n.lifetime_deps = Some(vec!["n".to_owned()])),
        ),
    ];
    let mut wrong = Vec::new();
    for (id, what, edit) in edits {
        let mut other = cp.clone();
        edit(saved_mut(&mut other, id));
        let r = match restore_graph(other, RestoreGraphOptions::new(rs.registry())) {
            Ok(r) => r,
            Err(e) => {
                wrong.push(format!("{id} with {what}: refused: {e}"));
                continue;
            }
        };
        let n = nd(&r, "n");
        if n.status().output != OutputStatus::Completed || n.cache() != Some(json!(1)) {
            wrong.push(format!("{id} with {what}: n is not the ended node it was"));
        } else if r.checkpoint().map(|again| by_id(&again)).ok() != Some(by_id(&cp)) {
            wrong.push(format!(
                "{id} with {what}: captured again, the record keeps it"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// C-38 — "Captures inside a wave or a batch body are refused" (R-checkpoint@3).
#[test]
fn c38_capture_is_refused_inside_a_wave_and_inside_a_batch_body() {
    let c = c38_build();
    assert!(c.g.batch(|| c.g.checkpoint().map(|_| ())).is_err());
    let in_wave: Rc<RefCell<Option<bool>>> = Rc::new(RefCell::new(None));
    let a = st(&c.g, "a");
    let _u = {
        let (g, in_wave) = (c.g.clone(), in_wave.clone());
        a.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Data(_))) {
                *in_wave.borrow_mut() = Some(g.checkpoint().is_err());
            }
        })
    };
    in_wave.borrow_mut().take();
    a.set(json!(9));
    assert_eq!(*in_wave.borrow(), Some(true));
    assert!(c.g.checkpoint().is_ok(), "and accepted at the boundary");
}

/// C-38 — "Captures ... are refused, as are values, private state and payloads that are
/// not JSON" (R-checkpoint@3). An ERROR payload that is not JSON is a bytes payload
/// (graphrefly-rs:D23).
#[test]
fn c38_values_and_private_state_that_are_not_json_are_refused_at_capture() {
    let g = graph();
    let e = g.state_opts(json!(1), named("e"));
    e.error(vec![1u8, 2, 3]);
    assert_eq!(
        capture_err(&g),
        "not restorable: e: its ERROR payload is not JSON"
    );
    let g = graph();
    g.state_opts(not_json(), named("s"));
    assert_eq!(
        capture_err(&g),
        "not restorable: s: its retained values are not JSON"
    );
    let g = graph();
    g.state_opts(Duration::from_secs(1), named("typed"));
    assert_eq!(
        capture_err(&g),
        "not restorable: typed: its retained values are not JSON"
    );
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let h = g.node_opts::<Json, _>(
        vec![a.erased()],
        |ctx| ctx.state_set(Duration::from_secs(1)),
        named("h").with_node(NodeOpts {
            recipe: Some(recipe("fwd", None)),
            ..NodeOpts::default()
        }),
    );
    let _u = h.subscribe(|_| {});
    assert_eq!(
        capture_err(&g),
        "not restorable: h: its private state is not JSON"
    );
}

/// C-38 — "a missing recipe, a checkpoint that holds a local-only node and the
/// checkpoint without received records fail the restore, which names the node, and for a
/// missing recipe its reference, and returns no graph." The missing recipe and the
/// missing received records (R-checkpoint@3).
#[test]
fn c38_a_missing_recipe_or_received_record_fails_the_restore_and_names_the_node() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    let (_env, rs) = fresh();
    rs.0.borrow_mut().remove("p");
    assert_eq!(
        restore_err(&cp, rs.registry()),
        "not restorable: p: missing recipe p"
    );

    let (_env, rs) = fresh();
    let mut old = cp.clone();
    saved_mut(&mut old, "p").received = None;
    assert_eq!(
        restore_err(&old, rs.registry()),
        "not restorable: p: missing received records"
    );
}

/// C-38 — "The missing received record is refused even when its whole enclosing record is
/// absent." Input: "Remove the entire lifetime/received record from an open computed node
/// with saved values." (R-checkpoint@3)
#[test]
fn c38_a_missing_received_record_is_refused_when_its_whole_record_is_absent() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    let (_env, rs) = fresh();
    let mut plain = cp.clone();
    {
        let p = saved_mut(&mut plain, "p");
        assert!(!p.values.is_empty());
        p.private_state = None;
        p.received = None;
        p.lifetime_deps = None;
    }
    assert_eq!(
        restore_err(&plain, rs.registry()),
        "not restorable: p: missing received records"
    );
    // The same record written without those fields at all is refused too.
    let mut json = serde_json::to_value(&cp).unwrap();
    for node in json["nodes"].as_array_mut().unwrap() {
        if node["id"] == "p" {
            let obj = node.as_object_mut().unwrap();
            obj.remove("received");
            obj.remove("privateState");
            obj.remove("lifetimeDeps");
        }
    }
    assert!(serde_json::from_value::<GraphCheckpoint>(json).is_err());
}

/// C-38 — "A node built or replaced without a recipe is local-only, so capture is refused
/// and names it" — the node built without one (R-checkpoint@3).
#[test]
fn c38_a_node_built_without_a_recipe_is_refused_at_capture() {
    let (_env, rs) = fresh();
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    make(
        &g,
        &rs,
        "s",
        vec![a.erased()],
        "fwd",
        None,
        NodeOpts::default(),
    );
    g.node_opts::<Json, _>(vec![a.erased()], |_| {}, named("raw"));
    assert_eq!(capture_err(&g), local_only("raw"));
}

/// C-38 — "A node built or replaced without a recipe is local-only, so capture is refused
/// and names it" — replaced keeping its dependencies but changing its function, and
/// replaced without a recipe; capture after each (R-checkpoint@3).
#[test]
fn c38_a_node_replaced_without_a_recipe_is_refused_at_capture() {
    let (_env, rs) = fresh();
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let n1 = make(
        &g,
        &rs,
        "n1",
        vec![a.erased()],
        "fwd",
        None,
        NodeOpts::default(),
    );
    let n2 = make(
        &g,
        &rs,
        "n2",
        vec![a.erased()],
        "fwd",
        None,
        NodeOpts::default(),
    );
    let _u: Vec<Unsub> = vec![n1.subscribe(|_| {}), n2.subscribe(|_| {})];
    n1.replace(
        vec![a.erased()],
        |ctx| ctx.down(vec![jdata(json!("other"))]),
        ReplaceOpts::default(),
    );
    assert_eq!(capture_err(&g), local_only("n1"));
    replace_with(&n1, &rs, "n1", vec![a.erased()], "fwd");
    let cp = g.checkpoint().expect("a replace with a recipe");
    restore(&cp, &rs);
    let b = g.state_opts(json!(5), named("b"));
    n2.replace(vec![b.erased()], |_| {}, ReplaceOpts::default());
    assert_eq!(capture_err(&g), local_only("n2"));
}

/// C-38 — "one replaced with a recipe is restored as that recipe, with that instance's
/// setup" (R-checkpoint@3).
#[test]
fn c38_a_node_replaced_with_a_recipe_and_another_setup_is_restored_with_that_setup() {
    let rs_for = |log: Rc<RefCell<Vec<String>>>| {
        let rs = Recipes::default();
        for name in ["A", "B"] {
            let log = log.clone();
            rs.add(name, move |_, _| {
                let log = log.clone();
                Built {
                    f: Rc::new(move |ctx: &Ctx| ctx.down(vec![jdata(json!(name))])),
                    setup: Some(Setup::new(move |_| {
                        log.borrow_mut().push(name.to_owned());
                        None
                    })),
                }
            });
        }
        rs
    };
    let log = Rc::new(RefCell::new(Vec::new()));
    let rs = rs_for(log.clone());
    let g = graph();
    let n = make(&g, &rs, "n", vec![], "A", None, NodeOpts::default());
    let u = n.subscribe(|_| {});
    replace_with(&n, &rs, "n", vec![], "B");
    u();
    let _u = n.subscribe(|_| {});
    assert_eq!(n.cache(), Some(json!("B")));
    let cp = g.checkpoint().unwrap();
    assert_eq!(
        saved(&cp, "n").factory,
        GraphCheckpointFactory::RegistryRef {
            ref_: "B".to_owned(),
            config: None
        }
    );
    let restored_log = Rc::new(RefCell::new(Vec::new()));
    let r = restore(&cp, &rs_for(restored_log.clone()));
    let _ur = nd(&r, "n").subscribe(|_| {});
    assert_eq!(*restored_log.borrow(), vec!["B"]);
    assert_eq!(nd(&r, "n").cache(), Some(json!("B")));
}

/// C-38 — "one replaced onto a dependency made after it is restored after that dependency"
/// (R-checkpoint@3).
#[test]
fn c38_a_node_replaced_onto_a_later_dependency_is_restored_after_it() {
    let (_env, rs) = fresh();
    let g = graph();
    let n = make(&g, &rs, "n", vec![], "sum", None, NodeOpts::default());
    let later = g.state_opts(json!(4), named("later"));
    replace_with(&n, &rs, "n", vec![later.erased()], "sum");
    let _u = n.subscribe(|_| {});
    assert_eq!(n.cache(), Some(json!(4)));
    let cp = g.checkpoint().unwrap();
    assert_eq!(
        cp.nodes.iter().map(|n| n.id.as_str()).collect::<Vec<_>>(),
        vec!["n", "later"]
    );
    let r = restore(&cp, &rs);
    assert_eq!(ids(&r), vec!["later", "n"]);
    assert_eq!(def_deps(&r, "n"), vec!["later"]);
    let (nl, _un) = rec(&nd(&r, "n"));
    assert_eq!(take(&nl), arrays(&[&["START", "DATA 4"]]));
    st(&r, "later").set(json!(9));
    assert_eq!(take(&nl), arrays(&[&["PENDING", "DATA 9"]]));
}

/// C-38 — "the rewired node is restored onto its lifetime's dependencies" (R-checkpoint@3).
#[test]
fn c38_the_rewired_node_is_restored_onto_its_lifetimes_dependencies() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    assert_eq!(saved(&cp, "r").deps, vec!["a".to_owned()]);
    assert_eq!(
        saved(&cp, "r").lifetime_deps,
        Some(vec!["a".to_owned(), "b".to_owned()])
    );
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    let (rl, _u) = rec(&nd(&r, "r"));
    assert_eq!(take(&rl), arrays(&[&["START", "DATA 5"]]));
    assert_eq!(env.runs("r"), 0);
    assert_eq!(deps_of(&r, "r"), vec!["a", "b"]);
    st(&r, "b").set(json!(10));
    assert_eq!(take(&rl), arrays(&[&["PENDING", "DATA 13"]]), "b drives r");
    assert_eq!(def_deps(&r, "r"), vec!["a"]);
}

/// Recipe `tick`: a source whose setup starts a timer every 10 ms that counts on in its
/// private state and sends the count, and returns a cleanup that stops it.
fn tick_recipes(env: &Env) -> Recipes {
    let rs = recipes(env);
    rs.add("tick", {
        cl!(env);
        move |_, id| {
            let (env1, id) = (env.clone(), id.to_owned());
            let env2 = env.clone();
            Built {
                f: Rc::new(move |_: &Ctx| env1.run(&id)),
                setup: Some(Setup::new(move |ctx| {
                    env2.log.borrow_mut().push("timer started".to_owned());
                    let later = ctx.defer();
                    let timer = env2.clock.start(10, Some(10), move || {
                        let n = later.state_get::<Json>().map_or(0, |v| int(&v)) + 1;
                        later.state_set(json!(n));
                        later.down(vec![jdata(json!(n))]);
                    });
                    let env3 = env2.clone();
                    graphrefly::cleanup(move |_| {
                        env3.clock.stop(timer);
                        env3.log.borrow_mut().push("timer stopped".to_owned());
                    })
                })),
            }
        }
    });
    rs
}

/// C-38 — "At its first activation the timer source's setup runs, starting one timer, and
/// its function does not run; it counts on from its saved private state."
/// (R-checkpoint@3, R-lifetime@2)
#[test]
fn c38_the_timer_sources_setup_starts_one_timer_and_it_counts_on() {
    let env = Env::default();
    let rs = tick_recipes(&env);
    let g = graph();
    let t = make(&g, &rs, "tick", vec![], "tick", None, NodeOpts::default());
    let _u = t.subscribe(|_| {});
    env.clock.advance(25);
    assert_eq!(t.cache(), Some(json!(2)));
    let cp = g.checkpoint().unwrap();
    assert_eq!(saved(&cp, "tick").private_state, Some(json!(2)));

    let env2 = Env::default();
    let r = restore(&cp, &tick_recipes(&env2));
    let (tl, _ut) = rec(&nd(&r, "tick"));
    assert_eq!(env2.log(), vec!["timer started"], "one timer");
    assert_eq!(env2.runs("tick"), 0, "its function does not run");
    assert_eq!(take(&tl), arrays(&[&["START", "DATA 2"]]));
    env2.clock.advance(10);
    assert_eq!(datas(&take(&tl)), vec!["DATA 3"]);
}

/// C-38 — "The graph captured again before anything subscribed restores to the same
/// state." (R-checkpoint@3)
#[test]
fn c38_a_restored_graph_captured_again_before_anything_subscribes_restores_the_same() {
    let c = c38_build();
    let cp = c.g.checkpoint().unwrap();
    let (_env, rs) = fresh();
    let again = restore(&cp, &rs).checkpoint().unwrap();
    assert_eq!(by_id(&again), by_id(&cp));
    let (env, rs) = fresh();
    let r = restore(&again, &rs);
    let (pl, _u) = rec(&nd(&r, "p"));
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 3", "DATA 6"]]));
    assert_eq!(env.runs("p"), 0);
    st(&r, "a").set(json!(4));
    assert_eq!(take(&pl), arrays(&[&["PENDING", "DATA 10"]]));
    let (rl, _ur) = rec(&nd(&r, "r"));
    assert_eq!(take(&rl), arrays(&[&["START", "DATA 6"]]));
    assert_eq!(deps_of(&r, "r"), vec!["a", "b"]);
}

/// C-38 — "No checkpoint carries revision or version evidence." (R-checkpoint@3)
#[test]
fn c38_no_checkpoint_carries_revision_or_version_evidence() {
    let c = c38_build();
    let json = serde_json::to_value(c.g.checkpoint().unwrap()).unwrap();
    fn walk(v: &Json, path: &str) {
        match v {
            Json::Object(map) => {
                for (k, v) in map {
                    let lower = k.to_lowercase();
                    assert!(
                        !lower.contains("revision") && !lower.contains("version"),
                        "{path}.{k}"
                    );
                    walk(v, &format!("{path}.{k}"));
                }
            }
            Json::Array(xs) => xs.iter().for_each(|x| walk(x, path)),
            _ => {}
        }
    }
    walk(&json["nodes"], "nodes");
}

/// C-38 — "A local-only node that holds a value that is not JSON is refused for the value;
/// one that holds only JSON is refused at capture as local-only." Input: "Capture a
/// local-only active computed node holding a non-JSON value, private state or ERROR, and
/// one holding only JSON." (R-checkpoint@3)
#[test]
fn c38_a_local_only_node_is_refused_for_what_is_not_json_first() {
    let g = graph();
    let n = g.node_opts::<Json, _>(vec![], |ctx| ctx.down(vec![jdata(not_json())]), named("n"));
    let _u = n.subscribe(|_| {});
    assert_eq!(
        capture_err(&g),
        "not restorable: n: its retained values are not JSON"
    );
    let g = graph();
    let n = g.node_opts::<Json, _>(
        vec![],
        |ctx| ctx.state_set(Duration::from_secs(1)),
        named("n"),
    );
    let _u = n.subscribe(|_| {});
    assert_eq!(
        capture_err(&g),
        "not restorable: n: its private state is not JSON"
    );
    let g = graph();
    let n = g.node_opts::<Json, _>(
        vec![],
        |ctx| {
            ctx.state_set(json!(1));
            ctx.down(vec![jdata(json!(1))]);
        },
        named("n"),
    );
    let _u = n.subscribe(|_| {});
    assert_eq!(capture_err(&g), local_only("n"));
}

fn holds_not_json(g: &Graph, id: &str) -> Unsub {
    let n = g.node_opts::<Json, _>(
        vec![],
        |ctx| ctx.down(vec![jdata(not_json())]),
        named(id).with_node(NodeOpts {
            recipe: Some(recipe("b", None)),
            ..NodeOpts::default()
        }),
    );
    n.subscribe(|_| {})
}

fn local(g: &Graph, id: &str) {
    g.node_opts::<Json, _>(vec![], |_| {}, named(id));
}

fn with_recipe_json(g: &Graph, id: &str, recipe: Json) {
    g.node_opts::<Json, _>(
        vec![],
        |_| {},
        named(id).with_node(NodeOpts {
            recipe: Some(recipe),
            ..NodeOpts::default()
        }),
    );
}

/// C-38 — "Capture names the first node in creation order that cannot be saved, with its
/// own reason: the local-only node where it was made before the node holding the value
/// that is not JSON, and that node, for its value, where the local-only node was made
/// after it." (R-checkpoint@3)
#[test]
fn c38_capture_names_the_first_node_in_creation_order_that_cannot_be_saved() {
    let g = graph();
    local(&g, "A");
    let _u = holds_not_json(&g, "B");
    assert_eq!(capture_err(&g), local_only("A"));
    let g = graph();
    let _u = holds_not_json(&g, "B");
    local(&g, "A");
    assert_eq!(
        capture_err(&g),
        "not restorable: B: its retained values are not JSON"
    );
}

/// C-38 — "The recipe without a reference (a reference is a non-empty string, so an empty
/// one is none) is refused at capture with the missing-recipe reason alone, no reference
/// after it; made before a local-only node it is the node named, made after one it is
/// not; with a configuration that is not JSON the node is refused for the configuration;
/// and a checkpoint in which a recipe has no reference is refused at restore, which names
/// the node." (R-checkpoint@3)
#[test]
fn c38_a_recipe_without_a_reference_is_a_missing_recipe() {
    for (what, rec_json) in [
        ("no ref", json!({})),
        ("a config alone", json!({ "config": 1 })),
        ("an empty ref", json!({ "ref": "" })),
        ("a ref that is not a string", json!({ "ref": 5 })),
    ] {
        let g = graph();
        with_recipe_json(&g, "X", rec_json.clone());
        assert_eq!(
            capture_err(&g),
            "not restorable: X: missing recipe",
            "{what}"
        );
        // Made before a local-only node it is named; made after one, it is not.
        let g = graph();
        with_recipe_json(&g, "X", rec_json.clone());
        local(&g, "A");
        assert_eq!(
            capture_err(&g),
            "not restorable: X: missing recipe",
            "{what}"
        );
        let g = graph();
        local(&g, "A");
        with_recipe_json(&g, "X", rec_json);
        assert_eq!(capture_err(&g), local_only("A"), "{what}");
    }
    // An empty reference given through the graph layer's factory meta.
    let g = graph();
    let mut opts = named("X");
    opts.restore = Some(RestoreFactoryMeta::registry_ref(""));
    g.node_opts::<Json, _>(vec![], |_| {}, opts);
    assert_eq!(capture_err(&g), "not restorable: X: missing recipe");

    // With a configuration that is not JSON: refused for the configuration.
    let g = graph();
    with_recipe_json(&g, "X", json!({ "config": not_json() }));
    assert_eq!(
        capture_err(&g),
        "not restorable: X: its recipe config is not JSON"
    );

    // A checkpoint in which a recipe has no reference is refused at restore.
    let (_env, rs) = fresh();
    let g = graph();
    make(&g, &rs, "n", vec![], "sum", None, NodeOpts::default());
    let mut cp = g.checkpoint().unwrap();
    saved_mut(&mut cp, "n").factory = GraphCheckpointFactory::RegistryRef {
        ref_: String::new(),
        config: None,
    };
    assert_eq!(
        restore_err(&cp, rs.registry()),
        "not restorable: n: missing recipe"
    );
}

/// C-38 — "Each capture names the first node in the order of the graph it is asked of:
/// with the value that is not JSON written, the original's names the replaced node, made
/// first there, for what it received, and the restored graph's names the dependency,
/// made first there, for its value." (R-checkpoint@3)
#[test]
fn c38_each_capture_names_the_first_node_in_its_own_graphs_order() {
    let rs = Recipes::default();
    // n sends only JSON, whatever it receives.
    rs.add("seen", |_, _| {
        fnb(|ctx| {
            if ctx.dep_len() > 0 && !ctx.dep(0).raw_waves().is_empty() {
                ctx.down(vec![jdata(json!("seen"))]);
            }
        })
    });
    let g = graph();
    let n = make(&g, &rs, "n", vec![], "seen", None, NodeOpts::default());
    let later = g.state_opts(json!(4), named("later"));
    replace_with(&n, &rs, "n", vec![later.erased()], "seen");
    let cp = g.checkpoint().unwrap();
    let r = restore(&cp, &rs);
    assert_eq!(ids(&g), vec!["n", "later"]);
    assert_eq!(ids(&r), vec!["later", "n"]);
    let _ug = n.subscribe(|_| {});
    let _ur = nd(&r, "n").subscribe(|_| {});
    later.set(not_json());
    st(&r, "later").set(not_json());
    assert_eq!(
        capture_err(&g),
        "not restorable: n: its received values are not JSON"
    );
    assert_eq!(
        capture_err(&r),
        "not restorable: later: its retained values are not JSON"
    );
}

/// C-38 — "in the original's order except that a dependency made after a node that was
/// replaced onto it comes before that node, as does whatever that dependency depends on,
/// and the other nodes keep their order: a, n, x, late, y is restored as a, late, n, x,
/// y, and as a, x, late, n, y where late is a node over x." and "With the node between,
/// the original's capture names x and the restored graph's names late."
/// (R-checkpoint@3)
#[test]
fn c38_restore_builds_a_late_dependency_and_what_it_depends_on_before_its_node() {
    let (_env, rs) = fresh();
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let n = make(
        &g,
        &rs,
        "n",
        vec![a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let x = g.state_opts(json!(1), named("x"));
    let late = g.state_opts(json!(4), named("late"));
    make(
        &g,
        &rs,
        "y",
        vec![a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    replace_with(&n, &rs, "n", vec![late.erased()], "sum");
    let r = restore(&g.checkpoint().unwrap(), &rs);
    assert_eq!(ids(&g), vec!["a", "n", "x", "late", "y"]);
    assert_eq!(ids(&r), vec!["a", "late", "n", "x", "y"]);

    // Where late is a node over x.
    let h = graph();
    let ha = h.state_opts(json!(1), named("a"));
    let hn = make(
        &h,
        &rs,
        "n",
        vec![ha.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let hx = h.state_opts(json!(1), named("x"));
    let hlate = make(
        &h,
        &rs,
        "late",
        vec![hx.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    make(
        &h,
        &rs,
        "y",
        vec![ha.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    replace_with(&hn, &rs, "n", vec![hlate.erased()], "sum");
    let hr = restore(&h.checkpoint().unwrap(), &rs);
    assert_eq!(ids(&hr), vec!["a", "x", "late", "n", "y"]);

    // x and late hold what is not JSON; n is not subscribed.
    x.set(not_json());
    late.set(not_json());
    st(&r, "x").set(not_json());
    st(&r, "late").set(not_json());
    assert_eq!(
        capture_err(&g),
        "not restorable: x: its retained values are not JSON"
    );
    assert_eq!(
        capture_err(&r),
        "not restorable: late: its retained values are not JSON"
    );
}

/// Recipes `work`, which records its pending work in its private state as JSON and whose
/// setup opens it again with a timer, and `lossy`, of the same shape, which keeps it
/// outside its private state. A job takes 100 ms and then sends `{"done": v}`.
fn work_recipes(env: &Env) -> Recipes {
    fn start(env: &Env, later: DeferredCtx, v: Json, in_state: bool) {
        let env2 = env.clone();
        env.clock.start(100, None, move || {
            if later.signal().is_aborted() {
                return;
            }
            if in_state {
                later.state_set(Json::Null);
            } else {
                env2.outside.borrow_mut().take();
            }
            later.down(vec![jdata(json!({ "done": v.clone() }))]);
        });
    }
    let rs = recipes(env);
    for (ref_, in_state) in [("work", true), ("lossy", false)] {
        let env = env.clone();
        rs.add(ref_, move |_, id| {
            let (env1, id) = (env.clone(), id.to_owned());
            let env2 = env.clone();
            Built {
                f: Rc::new(move |ctx: &Ctx| {
                    env1.run(&id);
                    for v in ctx.dep(0).values::<Json>() {
                        let v = (*v).clone();
                        if in_state {
                            ctx.state_set(json!({ "v": v.clone() }));
                        } else {
                            *env1.outside.borrow_mut() = Some(v.clone());
                        }
                        start(&env1, ctx.defer(), v, in_state);
                    }
                }),
                setup: Some(Setup::new(move |ctx| {
                    let pending = if in_state {
                        ctx.state_get::<Json>().and_then(|p| p.get("v").cloned())
                    } else {
                        env2.outside.borrow().clone()
                    };
                    if let Some(v) = pending {
                        start(&env2, ctx.defer(), v, in_state);
                    }
                    None
                })),
            }
        });
    }
    rs
}

/// C-38 — "The node that recorded its pending work has it opened again by its setup at
/// its first activation, without its function running on the unchanged input, and the
/// reopened timer runs its full duration before the work completes; the node that
/// recorded nothing has lost it." (R-checkpoint@3)
#[test]
fn c38_pending_work_recorded_in_private_state_is_opened_again_by_the_setup() {
    let env = Env::default();
    let rs = work_recipes(&env);
    let g = graph();
    let w = g.state_opts(json!(1), named("w"));
    let work = make(
        &g,
        &rs,
        "work",
        vec![w.erased()],
        "work",
        None,
        NodeOpts::default(),
    );
    let lossy = make(
        &g,
        &rs,
        "lossy",
        vec![w.erased()],
        "lossy",
        None,
        NodeOpts::default(),
    );
    let _u: Vec<Unsub> = vec![work.subscribe(|_| {}), lossy.subscribe(|_| {})];
    env.clock.advance(60);
    let cp = g.checkpoint().unwrap();
    assert_eq!(saved(&cp, "work").private_state, Some(json!({ "v": 1 })));

    let env2 = Env::default();
    let r = restore(&cp, &work_recipes(&env2));
    let (wl, _uw) = rec(&nd(&r, "work"));
    let (ll, _ul) = rec(&nd(&r, "lossy"));
    assert_eq!(env2.runs("work"), 0, "its function does not run");
    assert_eq!(env2.runs("lossy"), 0);
    take(&wl);
    take(&ll);
    env2.clock.advance(60);
    assert!(datas(&take(&wl)).is_empty(), "elapsed time is not kept");
    env2.clock.advance(40);
    assert_eq!(datas(&take(&wl)), vec![r#"DATA {"done":1}"#]);
    env2.clock.advance(1000);
    assert!(datas(&take(&ll)).is_empty(), "the other has lost it");
}

/// C-38 QA2 — "Saved policies govern restored behavior independently of factory
/// defaults." Input: "capture a recipe node with quiet and all manual policies, restore it
/// with a factory that supplies default construction options, and compare policies and
/// behavior." (R-checkpoint@3)
#[test]
fn c38_saved_policies_govern_restored_behavior_over_factory_defaults() {
    let rs = Recipes::default();
    rs.add("pol", |_, _| {
        fnb(|ctx| {
            ctx.down(vec![jdata(json!(view(ctx.dep(0))))]);
        })
    });
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let policies = NodeOpts {
        quiet: true,
        complete: Manual,
        error: Manual,
        invalidate: Manual,
        ..NodeOpts::default()
    };
    let n = make(&g, &rs, "n", vec![a.erased()], "pol", None, policies);
    let (gl, _ug) = rec(&n);
    let cp = g.checkpoint().unwrap();
    let r = restore(&cp, &rs);
    let rn = nd(&r, "n");
    let (rl, _ur) = rec(&rn);
    let pol = |n: &Node<Json>| {
        let d = n.definition();
        (d.quiet, d.complete, d.error, d.invalidate)
    };
    assert_eq!(pol(&rn), (true, Manual, Manual, Manual));
    assert_eq!(pol(&rn), pol(&n));
    take(&gl);
    take(&rl);
    for x in [&g, &r] {
        let a = st(x, "a");
        a.invalidate();
        a.set(json!(5));
        a.error("boom");
    }
    let (live, restored) = (take(&gl), take(&rl));
    assert!(!live.is_empty());
    assert_eq!(restored, live);
}

/// C-38 — "Missing required fields, malformed terminal tags/arity, invalid policy values,
/// duplicate ids and incomplete received records are refused before graph construction or
/// any factory side effect; explicit cold null remains valid." Input: "Starting with
/// actual captures, remove or corrupt ... Place the bad record after a valid recipe node
/// whose factory counts calls." (R-checkpoint@3)
#[test]
fn c38_malformed_checkpoints_are_refused_before_any_factory_runs() {
    let (_env, rs) = fresh();
    let calls = Rc::new(Cell::new(0));
    {
        let (calls, inner) = (calls.clone(), recipes(&Env::default()));
        rs.add("counted", move |config, id| {
            calls.set(calls.get() + 1);
            inner.build("sum", config, id)
        });
    }
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let c = make(
        &g,
        &rs,
        "c",
        vec![a.erased()],
        "counted",
        None,
        NodeOpts::default(),
    );
    let q = make(
        &g,
        &rs,
        "q",
        vec![a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let _u: Vec<Unsub> = vec![c.subscribe(|_| {}), q.subscribe(|_| {})];
    let cp = g.checkpoint().unwrap();
    calls.set(0);

    type JsonEdit = Box<dyn Fn(&mut Json)>;
    let node_edit = |id: &'static str, f: fn(&mut serde_json::Map<String, Json>)| -> JsonEdit {
        Box::new(move |cp: &mut Json| {
            for node in cp["nodes"].as_array_mut().unwrap() {
                if node["id"] == id {
                    f(node.as_object_mut().unwrap());
                }
            }
        })
    };
    let json_edits: Vec<(&str, JsonEdit)> = vec![
        (
            "q without values",
            node_edit("q", |n| drop(n.remove("values"))),
        ),
        (
            "q without terminal",
            node_edit("q", |n| drop(n.remove("terminal"))),
        ),
        (
            "q without received",
            node_edit("q", |n| drop(n.remove("received"))),
        ),
        (
            "q without private state",
            node_edit("q", |n| drop(n.remove("privateState"))),
        ),
        (
            "q without policies",
            node_edit("q", |n| drop(n.remove("policies"))),
        ),
        (
            "a without values",
            node_edit("a", |n| drop(n.remove("values"))),
        ),
        (
            "an unknown terminal tag",
            node_edit("q", |n| {
                n.insert("terminal".into(), json!({ "kind": "DONE" }));
            }),
        ),
        (
            "COMPLETE with a payload",
            node_edit("q", |n| {
                n.insert(
                    "terminal".into(),
                    json!({ "kind": "COMPLETE", "error": "x" }),
                );
            }),
        ),
        (
            "ERROR without a payload",
            node_edit("q", |n| {
                n.insert("terminal".into(), json!({ "kind": "ERROR" }));
            }),
        ),
        (
            "an invalid policy value",
            node_edit("q", |n| {
                n["policies"]["complete"] = json!("sometimes");
            }),
        ),
        (
            "a quiet flag that is not a boolean",
            node_edit("q", |n| {
                n["policies"]["quiet"] = json!("yes");
            }),
        ),
        (
            "a missing policy field",
            node_edit("q", |n| {
                n["policies"].as_object_mut().unwrap().remove("error");
            }),
        ),
    ];
    for (what, edit) in json_edits {
        let mut json = serde_json::to_value(&cp).unwrap();
        edit(&mut json);
        let refused = match serde_json::from_value::<GraphCheckpoint>(json) {
            Err(_) => true,
            Ok(bad) => restore_graph(bad, RestoreGraphOptions::new(rs.registry())).is_err(),
        };
        assert!(refused, "{what} is refused");
        assert_eq!(calls.get(), 0, "{what}: no factory ran");
    }

    type Edit = Box<dyn Fn(&mut GraphCheckpoint)>;
    let edits: Vec<(&str, Edit)> = vec![
        (
            "a duplicate id",
            Box::new(|cp| {
                let dup = saved(cp, "a").clone();
                cp.nodes.push(dup);
            }),
        ),
        (
            "incomplete received records",
            Box::new(|cp| saved_mut(cp, "q").received = Some(Vec::new())),
        ),
        (
            "a dependency cycle",
            Box::new(|cp| {
                saved_mut(cp, "q").deps = vec!["c".to_owned()];
                saved_mut(cp, "c").lifetime_deps = Some(vec!["q".to_owned()]);
            }),
        ),
    ];
    for (what, edit) in edits {
        let mut bad = cp.clone();
        edit(&mut bad);
        assert!(
            restore_graph(bad, RestoreGraphOptions::new(rs.registry())).is_err(),
            "{what} is refused"
        );
        assert_eq!(calls.get(), 0, "{what}: no factory ran");
    }

    // Explicit cold null remains valid.
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    make(
        &g,
        &rs,
        "cold",
        vec![a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let json = serde_json::to_value(g.checkpoint().unwrap()).unwrap();
    let cold = json["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["id"] == "cold")
        .unwrap();
    assert_eq!(cold["received"], Json::Null);
    assert_eq!(cold["privateState"], Json::Null);
    let cp: GraphCheckpoint = serde_json::from_value(json).unwrap();
    let r = restore(&cp, &rs);
    assert_eq!(nd(&r, "cold").status().lifecycle, Lifecycle::Inactive);
}

/// C-38 — "Restoring never recreates retain subscriptions; the host explicitly retains
/// before commands." (R-checkpoint@3, R-graph-surface)
#[test]
fn c38_restoring_never_recreates_retain_subscriptions() {
    let (_env, rs) = fresh();
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    make(
        &g,
        &rs,
        "p",
        vec![a.erased()],
        "p",
        None,
        NodeOpts::default(),
    );
    let _held = g.retain("p");
    assert_eq!(nd(&g, "p").status().lifecycle, Lifecycle::Active);
    let cp = g.checkpoint().unwrap();
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    assert_eq!(nd(&r, "p").status().lifecycle, Lifecycle::Inactive);
    st(&r, "a").set(json!(2));
    assert_eq!(env.runs("p"), 0, "nothing holds p");
    let _held = r.retain("p");
    assert_eq!(nd(&r, "p").status().lifecycle, Lifecycle::Active);
    assert_eq!(nd(&r, "p").cache(), Some(json!(3)));
}

/// C-38 — "Each restore owns its JSON data: mutations to one restored graph or its factory
/// configuration cannot change the checkpoint or another restored graph."
/// (R-checkpoint@3)
#[test]
fn c38_each_restore_owns_its_json_data() {
    let (_env, rs) = fresh();
    let g = graph();
    let a = g.state_opts(json!({ "n": 1 }), named("a"));
    let p = make(
        &g,
        &rs,
        "p",
        vec![a.erased()],
        "fwd",
        Some(json!({ "k": [1, 2] })),
        NodeOpts::default(),
    );
    let _u = p.subscribe(|_| {});
    let cp = g.checkpoint().unwrap();
    let before = cp.clone();
    let r1 = restore(&cp, &rs);
    let r2 = restore(&cp, &rs);
    let _u1 = nd(&r1, "p").subscribe(|_| {});
    st(&r1, "a").set(json!({ "n": 9 }));
    let mut def = nd(&r1, "p").definition();
    def.recipe.as_mut().unwrap()["config"]["k"] = json!("changed");
    assert_eq!(cp, before, "the checkpoint");
    assert_eq!(
        nd(&r1, "p").definition().recipe,
        Some(json!({ "ref": "fwd", "config": { "k": [1, 2] } }))
    );
    assert_eq!(st(&r2, "a").cache(), Some(json!({ "n": 1 })));
    assert_eq!(by_id(&r2.checkpoint().unwrap()), by_id(&before));
}

// ── C-50 ────────────────────────────────────────────────────────────────────

/// Recipe `inner`: sends its configuration. An operator over a whose function, given an
/// input `{"def": k, "recipe": bool}`, replaces its inner node with the definition that
/// sends k, with a recipe or without, and sends `{"replaced": k}`; with `handle`, it
/// catches a refused replace and sends "refused" instead.
fn op_fn(inner: Node<Json>, handle: bool) -> impl Fn(&Ctx) + 'static {
    move |ctx| {
        if ctx.dep(0).raw_waves().is_empty() {
            return;
        }
        let Some(v) = ctx.dep(0).value::<Json>() else {
            return;
        };
        let Some(k) = v.get("def").cloned() else {
            return;
        };
        let with = v["recipe"].as_bool().unwrap_or(false);
        let sent = k.clone();
        let f = move |ictx: &Ctx| ictx.down(vec![jdata(sent.clone())]);
        let opts = ReplaceOpts {
            recipe: with.then(|| recipe("inner", Some(k.clone()))),
            ..ReplaceOpts::default()
        };
        if handle {
            let refused = panics(|| inner.replace(vec![], f, opts));
            ctx.down(vec![jdata(if refused {
                json!("refused")
            } else {
                json!({ "replaced": k })
            })]);
        } else {
            inner.replace(vec![], f, opts);
            ctx.down(vec![jdata(json!({ "replaced": k }))]);
        }
    }
}

struct OpDesc;

impl GraphRestoreDescriptor for OpDesc {
    fn ref_(&self) -> &str {
        "op"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let opts = restored_opts(ctx.checkpoint)?;
        let config = ctx.config.cloned().unwrap_or(Json::Null);
        let deps = ctx.deps.to_vec();
        let built = opts.clone();
        Ok(RestoreNodeDefinition {
            factory: "op".to_owned(),
            kind: RestoreNodeKind::Custom(Rc::new(move |g: &Graph| {
                let inner = nd(g, config["inner"].as_str().unwrap());
                let handle = config["handle"].as_bool().unwrap();
                let deps = deps.iter().map(|d| g.find(d).unwrap().core()).collect();
                Ok(
                    g.node_opts::<Json, _>(deps, op_fn(inner, handle), built.clone())
                        .erased(),
                )
            })),
            opts,
        })
    }
}

fn c50_recipes() -> Recipes {
    let rs = recipes(&Env::default());
    rs.add("inner", |config, _| {
        let k = config.cloned().unwrap_or(Json::Null);
        fnb(move |ctx| ctx.down(vec![jdata(k.clone())]))
    });
    rs
}

fn c50_registry(rs: &Recipes) -> GraphRestoreRegistry {
    rs.registry_with(vec![GraphRestoreEntry::descriptor(OpDesc)])
}

/// One graph of C-50: state a; p over a; operator o over a with its inner o/inner; the
/// handling operator h with its inner h/inner; a sink on each computed node.
struct C50 {
    g: Graph,
    a: State<Json>,
    p: Node<Json>,
    o: Node<Json>,
    o_inner: Node<Json>,
    h: Node<Json>,
    h_inner: Node<Json>,
    pl: Rec,
    ol: Rec,
    hl: Rec,
    _keep: Vec<Unsub>,
}

fn c50_build(require: bool) -> C50 {
    let rs = c50_recipes();
    let g = graph_opts(GraphOptions {
        require_recipe: require,
        ..GraphOptions::default()
    });
    let a = g.state_opts(json!(1), named("a"));
    let p = make(
        &g,
        &rs,
        "p",
        vec![a.erased()],
        "fwd",
        None,
        NodeOpts::default(),
    );
    let mut ops = Vec::new();
    for (id, handle) in [("o", false), ("h", true)] {
        let inner_id = format!("{id}/inner");
        let inner = make(
            &g,
            &rs,
            &inner_id,
            vec![],
            "inner",
            Some(json!(0)),
            NodeOpts::default(),
        );
        let config = json!({ "inner": inner_id, "handle": handle });
        let op = g.node_opts::<Json, _>(
            vec![a.erased()],
            op_fn(inner.clone(), handle),
            named(id).with_node(NodeOpts {
                recipe: Some(recipe("op", Some(config))),
                ..NodeOpts::default()
            }),
        );
        ops.push((op, inner));
    }
    let (h, h_inner) = ops.pop().unwrap();
    let (o, o_inner) = ops.pop().unwrap();
    let (pl, up) = rec(&p);
    let (ol, uo) = rec(&o);
    let (hl, uh) = rec(&h);
    for r in [&pl, &ol, &hl] {
        take(r);
    }
    C50 {
        g,
        a,
        p,
        o,
        o_inner,
        h,
        h_inner,
        pl,
        ol,
        hl,
        _keep: vec![up, uo, uh],
    }
}

fn raw_node(g: &Graph, a: &State<Json>, id: &str) {
    g.node_opts::<Json, _>(vec![a.erased()], |_| {}, named(id));
}

/// C-50 — "The requiring graph refuses the node and the replace when they are asked for:
/// no node is created ... A state node needs no recipe." and "The other graph accepts
/// every request" (R-checkpoint@3, R-node).
#[test]
fn c50_a_requiring_graph_refuses_a_computed_node_without_a_recipe() {
    let c = c50_build(true);
    assert!(panics(|| raw_node(&c.g, &c.a, "raw")));
    assert!(c.g.find("raw").is_none(), "no node is created");
    assert!(!ids(&c.g).contains(&"raw".to_owned()));
    c.g.state_opts(json!(0), named("s"));
    assert!(c.g.find("s").is_some(), "a state node needs no recipe");

    let other = c50_build(false);
    raw_node(&other.g, &other.a, "raw");
    assert!(other.g.find("raw").is_some());
}

/// C-50 — "p keeps its instance, its values and its subscribers, whose sinks receive no
/// START. The replace with a recipe starts a new instance." and the other graph accepts
/// the replace without a recipe (R-checkpoint@3, R-node).
#[test]
fn c50_a_refused_replace_leaves_p_its_instance_and_a_replace_with_a_recipe_starts_one() {
    let rs = c50_recipes();
    let c = c50_build(true);
    let fwd = rs.build("fwd", None, "p").f;
    let f = fwd.clone();
    assert!(panics(|| c.p.replace(
        vec![c.a.erased()],
        move |ctx| f(ctx),
        ReplaceOpts::default()
    )));
    assert_eq!(c.p.definition().recipe, Some(recipe("fwd", None)));
    assert_eq!(c.p.cache(), Some(json!(1)));
    assert!(take(&c.pl).is_empty(), "no START");
    c.a.set(json!(2));
    assert_eq!(
        take(&c.pl),
        arrays(&[&["PENDING", "DATA 2"]]),
        "its subscribers"
    );

    replace_with(&c.p, &rs, "p", vec![c.a.erased()], "pass");
    assert_eq!(c.p.definition().recipe, Some(recipe("pass", None)));
    let after = take(&c.pl);
    assert_eq!(
        after.first().and_then(|a| a.first()).map(String::as_str),
        Some("START")
    );

    let other = c50_build(false);
    let f = fwd.clone();
    other.p.replace(
        vec![other.a.erased()],
        move |ctx| f(ctx),
        ReplaceOpts::default(),
    );
    assert_eq!(other.p.definition().recipe, None);
}

/// C-50 — "o's function does not handle the refusal, so it is that function's throw: o
/// ends with ERROR and its sink receives it ... The operator that handles the refusal
/// sends its value and goes on, its inner unchanged." (R-checkpoint@3, R-failure)
#[test]
fn c50_an_unhandled_refusal_ends_o_and_a_handled_one_sends_a_value() {
    let c = c50_build(true);
    c.a.set(json!({ "def": 5, "recipe": false }));
    assert_eq!(c.o.status().output, OutputStatus::Errored);
    assert!(
        take(&c.ol).iter().flatten().any(|m| m.starts_with("ERROR")),
        "o's sink receives the ERROR"
    );
    assert_eq!(
        c.o_inner.definition().recipe,
        Some(recipe("inner", Some(json!(0))))
    );
    assert_eq!(c.h.status().output, OutputStatus::Open);
    assert_eq!(datas(&take(&c.hl)), vec![r#"DATA "refused""#]);
    assert_eq!(
        c.h_inner.definition().recipe,
        Some(recipe("inner", Some(json!(0))))
    );
    let (il, _ui) = rec(&c.h_inner);
    assert_eq!(datas(&take(&il)), vec!["DATA 0"], "its inner unchanged");
    // It goes on.
    c.a.set(json!({ "def": 6, "recipe": true }));
    assert_eq!(datas(&take(&c.hl)), vec![r#"DATA {"replaced":6}"#]);

    // The other graph accepts it: o goes on, its inner replaced without a recipe.
    let other = c50_build(false);
    other.a.set(json!({ "def": 5, "recipe": false }));
    assert_eq!(other.o.status().output, OutputStatus::Open);
    assert_eq!(datas(&take(&other.ol)), vec![r#"DATA {"replaced":5}"#]);
    assert_eq!(other.o_inner.definition().recipe, None);
    assert_eq!(datas(&take(&other.hl)), vec![r#"DATA {"replaced":5}"#]);
}

/// C-50 — "given a recipe, the inner is replaced and o goes on." In a fresh pair of graphs
/// (R-checkpoint@3).
#[test]
fn c50_given_a_recipe_the_inner_is_replaced_and_o_goes_on() {
    for require in [true, false] {
        let c = c50_build(require);
        c.a.set(json!({ "def": 5, "recipe": true }));
        assert_eq!(c.o.status().output, OutputStatus::Open, "require {require}");
        assert_eq!(datas(&take(&c.ol)), vec![r#"DATA {"replaced":5}"#]);
        assert_eq!(
            c.o_inner.definition().recipe,
            Some(recipe("inner", Some(json!(5))))
        );
        let (il, _ui) = rec(&c.o_inner);
        assert_eq!(datas(&take(&il)), vec!["DATA 5"]);
        c.a.set(json!({ "def": 6, "recipe": true }));
        assert_eq!(datas(&take(&c.ol)), vec![r#"DATA {"replaced":6}"#]);
    }
}

/// C-50 — "The other graph accepts every request; its capture is refused and names the
/// first node it holds without a recipe, while a requiring graph holds none, so a capture
/// of it is never refused for one." Input: "Give the other graph the same requests.
/// Capture each graph." (R-checkpoint@3)
#[test]
fn c50_only_the_other_graphs_capture_is_refused_and_names_its_first_node_without_a_recipe() {
    let rs = c50_recipes();
    let fwd = rs.build("fwd", None, "p").f;
    let requests = |c: &C50| {
        let _ = panics(|| raw_node(&c.g, &c.a, "raw"));
        let f = fwd.clone();
        let _ = panics(|| {
            c.p.replace(
                vec![c.a.erased()],
                move |ctx| f(ctx),
                ReplaceOpts::default(),
            )
        });
        replace_with(&c.p, &rs, "p", vec![c.a.erased()], "fwd");
        c.a.set(json!({ "def": 5, "recipe": false }));
    };
    let req = c50_build(true);
    requests(&req);
    assert!(
        req.g.checkpoint().is_ok(),
        "the requiring graph is captured"
    );
    let other = c50_build(false);
    requests(&other);
    assert_eq!(ids(&other.g)[..3], ["a", "p", "o/inner"]);
    assert_eq!(capture_err(&other.g), local_only("o/inner"));
}

/// C-50 — "The graph restored with the requirement refuses the node without a recipe as
/// the original does; the one restored without it accepts it." (R-checkpoint@3)
#[test]
fn c50_a_restore_takes_the_requirement_from_its_host() {
    let c = c50_build(true);
    c.a.set(json!({ "def": 5, "recipe": false }));
    let cp = c.g.checkpoint().unwrap();
    let rs = c50_recipes();
    let required = restore_with(
        &cp,
        c50_registry(&rs),
        GraphOptions {
            require_recipe: true,
            ..GraphOptions::default()
        },
    );
    let ra = st(&required, "a");
    assert!(panics(|| raw_node(&required, &ra, "raw")));
    assert!(required.find("raw").is_none());
    let ordinary = restore_with(&cp, c50_registry(&rs), GraphOptions::default());
    let oa = st(&ordinary, "a");
    raw_node(&ordinary, &oa, "raw");
    assert!(ordinary.find("raw").is_some());
}

/// C-50 — "The recipe with an unknown reference is accepted, since the kernel only checks
/// that a recipe was given, and fails only at restore; the recipe without a reference is
/// accepted too, and its capture is refused as a missing recipe." Each in a requiring
/// graph of its own (R-checkpoint@3).
#[test]
fn c50_an_unknown_reference_fails_at_restore_and_no_reference_at_capture() {
    let rs = c50_recipes();
    let requiring = || {
        graph_opts(GraphOptions {
            require_recipe: true,
            ..GraphOptions::default()
        })
    };
    let g = requiring();
    let a = g.state_opts(json!(1), named("a"));
    g.node_opts::<Json, _>(
        vec![a.erased()],
        |_| {},
        named("n").with_node(NodeOpts {
            recipe: Some(recipe("nowhere", None)),
            ..NodeOpts::default()
        }),
    );
    let cp = g.checkpoint().expect("accepted and captured");
    assert_eq!(
        restore_err(&cp, c50_registry(&rs)),
        "not restorable: n: missing recipe nowhere"
    );

    let g = requiring();
    let a = g.state_opts(json!(1), named("a"));
    g.node_opts::<Json, _>(
        vec![a.erased()],
        |_| {},
        named("n").with_node(NodeOpts {
            recipe: Some(json!({ "config": 1 })),
            ..NodeOpts::default()
        }),
    );
    assert!(g.find("n").is_some(), "accepted");
    assert_eq!(capture_err(&g), "not restorable: n: missing recipe");
}

// ── C-51 ────────────────────────────────────────────────────────────────────

struct C51Desc {
    ev: Rc<RefCell<Vec<String>>>,
}

/// Builds X (on t, with extra ex) or Y (on u, with extra ey) in `g`. At its dependency's
/// first value its function writes twice to the log and rewires itself to add its extra
/// state; a run that sees the extra state records it.
fn c51_node(
    g: &Graph,
    id: &str,
    input: &str,
    extra: &str,
    ev: &Rc<RefCell<Vec<String>>>,
    opts: GraphNodeOpts,
) -> Core {
    let log = st(g, "log");
    let input_core = g.find(input).unwrap().core();
    let extra_core = g.find(extra).unwrap().core();
    let (tag, extra_id, ev) = (id.to_owned(), extra.to_owned(), ev.clone());
    let deps = vec![input_core.clone()];
    g.node_opts::<Json, _>(
        deps,
        move |ctx| {
            if ctx.dep_len() > 1 && !ctx.dep(1).raw_waves().is_empty() {
                ev.borrow_mut()
                    .push(format!("{} sees {extra_id}", tag.to_uppercase()));
            }
            if ctx.dep(0).has() && ctx.state_get::<Json>().is_none() {
                ctx.state_set(json!(true));
                log.set(json!(format!("{tag}1")));
                log.set(json!(format!("{tag}2")));
                ctx.rewire(vec![input_core.clone(), extra_core.clone()]);
            }
            if !ctx.dep(0).raw_waves().is_empty() {
                if let Some(v) = ctx.dep(0).value::<Json>() {
                    ctx.down(vec![jdata((*v).clone())]);
                }
            }
        },
        opts,
    )
    .erased()
}

impl GraphRestoreDescriptor for C51Desc {
    fn ref_(&self) -> &str {
        "c51"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let opts = restored_opts(ctx.checkpoint)?;
        let (id, input) = (ctx.id.to_owned(), ctx.deps[0].clone());
        let extra = ctx.config.unwrap()["extra"].as_str().unwrap().to_owned();
        let (ev, built) = (self.ev.clone(), opts.clone());
        Ok(RestoreNodeDefinition {
            factory: "c51".to_owned(),
            kind: RestoreNodeKind::Custom(Rc::new(move |g: &Graph| {
                Ok(c51_node(g, &id, &input, &extra, &ev, built.clone()))
            })),
            opts,
        })
    }
}

fn c51_original(ev: &Rc<RefCell<Vec<String>>>) -> Graph {
    let g = graph();
    g.state_empty_opts::<Json>(named("t"));
    g.state_empty_opts::<Json>(named("u"));
    g.state_empty_opts::<Json>(named("log"));
    g.state_opts(json!(100), named("ex"));
    g.state_opts(json!(200), named("ey"));
    for (id, input, extra) in [("x", "t", "ex"), ("y", "u", "ey")] {
        let opts = named(id).with_node(NodeOpts {
            recipe: Some(recipe("c51", Some(json!({ "extra": extra })))),
            ..NodeOpts::default()
        });
        c51_node(&g, id, input, extra, ev, opts);
    }
    g
}

/// Subscribes the log's recorder and X's and Y's sinks, writes, and gives the events.
fn c51_run(g: &Graph, ev: &Rc<RefCell<Vec<String>>>, y_first: bool, batched: bool) -> Vec<String> {
    let ev2 = ev.clone();
    let mut subs: Vec<Unsub> = vec![nd(g, "log").subscribe(move |msgs: &[Message<AnyValue>]| {
        for m in msgs {
            if let Message::Data(v) = m {
                if let Some(Json::String(s)) = v.downcast_ref::<Json>() {
                    ev2.borrow_mut().push(format!("log {s}"));
                }
            }
        }
    })];
    let order = if y_first { ["y", "x"] } else { ["x", "y"] };
    for id in order {
        subs.push(nd(g, id).subscribe(|_| {}));
    }
    let (t, u) = (st(g, "t"), st(g, "u"));
    if batched {
        g.batch(|| -> Result<(), ()> {
            u.set(json!(1));
            t.set(json!(1));
            Ok(())
        })
        .unwrap();
    } else {
        t.set(json!(1));
        u.set(json!(1));
    }
    for s in subs {
        s();
    }
    std::mem::take(&mut *ev.borrow_mut())
}

/// C-51 — "The restored graph gives what the original gives, whichever sink is subscribed
/// first." Input: "Capture the first graph before any write, restore it, subscribe the
/// sinks in either order and write." (R-request-order@7, R-checkpoint@3)
#[test]
fn c51_the_restored_graph_gives_what_the_original_gives() {
    const ORDER: [&str; 6] = [
        "log x1",
        "log x2",
        "X sees ex",
        "log y1",
        "log y2",
        "Y sees ey",
    ];
    for y_first in [false, true] {
        for batched in [true, false] {
            let ev = Rc::new(RefCell::new(Vec::new()));
            let g = c51_original(&ev);
            let cp = g.checkpoint().expect("captured before any write");
            let live = c51_run(&g, &ev, y_first, batched);
            assert_eq!(
                live, ORDER,
                "original: y first {y_first}, batched {batched}"
            );
            let rev = Rc::new(RefCell::new(Vec::new()));
            let r = restore_with(
                &cp,
                restore_registry([
                    GraphRestoreEntry::descriptor(StateRestoreDescriptor),
                    GraphRestoreEntry::descriptor(C51Desc { ev: rev.clone() }),
                ]),
                GraphOptions::default(),
            );
            let restored = c51_run(&r, &rev, y_first, batched);
            assert_eq!(
                restored, live,
                "restored: y first {y_first}, batched {batched}"
            );
        }
    }
}

// ── C-52 ────────────────────────────────────────────────────────────────────

/// Recipes `counting` (Z: keeps in private state which inputs completed, drops its count
/// of an input it is told was replaced, sends what it counts and what it was told, and
/// completes once it counts both) and `seeing` (records how it sees its inputs).
fn c52_recipes(env: &Env) -> Recipes {
    let rs = recipes(env);
    rs.add("counting", {
        cl!(env);
        move |_, id| {
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.run(&id);
                env.keep(&id, ctx);
                env.seen
                    .borrow_mut()
                    .push(ctx.deps().map(view).collect::<Vec<_>>().join(" | "));
                let n = ctx.dep_len();
                let mut prev: Vec<bool> = ctx
                    .state_get::<Json>()
                    .and_then(|s| {
                        s.as_array()
                            .map(|a| a.iter().map(|b| b == &json!(true)).collect())
                    })
                    .unwrap_or_default();
                prev.resize(n, false);
                let done: Vec<bool> = ctx
                    .deps()
                    .zip(prev)
                    .map(|(d, was)| {
                        (was && !d.replaced())
                            || matches!(d.terminal(), Some(DepTerminal::Complete))
                    })
                    .collect();
                let bits = |xs: &mut dyn Iterator<Item = bool>| {
                    xs.map(|b| if b { '1' } else { '0' }).collect::<String>()
                };
                let told = bits(&mut ctx.deps().map(|d| d.replaced()));
                let counted = bits(&mut done.iter().copied());
                ctx.state_set(json!(done));
                ctx.down(vec![jdata(json!(format!(
                    "done={counted} replaced={told}"
                )))]);
                if done.iter().all(|d| *d) {
                    ctx.down(vec![Message::Complete]);
                }
            })
        }
    });
    rs.add("seeing", {
        cl!(env);
        move |_, _| {
            let env = env.clone();
            fnb(move |ctx| {
                env.log.borrow_mut().push(view(ctx.dep(0)));
            })
        }
    });
    rs
}

struct C52 {
    g: Graph,
    env: Env,
    rs: Recipes,
    sa: State<Json>,
    full: State<Json>,
    empty: State<Json>,
    b: State<Json>,
    a: Node<Json>,
    z: Node<Json>,
    zl: Rec,
    _uz: Unsub,
}

fn c52_build() -> C52 {
    let env = Env::default();
    let rs = c52_recipes(&env);
    let g = graph();
    let sa = g.state_opts(json!(1), named("sa"));
    let full = g.state_opts(json!(2), named("full"));
    let empty = g.state_empty_opts::<Json>(named("empty"));
    let b = g.state_opts(json!(0), named("b"));
    let a = make(
        &g,
        &rs,
        "a",
        vec![sa.erased()],
        "pass",
        None,
        NodeOpts::default(),
    );
    let z = make(
        &g,
        &rs,
        "z",
        vec![a.erased(), b.erased()],
        "counting",
        None,
        NodeOpts {
            complete: Manual,
            ..NodeOpts::default()
        },
    );
    let (zl, uz) = rec(&z);
    assert_eq!(
        take(&zl),
        arrays(&[&["START", r#"DATA "done=00 replaced=00""#]])
    );
    env.seen();
    C52 {
        g,
        env,
        rs,
        sa,
        full,
        empty,
        b,
        a,
        z,
        zl,
        _uz: uz,
    }
}

impl C52 {
    fn replace_a(&self, onto: &State<Json>) {
        replace_with(&self.a, &self.rs, "a", vec![onto.erased()], "pass");
    }
}

fn pend(s: &str) -> Vec<String> {
    vec!["PENDING".to_owned(), format!("DATA \"{s}\"")]
}

/// C-52 — "After sa's COMPLETE Z counts a. The replace over empty does not run Z; the
/// first write of b runs it, told that a was replaced and b not, and it no longer counts
/// a; the second write tells it of nothing; b's COMPLETE leaves Z open, since a's new
/// instance has not completed." (R-subscription@5, R-invocation@4)
#[test]
fn c52_z_is_told_once_that_a_was_replaced() {
    let c = c52_build();
    c.sa.complete();
    assert_eq!(take(&c.zl), vec![pend("done=10 replaced=00")]);
    let runs = c.env.runs("z");
    c.replace_a(&c.empty);
    assert_eq!(c.env.runs("z"), runs, "the replace does not run Z");
    assert!(datas(&take(&c.zl)).is_empty());
    c.b.set(json!(1));
    assert_eq!(take(&c.zl), vec![pend("done=00 replaced=10")]);
    c.b.set(json!(2));
    assert_eq!(take(&c.zl), vec![pend("done=00 replaced=00")]);
    c.b.complete();
    assert_eq!(take(&c.zl), vec![pend("done=01 replaced=00")]);
    assert_eq!(c.z.status().output, OutputStatus::Open);
}

/// C-52 — "The replace over full runs Z at once on the new instance's snapshot, told of
/// the replacement, and the write of b after it tells it of nothing."
/// (R-subscription@5, R-invocation@4)
#[test]
fn c52_a_replace_over_full_runs_z_at_once() {
    let c = c52_build();
    c.sa.complete();
    take(&c.zl);
    c.env.seen();
    c.replace_a(&c.full);
    assert_eq!(take(&c.zl), vec![pend("done=00 replaced=10")]);
    assert_eq!(
        c.env.seen(),
        vec!["a values=[2] has=true inv=false end=- replaced=true | b values=[] has=true inv=false end=- replaced=false"]
    );
    c.b.set(json!(1));
    assert_eq!(take(&c.zl), vec![pend("done=00 replaced=00")]);
}

/// C-52 — "Replaced twice, Z is told once; the dependent created after the replaces sees
/// an input that holds nothing and has no terminal and is not told."
/// (R-subscription@5, R-invocation@4)
#[test]
fn c52_replaced_twice_z_is_told_once() {
    let c = c52_build();
    c.sa.complete();
    take(&c.zl);
    c.replace_a(&c.empty);
    c.replace_a(&c.empty);
    let w = make(
        &c.g,
        &c.rs,
        "w",
        vec![c.a.erased(), c.b.erased()],
        "seeing",
        None,
        NodeOpts::default(),
    );
    let _uw = w.subscribe(|_| {});
    c.b.set(json!(1));
    assert_eq!(take(&c.zl), vec![pend("done=00 replaced=10")]);
    let seen = c.env.log();
    assert!(!seen.is_empty(), "w ran");
    for s in seen {
        assert_eq!(s, "a values=[] has=false inv=false end=- replaced=false");
    }
}

/// C-52 — "The rewire's run, which the added state's snapshot brings, is told for a at
/// its new place and not for the added state, and the next run is told of nothing."
/// (R-subscription@5, R-invocation@4, R-request-order@7)
#[test]
fn c52_the_rewires_run_is_told_for_a_at_its_new_place() {
    let c = c52_build();
    let third = c.g.state_opts(json!(7), named("c"));
    c.replace_a(&c.empty);
    take(&c.zl);
    c.env.ctx("z").rewire(vec![third.erased(), c.a.erased()]);
    assert_eq!(take(&c.zl), vec![pend("done=00 replaced=01")]);
    third.set(json!(8));
    assert_eq!(take(&c.zl), vec![pend("done=00 replaced=00")]);
}

/// C-52 — "The checkpoint taken before Z's next run restores a Z whose function runs once
/// at its first activation, with no array and no terminal from a, told that a was
/// replaced; the write of b after it tells it of nothing and b's COMPLETE leaves Z open."
/// (R-checkpoint@3)
#[test]
fn c52_a_checkpoint_before_zs_next_run_restores_a_z_that_is_told() {
    let c = c52_build();
    c.sa.complete();
    c.replace_a(&c.empty);
    let cp = c.g.checkpoint().unwrap();
    assert!(saved(&cp, "z").received.as_ref().unwrap()[0].replaced);
    let env = Env::default();
    let r = restore(&cp, &c52_recipes(&env));
    let (zl, _u) = rec(&nd(&r, "z"));
    assert_eq!(env.runs("z"), 1);
    assert_eq!(
        take(&zl),
        arrays(&[&["START", r#"DATA "done=00 replaced=10""#]])
    );
    assert_eq!(
        env.seen(),
        vec!["a values=[] has=false inv=false end=- replaced=true | b values=[] has=true inv=false end=- replaced=false"]
    );
    st(&r, "b").set(json!(10));
    assert_eq!(take(&zl), vec![pend("done=00 replaced=00")]);
    st(&r, "b").complete();
    assert_eq!(take(&zl), vec![pend("done=01 replaced=00")]);
    assert_eq!(nd(&r, "z").status().output, OutputStatus::Open);
}

/// C-52 — "The checkpoint of the restored graph taken before anything subscribes restores
/// the same." (R-checkpoint@3)
#[test]
fn c52_a_capture_of_the_restored_graph_before_anything_subscribes_restores_the_same() {
    let c = c52_build();
    c.sa.complete();
    c.replace_a(&c.empty);
    let cp = c.g.checkpoint().unwrap();
    let again = restore(&cp, &c52_recipes(&Env::default()))
        .checkpoint()
        .unwrap();
    let env = Env::default();
    let r = restore(&again, &c52_recipes(&env));
    let (zl, _u) = rec(&nd(&r, "z"));
    assert_eq!(env.runs("z"), 1);
    assert_eq!(
        take(&zl),
        arrays(&[&["START", r#"DATA "done=00 replaced=10""#]])
    );
}

/// C-52 — "The checkpoint taken after Z was told restores a Z that keeps its saved value
/// and is not told." (R-checkpoint@3)
#[test]
fn c52_a_checkpoint_after_z_was_told_restores_a_z_that_is_not_told() {
    let c = c52_build();
    c.sa.complete();
    c.replace_a(&c.empty);
    c.b.set(json!(1));
    assert_eq!(take(&c.zl).last().unwrap(), &pend("done=00 replaced=10"));
    let cp = c.g.checkpoint().unwrap();
    let env = Env::default();
    let r = restore(&cp, &c52_recipes(&env));
    let (zl, _u) = rec(&nd(&r, "z"));
    assert_eq!(env.runs("z"), 0);
    assert_eq!(
        take(&zl),
        arrays(&[&["START", r#"DATA "done=00 replaced=10""#]])
    );
}

// ── C-53 ────────────────────────────────────────────────────────────────────

/// C-53 — "The restored X is described over [a, a] after its first activation, holds its
/// saved value without running, and a's next value arrives at both places; its declared
/// list is still [a, b]." Input: "let X, built with a recipe over [a, b], rewire to
/// [a, a]; capture, restore, subscribe and set a." (R-checkpoint@3, R-request-order@7)
#[test]
fn c53_a_rewired_repeated_dependency_is_restored_on_both_places() {
    let env = Env::default();
    let rs = recipes(&env);
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let b = g.state_opts(json!(10), named("b"));
    let x = make(
        &g,
        &rs,
        "x",
        vec![a.erased(), b.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let _u = x.subscribe(|_| {});
    env.ctx("x").rewire(vec![a.erased(), a.erased()]);
    assert_eq!(x.cache(), Some(json!(2)));
    let cp = g.checkpoint().unwrap();

    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    let (xl, _ux) = rec(&nd(&r, "x"));
    assert_eq!(take(&xl), arrays(&[&["START", "DATA 2"]]));
    assert_eq!(env.runs("x"), 0);
    assert_eq!(deps_of(&r, "x"), vec!["a", "a"]);
    st(&r, "a").set(json!(3));
    assert_eq!(
        env.seen(),
        vec!["a values=[3] has=true inv=false end=- replaced=false | a values=[3] has=true inv=false end=- replaced=false"]
    );
    assert_eq!(take(&xl), arrays(&[&["PENDING", "DATA 6"]]));
    assert_eq!(def_deps(&r, "x"), vec!["a", "b"]);
}

/// C-53 — "The restored node that declares [a, a] is replaced onto [a, b] whether or not
/// it was activated first, and a checkpoint of it then declares [a, b]."
/// (R-checkpoint@3, R-request-order@7)
#[test]
fn c53_a_restored_node_declaring_a_a_is_replaced_onto_a_b() {
    let (_env, rs) = fresh();
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    g.state_opts(json!(10), named("b"));
    let n = make(
        &g,
        &rs,
        "n",
        vec![a.erased(), a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let _u = n.subscribe(|_| {});
    let cp = g.checkpoint().unwrap();
    assert_eq!(saved(&cp, "n").deps, vec!["a", "a"]);
    for activate_first in [true, false] {
        let (_env, rs) = fresh();
        let r = restore(&cp, &rs);
        let rn = nd(&r, "n");
        let (nl, _un) = if activate_first {
            let (l, u) = rec(&rn);
            assert_eq!(take(&l), arrays(&[&["START", "DATA 2"]]));
            (Some(l), Some(u))
        } else {
            (None, None)
        };
        let (ra, rb) = (st(&r, "a"), st(&r, "b"));
        replace_with(&rn, &rs, "n", vec![ra.erased(), rb.erased()], "sum");
        assert_eq!(
            def_deps(&r, "n"),
            vec!["a", "b"],
            "activated first {activate_first}"
        );
        if let Some(l) = &nl {
            assert_eq!(datas(&take(l)), vec!["DATA 11"]);
        }
        assert_eq!(saved(&r.checkpoint().unwrap(), "n").deps, vec!["a", "b"]);
    }
}

// ── C-54 ────────────────────────────────────────────────────────────────────

/// a; X and Y built with `sum` over [a], each with a sink; X then rewires itself to [Y].
fn c54_original() -> (Graph, Recipes, Vec<Unsub>) {
    let env = Env::default();
    let rs = recipes(&env);
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let x = make(
        &g,
        &rs,
        "x",
        vec![a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let y = make(
        &g,
        &rs,
        "y",
        vec![a.erased()],
        "sum",
        None,
        NodeOpts::default(),
    );
    let keep = vec![x.subscribe(|_| {}), y.subscribe(|_| {})];
    env.ctx("x").rewire(vec![y.erased()]);
    assert_eq!(deps_of(&g, "x"), vec!["y"]);
    (g, rs, keep)
}

/// C-54 — "The live graph refuses the replace: Y would depend on itself through X. The
/// restored graph refuses it too, although X is still described over [a] until its first
/// activation; Y keeps its dependencies, X's first activation starts on [Y] with its saved
/// value, the write of a reaches X through Y, and what is captured then restores."
/// (R-request-order@7, R-checkpoint@3)
#[test]
fn c54_a_restored_graph_refuses_a_replace_that_closes_a_cycle_through_a_seed() {
    let (g, rs, _keep) = c54_original();
    let x = nd(&g, "x");
    let y = nd(&g, "y");
    assert!(panics(|| replace_with(
        &y,
        &rs,
        "y",
        vec![x.erased()],
        "sum"
    )));
    assert_eq!(def_deps(&g, "y"), vec!["a"]);
    let cp = g.checkpoint().unwrap();
    assert_eq!(saved(&cp, "x").lifetime_deps, Some(vec!["y".to_owned()]));

    let (_env, rs) = fresh();
    let r = restore(&cp, &rs);
    assert_eq!(deps_of(&r, "x"), vec!["a"]);
    let (rx, ry) = (nd(&r, "x"), nd(&r, "y"));
    assert!(panics(|| replace_with(
        &ry,
        &rs,
        "y",
        vec![rx.erased()],
        "sum"
    )));
    assert_eq!(def_deps(&r, "y"), vec!["a"]);
    assert_eq!(deps_of(&r, "y"), vec!["a"]);
    let (xl, _ux) = rec(&rx);
    assert_eq!(take(&xl), arrays(&[&["START", "DATA 1"]]));
    assert_eq!(deps_of(&r, "x"), vec!["y"]);
    st(&r, "a").set(json!(5));
    assert_eq!(take(&xl), arrays(&[&["PENDING", "DATA 5"]]));
    let again = r.checkpoint().expect("captured then");
    restore(&again, &rs);
}

/// C-54 — "Y's rewire onto X is refused in the same way, Y keeps its dependencies and the
/// write of a reaches it." (R-request-order@7, R-checkpoint@3)
#[test]
fn c54_a_restored_graph_refuses_a_rewire_that_closes_a_cycle_through_a_seed() {
    let (g, _rs, _keep) = c54_original();
    let cp = g.checkpoint().unwrap();
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    let (yl, _uy) = rec(&nd(&r, "y"));
    st(&r, "a").set(json!(2));
    assert_eq!(env.runs("y"), 1, "y runs");
    take(&yl);
    let rx = nd(&r, "x");
    assert!(panics(|| env.ctx("y").rewire(vec![rx.erased()])));
    assert_eq!(deps_of(&r, "y"), vec!["a"]);
    st(&r, "a").set(json!(3));
    assert_eq!(take(&yl), arrays(&[&["PENDING", "DATA 3"]]));
}

/// C-54 — "After the replace of X itself, whose new instance holds no seed, the replace of
/// Y onto [X] is accepted." (R-request-order@7, R-checkpoint@3)
#[test]
fn c54_after_x_is_replaced_the_replace_of_y_onto_x_is_accepted() {
    let (g, _rs, _keep) = c54_original();
    let cp = g.checkpoint().unwrap();
    let (_env, rs) = fresh();
    let r = restore(&cp, &rs);
    let (rx, ry, ra) = (nd(&r, "x"), nd(&r, "y"), st(&r, "a"));
    replace_with(&rx, &rs, "x", vec![ra.erased()], "sum");
    assert!(!panics(|| replace_with(
        &ry,
        &rs,
        "y",
        vec![rx.erased()],
        "sum"
    )));
    assert_eq!(def_deps(&r, "y"), vec!["x"]);
}

// ── C-55 ────────────────────────────────────────────────────────────────────

/// Recipe `plus`: reads k from its configuration when it builds the function, which sends
/// its first dependency's value plus k.
fn c55_recipes(env: &Env) -> Recipes {
    let rs = recipes(env);
    rs.add("plus", {
        cl!(env);
        move |config, id| {
            let k = config.map_or(0, |c| int(&c["k"]));
            let (env, id) = (env.clone(), id.to_owned());
            fnb(move |ctx| {
                env.keep(&id, ctx);
                if let Some(v) = ctx.dep(0).value::<Json>() {
                    ctx.down(vec![jdata(json!(int(&v) + k))]);
                }
            })
        }
    });
    rs
}

/// C-55 — "P's definition, the topology description and the checkpoint keep the list and
/// the recipe as they were given, nested data included ... The replace and the rewire take
/// the list and the recipe as they were when they were asked for ... The live P goes on
/// with the k it was built with, the checkpoint holds that k, and the restored P sends
/// what the live one sends." The checkpoint clauses (R-node@4, R-checkpoint@3).
#[test]
fn c55_the_checkpoint_keeps_the_list_and_recipe_as_given() {
    let env = Env::default();
    let rs = c55_recipes(&env);
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let b = g.state_opts(json!(2), named("b"));
    let c = g.state_opts(json!(3), named("c"));
    let mut config = json!({ "k": 5, "nested": [1, 2] });
    let given = config.clone();
    let mut list = vec![a.erased()];
    let built = rs.build("plus", Some(&config), "p");
    let f = built.f;
    let p = g.node_opts::<Json, _>(
        list.clone(),
        move |ctx| f(ctx),
        named("p").with_node(NodeOpts {
            recipe: Some(recipe("plus", Some(config.clone()))),
            ..NodeOpts::default()
        }),
    );
    let (pl, _up) = rec(&p);
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 6"]]));
    // The host changes the list and configuration it gave, and what it read.
    list.push(b.erased());
    config["k"] = json!(9);
    config["nested"].as_array_mut().unwrap().push(json!(3));
    let mut def = p.definition();
    def.deps.push(b.erased());
    def.recipe.as_mut().unwrap()["config"]["k"] = json!(9);
    def.recipe.as_mut().unwrap()["config"]["nested"] = json!([]);
    let cp = g.checkpoint().unwrap();
    assert_eq!(saved(&cp, "p").deps, vec!["a"]);
    assert_eq!(
        saved(&cp, "p").factory,
        GraphCheckpointFactory::RegistryRef {
            ref_: "plus".to_owned(),
            config: Some(given.clone())
        },
        "nested data included"
    );
    b.set(json!(20));
    assert!(take(&pl).is_empty(), "b's write does not reach P");

    // The rewire and the replace, asked for in one batch body and changed before it
    // returns.
    let mut r2 = json!({ "k": 100, "nested": [] });
    let r2_given = r2.clone();
    g.batch(|| -> Result<(), ()> {
        let mut asked = vec![a.erased(), b.erased()];
        env.ctx("p").rewire(asked.clone());
        asked.push(c.erased());
        let mut replace_list = vec![a.erased(), c.erased()];
        let built = rs.build("plus", Some(&r2), "p");
        let f = built.f;
        p.replace(
            replace_list.clone(),
            move |ctx| f(ctx),
            ReplaceOpts {
                recipe: Some(recipe("plus", Some(r2.clone()))),
                ..ReplaceOpts::default()
            },
        );
        replace_list.push(b.erased());
        r2["k"] = json!(0);
        Ok(())
    })
    .unwrap();
    // The host changes k through its object and through a read.
    r2["k"] = json!(1);
    let mut def = p.definition();
    def.recipe.as_mut().unwrap()["config"]["k"] = json!(2);
    take(&pl);
    a.set(json!(4));
    assert_eq!(
        datas(&take(&pl)),
        vec!["DATA 104"],
        "the k it was built with"
    );
    let cp = g.checkpoint().unwrap();
    assert_eq!(saved(&cp, "p").deps, vec!["a", "c"]);
    assert_eq!(
        saved(&cp, "p").factory,
        GraphCheckpointFactory::RegistryRef {
            ref_: "plus".to_owned(),
            config: Some(r2_given)
        },
        "the checkpoint holds that k"
    );
    let r = restore(&cp, &c55_recipes(&Env::default()));
    let (rl, _ur) = rec(&nd(&r, "p"));
    take(&rl);
    st(&r, "a").set(json!(7));
    a.set(json!(7));
    assert_eq!(datas(&take(&rl)), vec!["DATA 107"]);
    assert_eq!(datas(&take(&pl)), vec!["DATA 107"], "as the live one");
}

// ── C-57 ────────────────────────────────────────────────────────────────────

/// a holding 1; U a running total of a; T a running total of U's values; a sink on T.
fn c57_build() -> (Graph, Rec, Unsub) {
    let (_env, rs) = fresh();
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let u = make(
        &g,
        &rs,
        "u",
        vec![a.erased()],
        "scan",
        None,
        NodeOpts::default(),
    );
    let t = make(
        &g,
        &rs,
        "t",
        vec![u.erased()],
        "scan",
        None,
        NodeOpts::default(),
    );
    let (tl, ut) = rec(&t);
    assert_eq!(take(&tl), arrays(&[&["START", "DATA 1"]]));
    (g, tl, ut)
}

/// C-57 — "Live, T receives U's second 1 as an occurrence and sends 2, then 8."
/// (R-checkpoint@3, R-subscription@5)
#[test]
fn c57_live_t_counts_us_second_1_as_an_occurrence() {
    let (g, tl, _u) = c57_build();
    st(&g, "a").set(json!(0));
    assert_eq!(take(&tl), arrays(&[&["PENDING", "DATA 2"]]));
    st(&g, "a").set(json!(5));
    assert_eq!(take(&tl), arrays(&[&["PENDING", "DATA 8"]]));
}

/// C-57 — "Restored and written first, U runs at its first activation and holds 1, which
/// is what T had received, so T does not run and its sink gets the saved 1; the write of
/// 5 gives 7." (R-checkpoint@3)
#[test]
fn c57_restored_and_written_first_t_does_not_see_the_equal_value() {
    let (g, _tl, _u) = c57_build();
    let cp = g.checkpoint().unwrap();
    let (env, rs) = fresh();
    let r = restore(&cp, &rs);
    st(&r, "a").set(json!(0));
    let (tl, _ut) = rec(&nd(&r, "t"));
    assert_eq!(env.runs("u"), 1, "U runs at its first activation");
    assert_eq!(nd(&r, "u").cache(), Some(json!(1)));
    assert_eq!(env.runs("t"), 0, "T does not run");
    assert_eq!(take(&tl), arrays(&[&["START", "DATA 1"]]));
    st(&r, "a").set(json!(5));
    assert_eq!(take(&tl), arrays(&[&["PENDING", "DATA 7"]]));
}

/// C-57 — "Restored and subscribed first, T sends 2 and then 8, as the live graph does."
/// (R-checkpoint@3)
#[test]
fn c57_restored_and_subscribed_first_t_gives_what_the_live_graph_gives() {
    let (g, _tl, _u) = c57_build();
    let cp = g.checkpoint().unwrap();
    let (_env, rs) = fresh();
    let r = restore(&cp, &rs);
    let (tl, _ut) = rec(&nd(&r, "t"));
    assert_eq!(take(&tl), arrays(&[&["START", "DATA 1"]]));
    st(&r, "a").set(json!(0));
    assert_eq!(take(&tl), arrays(&[&["PENDING", "DATA 2"]]));
    st(&r, "a").set(json!(5));
    assert_eq!(take(&tl), arrays(&[&["PENDING", "DATA 8"]]));
}

/// graphrefly-rs:D23 — a checkpoint saves a JSON ERROR payload as it is, and the restore
/// gives the same payload back.
#[test]
fn a_json_error_payload_round_trips_through_a_checkpoint() {
    let payload = json!({ "code": 7, "why": [null, 1.5, "x"] });
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    a.error(payload.clone());
    let cp = g.checkpoint().unwrap();
    let saved = cp.nodes.iter().find(|n| n.id == "a").unwrap();
    assert_eq!(
        saved.terminal,
        GraphCheckpointTerminal::Error {
            error: payload.clone()
        }
    );
    let (_env, rs) = fresh();
    let r = restore(&cp, &rs);
    let got: Rc<RefCell<Vec<graphrefly::ErrorPayload>>> = Rc::default();
    let sink = got.clone();
    let _u = nd(&r, "a").subscribe(move |msgs: &[Message<AnyValue>]| {
        for m in msgs {
            if let Message::Error(e) = m {
                sink.borrow_mut().push(e.clone());
            }
        }
    });
    assert_eq!(*got.borrow(), [graphrefly::ErrorPayload::Json(payload)]);
}
