//! R-checkpoint@6: what capture gives of a graph whose every recipe is how its instance was built is
//! restored. Every public function that builds a node with a recipe has a case here, cold (nothing
//! subscribed) and live (every node subscribed, then written to).
//!
//! Compared, the same in every package: the restore succeeds, and the restored graph's capture equals
//! the first one, each node's record in full and the creation order too. Where a replace moved a
//! dependency behind its dependent, restore builds it first (R-checkpoint), so there the records are
//! compared by id. Not compared: a recipe's `config` of null, which a checkpoint read back from JSON
//! does not keep; a test below marks that as known to fail. A callback's recipe is its host's.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::mem::ManuallyDrop;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use graphrefly::checkpoint::{
    MapJsonRestoreDescriptor, OperatorRestoreDescriptor, ReactiveIndexDeltaRestoreDescriptor,
    ReactiveIndexSnapshotRestoreDescriptor, ReactiveListDeltaRestoreDescriptor,
    ReactiveListSnapshotRestoreDescriptor, ReactiveLogDeltaRestoreDescriptor,
    ReactiveLogSnapshotRestoreDescriptor, ReactiveMapDeltaRestoreDescriptor,
    ReactiveMapSnapshotRestoreDescriptor, StateRestoreDescriptor,
};
use graphrefly::environment::EnvironmentDrivers;
use graphrefly::graph::topology;
use graphrefly::modules::demand::HolderRestoreDescriptor;
use graphrefly::modules::restart::OwnerRestoreDescriptor;
use graphrefly::time::{audit_time, buffer_time, debounce, delay, throttle, timeout};
use graphrefly::{
    buffer, buffer_count, catch_error, concat, concat_map, default_restore_registry,
    distinct_until_changed, empty, exhaust_map, filter, first, from_iter, from_timer, graph_opts,
    history, interval, last, latest_async, map, merge, merge_map, merge_map_with_options, never,
    of, pairwise, pausable, pause, pullable, race, reactive_index, reactive_list, reactive_log,
    reactive_map, reduce, repeat, restartable, restore_graph, restored_opts, retry, sample, scan,
    skip, switch_map, take, take_until, take_while, tap, throw_error, timer, valve,
    with_latest_from, zip, Core, Ctx, DriverCancel, Graph, GraphCheckpointFactory, GraphNodeOpts,
    GraphOptions, GraphRestoreDefinition, GraphRestoreDescriptor, GraphRestoreEntry,
    GraphRestoreError, GraphRestoreRegistry, GraphRestoreResult, HistoryOpts, IndexRow,
    LocalAsyncDriver, MergeMapOptions, Message, Node, Operator, PausableOpts, PullableOpts,
    ReactiveIndexOptions, ReactiveListOptions, ReactiveLogOptions, ReactiveMapOptions, RepeatOpts,
    ReplaceOpts, RestartableOpts, RestoreDefineCtx, RestoreFactoryMeta, RestoreGraphOptions,
    RestoreNodeDefinition, RestoreNodeKind, RetryOpts, Setup, State, Values,
};
use serde_json::{json, Value};

/// A local async driver that fires nothing.
struct Stopped;

impl LocalAsyncDriver for Stopped {
    fn sleep(&self, _: Duration, _: Box<dyn FnOnce()>) -> DriverCancel {
        Box::new(|| {})
    }
    fn interval(&self, _: Duration, _: Rc<dyn Fn()>) -> DriverCancel {
        Box::new(|| {})
    }
    fn spawn_local(&self, _: Pin<Box<dyn Future<Output = ()> + 'static>>) -> DriverCancel {
        Box::new(|| {})
    }
}

fn stopped() -> GraphOptions {
    GraphOptions {
        environment: EnvironmentDrivers::new().with_local_async(Rc::new(Stopped)),
        ..GraphOptions::default()
    }
}

/// What a host recipe builds: the factory's name, the function and the setup.
type Built = (&'static str, RestoreNodeKind, Option<Setup>);

/// A recipe the host registers under `ref_`.
struct Host {
    ref_: String,
    build: Rc<dyn Fn() -> Built>,
}

impl GraphRestoreDescriptor for Host {
    fn ref_(&self) -> &str {
        &self.ref_
    }
    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let (factory, kind, setup) = (self.build)();
        let mut opts = restored_opts(ctx.checkpoint)?;
        opts.node.setup = setup;
        Ok(RestoreNodeDefinition {
            factory: factory.to_owned(),
            kind,
            opts,
        })
    }
}

thread_local! {
    /// The graph a case is building, for a callback that gives one of its nodes. It is never
    /// dropped: a graph dropped as its thread ends finds the package's own thread locals gone.
    static CURRENT: RefCell<Option<ManuallyDrop<Graph>>> = const { RefCell::new(None) };
}

fn find(g: &Graph, id: &str) -> Node<Value> {
    let node = g.find(id).unwrap_or_else(|| panic!("{id} is built"));
    node.as_node()
}

fn state(g: &Graph, id: &str) -> State<Value> {
    g.find(id).and_then(|n| n.as_state()).expect("a state")
}

fn to_b() -> Node<Value> {
    CURRENT.with(|g| find(g.borrow().as_ref().expect("a graph"), "b"))
}

type Act = Rc<dyn Fn(&Graph)>;

struct Case {
    name: String,
    build: Act,
    /// Whether it has recipes of the host's, which the default registry does not hold.
    hosted: bool,
    /// What a live graph does besides the writes to `a` and `b`.
    drive: Option<Act>,
}

#[derive(Default)]
struct Suite {
    cases: Vec<Case>,
    hosts: BTreeMap<String, Rc<dyn Fn() -> Built>>,
}

/// `a`, or `a` and `b`, or nothing.
fn inputs(g: &Graph, deps: usize) -> Vec<Core> {
    ["a", "b"][..deps]
        .iter()
        .map(|id| find(g, id).erased())
        .collect()
}

impl Suite {
    fn case(&mut self, name: impl Into<String>, build: impl Fn(&Graph) + 'static) {
        self.cases.push(Case {
            name: name.into(),
            build: Rc::new(build),
            hosted: false,
            drive: None,
        });
    }

    fn hosted_case(&mut self, name: &str, build: impl Fn(&Graph) + 'static) {
        self.case(name, build);
        self.cases.last_mut().expect("a case").hosted = true;
    }

    fn driven(&mut self, drive: impl Fn(&Graph) + 'static) {
        self.cases.last_mut().expect("a case").drive = Some(Rc::new(drive));
    }

    fn host(&mut self, ref_: &str, build: impl Fn() -> Built + 'static) {
        self.hosts.insert(ref_.to_owned(), Rc::new(build));
    }

    /// An operator with its own recipe, named `op`, over its first `deps` inputs.
    fn op<T: 'static>(&mut self, name: &str, op: impl Fn() -> Operator<T> + 'static, deps: usize) {
        self.case(name, move |g| {
            g.init_node(op(), inputs(g, deps), GraphNodeOpts::named("op"));
        });
    }

    /// An operator over a callback, its recipe the host's `name`, built at the id `id` over `a`.
    fn callback<T: 'static>(
        &mut self,
        name: &str,
        id: &'static str,
        op: impl Fn() -> Operator<T> + 'static,
    ) {
        let op = Rc::new(op);
        let restored = op.clone();
        self.host(name, move || {
            let op = restored();
            (
                op.factory,
                RestoreNodeKind::NodeJson(op.body),
                op.opts.setup,
            )
        });
        let recipe = name.to_owned();
        self.hosted_case(name, move |g| {
            let mut opts = GraphNodeOpts::named(id);
            opts.restore = Some(RestoreFactoryMeta::registry_ref(recipe.as_str()));
            g.init_node(op(), inputs(g, 1), opts);
        });
    }
}

fn host_opts(id: &str, ref_: &str) -> GraphNodeOpts {
    let mut opts = GraphNodeOpts::named(id);
    opts.restore = Some(RestoreFactoryMeta::registry_ref(ref_));
    opts
}

fn no(_: &Value) -> Value {
    panic!("no")
}

/// One of the four collections, named `name` and not empty.
fn collection(g: &Graph, kind: &str, name: &str) {
    match kind {
        "reactive_list" => {
            let list = reactive_list(g, vec![json!(1)], ReactiveListOptions::named(name));
            list.append(json!(2));
        }
        "reactive_log" => {
            let mut opts = ReactiveLogOptions::named(name);
            opts.max_size = Some(2);
            let log = reactive_log(g, vec![json!(1), json!(2)], opts);
            log.append(json!(3));
        }
        "reactive_map" => {
            let map = reactive_map(
                g,
                vec![("k".to_owned(), json!(1))],
                ReactiveMapOptions::named(name),
            );
            map.set("j".to_owned(), json!(2));
        }
        "reactive_index" => {
            let rows = vec![IndexRow {
                primary: 7_i64,
                secondary: 1_i64,
                value: json!(2),
            }];
            let index = reactive_index(g, rows, ReactiveIndexOptions::named(name));
            index.upsert(8, 2, json!(3));
        }
        other => panic!("no collection {other}"),
    }
}

const COLLECTIONS: [&str; 4] = [
    "reactive_list",
    "reactive_log",
    "reactive_map",
    "reactive_index",
];

/// Replaces `id` by a pairwise over `deps`, as the operator builds it.
fn replace_by_pairwise(g: &Graph, id: &str, deps: Vec<Core>) {
    let own = g.init_node(
        pairwise::<Value>(),
        inputs(g, 1),
        GraphNodeOpts::named("own"),
    );
    let own = own.definition();
    let function = own.function.expect("pairwise has a function");
    find(g, id).replace(
        deps,
        move |ctx| function(ctx),
        ReplaceOpts {
            setup: own.setup,
            recipe: own.recipe,
        },
    );
}

fn suite() -> Suite {
    let mut s = Suite::default();
    s.case("state", |g| {
        g.state_opts(json!({ "x": 1 }), GraphNodeOpts::named("s"));
        g.state_empty_opts::<Value>(GraphNodeOpts::named("unset"));
    });

    let one = |ctx: &Ctx| ctx.down(vec![Message::Data(Rc::new(json!(1)))]);
    let plus = |values: &Values<'_>| Some(json!(values.value::<Value>(0)?.as_i64()? + 1));
    s.host("one", move || {
        ("producer", RestoreNodeKind::NodeJson(Rc::new(one)), None)
    });
    s.host("plus", move || {
        ("derived", RestoreNodeKind::Derived(Rc::new(plus)), None)
    });
    s.hosted_case("producer and derived", move |g| {
        g.producer_opts::<Value, _>(one, host_opts("p", "one"));
        g.derived_opts::<Value, _>(inputs(g, 1), plus, host_opts("d", "plus"));
    });
    s.hosted_case("map, from its named function", |g| {
        let mut opts = GraphNodeOpts::named("op");
        opts.restore =
            Some(RestoreFactoryMeta::registry_ref("map").with_config(json!({ "fn": "same" })));
        g.init_node(map(Value::clone), inputs(g, 1), opts);
    });

    s.callback("host map", "op", || map(Value::clone));
    s.callback("filter", "op", || filter(|_: &Value| true));
    s.callback("tap", "op", || tap(|_: &Value| {}));
    s.callback("scan", "op", || {
        scan(
            |acc: Value, v: &Value| json!(acc.as_i64().unwrap() + v.as_i64().unwrap()),
            json!(0),
        )
    });
    s.callback("reduce", "op", || {
        reduce(
            |acc: Value, v: &Value| json!(acc.as_i64().unwrap() + v.as_i64().unwrap()),
            json!(0),
        )
    });
    s.callback("take_while", "op", || take_while(|_: &Value| true));
    s.callback("first with a predicate", "op", || {
        first::<Value>(Some(Box::new(|_| false)))
    });
    s.callback("last with a predicate", "op", || {
        last::<Value>(Some(Box::new(|_| true)))
    });
    s.callback("distinct_until_changed with its own equality", "op", || {
        distinct_until_changed::<Value>(Some(Box::new(|a, b| a == b)))
    });
    s.callback("switch_map", "op", || switch_map(|_: &Value| to_b()));
    s.callback("switch_map, its name a path", "x/inner0/y", || {
        switch_map(|_: &Value| to_b())
    });
    s.callback("switch_map, its name two lines", "x\ny", || {
        switch_map(|_: &Value| to_b())
    });
    s.callback("switch_map, its name empty", "", || {
        switch_map(|_: &Value| to_b())
    });
    s.callback("merge_map", "op", || merge_map(|_: &Value| to_b()));
    s.callback("merge_map, bounded", "op", || {
        merge_map_with_options(|_: &Value| to_b(), MergeMapOptions { capacity: Some(1) })
    });
    s.callback("concat_map", "op", || concat_map(|_: &Value| to_b()));
    s.callback("exhaust_map", "op", || exhaust_map(|_: &Value| to_b()));
    s.callback("catch_error", "op", || catch_error(|_| to_b()));
    s.host("fail", || {
        let op = map(no);
        (op.factory, RestoreNodeKind::NodeJson(op.body), None)
    });
    s.hosted_case("catch_error, switched", |g| {
        let bad = g.init_node(map(no), inputs(g, 1), host_opts("bad", "fail"));
        g.init_node(
            catch_error(|_| to_b()),
            vec![bad.erased()],
            host_opts("op", "catch_error"),
        );
    });
    s.callback("latest_async", "op", || {
        latest_async(|v: &Value, _| {
            let v = v.clone();
            async move { Ok::<_, Value>(v) }
        })
    });

    s.op(
        "distinct_until_changed",
        || distinct_until_changed::<Value>(None),
        1,
    );
    s.op("take", || take::<Value>(9), 1);
    s.op("take, ended", || take::<Value>(2), 1);
    s.op("skip", || skip::<Value>(1), 1);
    s.op("first", || first::<Value>(None), 1);
    s.op("last", || last::<Value>(None), 1);
    s.op("pairwise", pairwise::<Value>, 1);
    s.op("merge", merge::<Value>, 2);
    s.op("valve", valve::<Value>, 2);
    s.op("with_latest_from", with_latest_from::<Value>, 2);
    s.op("zip", zip::<Value>, 2);
    s.op("concat", concat::<Value>, 2);
    s.op("concat, at its second source", concat::<Value>, 2);
    s.driven(|g| state(g, "a").complete());
    s.op("race", race::<Value>, 2);
    s.op("sample", sample::<Value>, 2);
    s.op("buffer", buffer::<Value>, 2);
    s.op("buffer_count", || buffer_count::<Value>(3), 1);
    s.case("take_until", |g| {
        let stop = g.state_empty_opts::<Value>(GraphNodeOpts::named("stop"));
        let deps = vec![find(g, "a").erased(), stop.erased()];
        g.init_node(take_until::<Value>(), deps, GraphNodeOpts::named("op"));
    });
    s.case("pause", |g| {
        let locks = g.state_opts(json!(["l"]), GraphNodeOpts::named("locks"));
        let deps = vec![find(g, "a").erased(), locks.erased()];
        g.init_node(pause::<Value>(), deps, GraphNodeOpts::named("op"));
    });
    s.op("debounce", || debounce::<Value>(5), 1);
    s.op("throttle", || throttle::<Value>(5), 1);
    s.op("audit_time", || audit_time::<Value>(5), 1);
    s.op("delay", || delay::<Value>(5), 1);
    s.op("buffer_time", || buffer_time::<Value>(5), 1);
    s.op("timeout", || timeout::<Value>(5), 1);
    s.op("of", || of(json!(1)), 0);
    s.op("from_iter", || from_iter(vec![json!(1), json!(2)]), 0);
    s.op("empty", empty::<Value>, 0);
    s.op("never", never::<Value>, 0);
    s.op("throw_error", || throw_error::<Value>(json!("no")), 0);
    s.op("timer", || timer(5), 0);
    s.op("from_timer", || from_timer(5), 0);
    s.op("interval", || interval(5), 0);

    s.case("pausable", |g| {
        pausable(g, &find(g, "a"), PausableOpts::named("op"));
    });
    s.case("pausable, its locks held", |g| {
        pausable(g, &find(g, "a"), PausableOpts::named("op"));
    });
    s.driven(|g| {
        graphrefly::pausable_of::<Value>(g, "op").pause(Some("l"));
    });
    s.case("history", |g| {
        history(g, &find(g, "a"), 2, HistoryOpts::named("op"));
    });
    s.host("serve", || {
        (
            "serve",
            RestoreNodeKind::NodeJson(Rc::new(|_: &Ctx| {})),
            None,
        )
    });
    s.hosted_case("pullable", |g| {
        let _ = pullable::<Value, Value>(
            g,
            &find(g, "a"),
            |_, _| {},
            PullableOpts {
                name: Some("op".into()),
                recipe: Some(json!({ "ref": "serve" })),
            },
        );
    });
    s.hosted_case("restartable", |g| {
        let mut opts = RestartableOpts::new(inputs(g, 1), |_: &Ctx| {});
        opts.recipe = Some(json!({ "ref": "serve" }));
        opts.name = Some("op".into());
        restartable::<Value>(g, opts);
    });
    s.case("retry", |g| {
        let mut opts = RetryOpts::new(pairwise::<Value>(), inputs(g, 1));
        opts.name = Some("op".into());
        retry(g, opts);
    });
    s.hosted_case("retry, waiting", |g| {
        let mut opts = RetryOpts::new(map(no), inputs(g, 1));
        opts.name = Some("op".into());
        opts.max_attempts = 9;
        opts.initial_ms = 1000.0;
        opts.recipe = Some(RestoreFactoryMeta::registry_ref("fail"));
        retry(g, opts);
    });
    s.case("repeat", |g| {
        let mut opts = RepeatOpts::new(take::<Value>(1), inputs(g, 1), 2);
        opts.name = Some("op".into());
        repeat(g, opts);
    });

    for kind in COLLECTIONS {
        for name in ["c", "c/d", "", "c\nd"] {
            s.case(format!("{kind} named {name:?}"), move |g| {
                collection(g, kind, name)
            });
        }
        s.case(format!("{kind}, its snapshot replaced"), move |g| {
            collection(g, kind, "c");
            replace_by_pairwise(g, "c/snapshot", inputs(g, 1));
        });
        s.driven(|g| state(g, "a").set(json!(5)));
    }
    s.case("a mounted graph", |g| {
        let child = graph_opts(stopped());
        let x = child.state_opts(json!(1), GraphNodeOpts::named("s"));
        child.init_node(
            pairwise::<Value>(),
            vec![x.erased()],
            GraphNodeOpts::named("op"),
        );
        topology::mount(g, child, "m");
    });
    s
}

impl Suite {
    /// The default registry, or for a graph with the host's recipes one that holds them and the
    /// built-in ones such a graph has beside them.
    fn registry(&self, hosted: bool) -> GraphRestoreRegistry {
        if !hosted {
            return default_restore_registry();
        }
        let hosts = self.hosts.iter().map(|(ref_, build)| {
            GraphRestoreEntry::descriptor(Host {
                ref_: ref_.clone(),
                build: build.clone(),
            })
        });
        GraphRestoreRegistry::new(hosts.chain([
            GraphRestoreEntry::descriptor(StateRestoreDescriptor),
            GraphRestoreEntry::descriptor(MapJsonRestoreDescriptor),
            GraphRestoreEntry::definition(GraphRestoreDefinition::json("same", |v| Ok(v.clone()))),
            GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("pairwise")),
            GraphRestoreEntry::descriptor(HolderRestoreDescriptor),
            GraphRestoreEntry::descriptor(OwnerRestoreDescriptor),
        ]))
    }

    fn build(&self, case: &Case, live: bool) -> Graph {
        let g = graph_opts(stopped());
        CURRENT.with(|current| *current.borrow_mut() = Some(ManuallyDrop::new(g.clone())));
        g.state_opts(json!(1), GraphNodeOpts::named("a"));
        g.state_opts(json!(2), GraphNodeOpts::named("b"));
        (case.build)(&g);
        if live {
            for node in g.describe() {
                if let Some(node) = g.find(&node.id) {
                    std::mem::forget(node.as_node::<Value>().subscribe(|_| {}));
                }
            }
            state(&g, "a").set(json!(3));
            state(&g, "b").set(json!(4));
            if let Some(drive) = &case.drive {
                drive(&g);
            }
        }
        g
    }
}

/// Capture, restore, capture again; gives both captures as JSON.
fn round_trip(g: &Graph, registry: GraphRestoreRegistry) -> Result<(Value, Value), String> {
    let captured = g.checkpoint().map_err(|e| format!("capture: {e}"))?;
    let first = serde_json::to_value(&captured).expect("JSON");
    let saved = serde_json::from_value(first.clone()).expect("a checkpoint");
    let mut options = RestoreGraphOptions::new(registry);
    options.graph = stopped();
    let restored = catch_unwind(AssertUnwindSafe(|| restore_graph(saved, options)))
        .map_err(|_| "restore: panicked".to_owned())?
        .map_err(|e| format!("restore: {e}"))?;
    let second = restored
        .checkpoint()
        .map_err(|e| format!("second capture: {e}"))?;
    Ok((first, serde_json::to_value(&second).expect("JSON")))
}

fn by_id(checkpoint: &Value) -> BTreeMap<String, Value> {
    let nodes = checkpoint["nodes"].as_array().expect("nodes");
    nodes
        .iter()
        .map(|n| (n["id"].as_str().expect("an id").to_owned(), n.clone()))
        .collect()
}

/// What a capture is compared by: all of it, with a recipe's null config set aside.
fn compared(mut checkpoint: Value) -> Value {
    for node in checkpoint["nodes"].as_array_mut().expect("nodes") {
        let factory = node["factory"].as_object_mut().expect("a factory");
        factory.retain(|key, value| key != "config" || !value.is_null());
    }
    checkpoint
}

/// Every case that does not come back as it was, with what is wrong.
fn failing(live: bool) -> Vec<String> {
    let suite = suite();
    let mut failures = Vec::new();
    for case in &suite.cases {
        let g = suite.build(case, live);
        match round_trip(&g, suite.registry(case.hosted)) {
            Err(e) => failures.push(format!("{}: {e}", case.name)),
            Ok((first, second)) => {
                let (first, second) = (compared(first), compared(second));
                if first != second {
                    failures.push(format!("{}:\n{first}\n{second}", case.name));
                }
            }
        }
    }
    failures
}

#[test]
fn every_build_function_cold() {
    assert_eq!(failing(false), Vec::<String>::new());
}

#[test]
fn every_build_function_live() {
    assert_eq!(failing(true), Vec::<String>::new());
}

/// The recipes `default_restore_registry` holds.
const BUILT_IN: [&str; 49] = [
    "state",
    "map",
    "of",
    "fromIter",
    "empty",
    "never",
    "throwError",
    "timer",
    "fromTimer",
    "interval",
    "take",
    "skip",
    "first",
    "last",
    "distinctUntilChanged",
    "pairwise",
    "merge",
    "valve",
    "pause",
    "withLatestFrom",
    "zip",
    "concat",
    "race",
    "sample",
    "takeUntil",
    "buffer",
    "bufferCount",
    "debounce",
    "throttle",
    "auditTime",
    "delay",
    "bufferTime",
    "timeout",
    "reactiveList.delta",
    "reactiveList.snapshot",
    "reactiveList.snapshotRequest",
    "reactiveLog.delta",
    "reactiveLog.snapshot",
    "reactiveLog.snapshotRequest",
    "reactiveMap.delta",
    "reactiveMap.snapshot",
    "reactiveMap.snapshotRequest",
    "reactiveIndex.delta",
    "reactiveIndex.snapshot",
    "reactiveIndex.snapshotRequest",
    "pause.pausable",
    "history",
    "demand.holder",
    "restart.owner",
];

#[test]
fn every_built_in_recipe_is_in_a_case() {
    let suite = suite();
    let mut built = BTreeSet::new();
    for case in &suite.cases {
        let captured = suite.build(case, false).checkpoint().expect("captured");
        for node in captured.nodes {
            let GraphCheckpointFactory::RegistryRef { ref_, .. } = node.factory;
            built.insert(ref_);
        }
    }
    let missing: Vec<_> = BUILT_IN.iter().filter(|r| !built.contains(**r)).collect();
    assert!(missing.is_empty(), "{missing:?}");
}

/// A pausable's recipe holds no config; a checkpoint that holds it as null, as one written before
/// did, is restored the same.
#[test]
fn a_pausables_recipe_is_captured_again() {
    let g = graph_opts(stopped());
    let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
    pausable(&g, &a, PausableOpts::named("op"));
    let (first, second) = round_trip(&g, default_restore_registry()).expect("restored");
    assert_eq!(second, first);

    let mut before = first.clone();
    let nodes = before["nodes"].as_array_mut().expect("nodes");
    let op = nodes.iter_mut().find(|n| n["id"] == "op").expect("op");
    op["factory"]["config"] = Value::Null;
    assert_ne!(before, first);
    let mut options = RestoreGraphOptions::new(default_restore_registry());
    options.graph = stopped();
    let saved = serde_json::from_value(before).expect("a checkpoint");
    let restored = restore_graph(saved, options).expect("restored");
    let again = restored.checkpoint().expect("captured");
    assert_eq!(serde_json::to_value(&again).expect("JSON"), first);
}

/// A collection `c` and, made before it, a node `x` replaced onto `over`, such as a member of it.
fn over_a_collections_member(kind: &str, over: &str) -> Graph {
    let g = graph_opts(stopped());
    g.state_opts(json!(1), GraphNodeOpts::named("a"));
    g.init_node(
        pairwise::<Value>(),
        inputs(&g, 1),
        GraphNodeOpts::named("x"),
    );
    collection(&g, kind, "c");
    replace_by_pairwise(&g, "x", vec![find(&g, over).erased()]);
    g
}

fn replaced_onto(kind: &str, member: &str, live: bool) -> Result<(Value, Value), String> {
    let g = over_a_collections_member(kind, member);
    if live {
        std::mem::forget(find(&g, "x").subscribe(|_| {}));
    }
    round_trip(&g, default_restore_registry())
}

#[test]
fn a_node_replaced_onto_a_collections_member_made_after_it() {
    let mut failures = Vec::new();
    for kind in COLLECTIONS {
        for member in ["c/delta", "c/snapshot", "c/snapshotRequest"] {
            for live in [false, true] {
                if live && member == "c/delta" {
                    continue; // It received changes, which are no JSON: capture refuses it.
                }
                match replaced_onto(kind, member, live) {
                    Ok((first, second)) if by_id(&second) == by_id(&first) => {}
                    other => failures.push(format!("{kind} {member}, live {live}: {other:?}")),
                }
            }
        }
    }
    assert_eq!(failures, Vec::<String>::new());
}

/// The request is built just before the node over it, and its collection in its own turn.
#[test]
fn a_request_another_node_is_over_is_built_in_its_turn() {
    let (_, second) = replaced_onto("reactive_list", "c/snapshotRequest", false).unwrap();
    let nodes = second["nodes"].as_array().expect("nodes");
    let ids: Vec<_> = nodes.iter().map(|n| n["id"].as_str()).collect();
    let order = [
        "a",
        "c/snapshotRequest",
        "x",
        "c/delta",
        "c/snapshot",
        "own",
    ];
    assert_eq!(ids, order.map(Some));
}

#[test]
fn a_request_without_its_collection_is_refused() {
    let g = graph_opts(stopped());
    collection(&g, "reactive_list", "c");
    let first = serde_json::to_value(g.checkpoint().expect("captured")).expect("JSON");
    let nodes = first["nodes"].as_array().expect("nodes");
    let request = nodes.iter().find(|n| n["id"] == "c/snapshotRequest");
    let request = request.expect("the request").clone();
    let mut delta = request.clone();
    delta["id"] = json!("c/delta");
    delta["name"] = json!("c/delta");
    delta["factory"]["ref"] = json!("state");
    for nodes in [vec![request.clone()], vec![delta, request]] {
        let mut edited = first.clone();
        edited["nodes"] = json!(nodes);
        let saved = serde_json::from_value(edited).expect("a checkpoint");
        let options = RestoreGraphOptions::new(default_restore_registry());
        let refused = restore_graph(saved, options).err().expect("refused");
        let reason = "'c/snapshotRequest' was not restored with its collection";
        assert!(refused.to_string().ends_with(reason), "{refused}");
    }
}

/// A recipe of the host's that builds or looks up the node itself: given the graph, the node's id and
/// the collection's saved items.
struct HostBuilt(&'static str, fn(&Graph, &str, Vec<Value>) -> Option<Core>);

impl GraphRestoreDescriptor for HostBuilt {
    fn ref_(&self) -> &str {
        self.0
    }
    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let (id, build) = (ctx.id.to_owned(), self.1);
        let saved = ctx.checkpoint.private_state.clone();
        let items = saved.and_then(|items| items.as_array().cloned());
        Ok(RestoreNodeDefinition {
            factory: self.0.to_owned(),
            kind: RestoreNodeKind::Custom(Rc::new(move |g: &Graph| {
                let built = build(g, &id, items.clone().unwrap_or_default());
                built.ok_or_else(|| GraphRestoreError::new(format!("the host has no {id}")))
            })),
            opts: restored_opts(ctx.checkpoint)?,
        })
    }
}

fn looked_up(g: &Graph, id: &str, _: Vec<Value>) -> Option<Core> {
    Some(g.find(id)?.core())
}

fn public_recipes(kind: &str) -> [GraphRestoreEntry; 2] {
    use GraphRestoreEntry as Entry;
    match kind {
        "reactive_list" => [
            Entry::descriptor(ReactiveListDeltaRestoreDescriptor),
            Entry::descriptor(ReactiveListSnapshotRestoreDescriptor),
        ],
        "reactive_log" => [
            Entry::descriptor(ReactiveLogDeltaRestoreDescriptor),
            Entry::descriptor(ReactiveLogSnapshotRestoreDescriptor),
        ],
        "reactive_map" => [
            Entry::descriptor(ReactiveMapDeltaRestoreDescriptor),
            Entry::descriptor(ReactiveMapSnapshotRestoreDescriptor),
        ],
        "reactive_index" => [
            Entry::descriptor(ReactiveIndexDeltaRestoreDescriptor),
            Entry::descriptor(ReactiveIndexSnapshotRestoreDescriptor),
        ],
        other => panic!("no collection {other}"),
    }
}

/// The request's recipe is not public, so a host with its own registry looks the request up.
#[test]
fn a_hosts_registry_of_the_public_recipes_looks_the_request_up() {
    let requests = [
        "reactiveList.snapshotRequest",
        "reactiveLog.snapshotRequest",
        "reactiveMap.snapshotRequest",
        "reactiveIndex.snapshotRequest",
    ];
    for (kind, request) in COLLECTIONS.into_iter().zip(requests) {
        let g = graph_opts(stopped());
        collection(&g, kind, "c");
        let mut entries = vec![
            GraphRestoreEntry::descriptor(StateRestoreDescriptor),
            GraphRestoreEntry::descriptor(HostBuilt(request, looked_up)),
        ];
        entries.extend(public_recipes(kind));
        let (first, second) = round_trip(&g, GraphRestoreRegistry::new(entries))
            .unwrap_or_else(|e| panic!("{kind}: {e}"));
        assert_eq!(second, first, "{kind}");
    }
}

/// The host's recipe of the delta builds the whole list; the others find their nodes. A node made
/// before the list and replaced onto its request has the request built first.
#[test]
fn a_hosts_delta_recipe_builds_the_list_beside_the_public_snapshot_recipe() {
    let whole = |g: &Graph, id: &str, items: Vec<Value>| {
        let name = id.strip_suffix("/delta")?;
        let list = reactive_list(g, items, ReactiveListOptions::named(name));
        Some(list.delta.erased())
    };
    for over in ["a", "c/delta", "c/snapshotRequest", "c/snapshot"] {
        let g = over_a_collections_member("reactive_list", over);
        let registry = GraphRestoreRegistry::new([
            GraphRestoreEntry::descriptor(StateRestoreDescriptor),
            GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("pairwise")),
            GraphRestoreEntry::descriptor(HostBuilt("reactiveList.delta", whole)),
            GraphRestoreEntry::descriptor(HostBuilt("reactiveList.snapshotRequest", looked_up)),
            GraphRestoreEntry::descriptor(ReactiveListSnapshotRestoreDescriptor),
        ]);
        let (first, second) = round_trip(&g, registry).unwrap_or_else(|e| panic!("{over}: {e}"));
        assert_eq!(by_id(&second), by_id(&first), "{over}");
    }
}

/// A lookup before the node's turn builds no snapshot where the checkpoint has another definition.
#[test]
fn a_replaced_snapshot_looked_up_before_its_turn_is_not_the_lists() {
    let early = |g: &Graph, id: &str, items: Vec<Value>| {
        assert!(g.find("c/snapshot").is_none());
        looked_up(g, id, items)
    };
    let g = graph_opts(stopped());
    g.state_opts(json!(1), GraphNodeOpts::named("a"));
    collection(&g, "reactive_list", "c");
    replace_by_pairwise(&g, "c/snapshot", inputs(&g, 1));
    let mut entries = vec![
        GraphRestoreEntry::descriptor(StateRestoreDescriptor),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("pairwise")),
        GraphRestoreEntry::descriptor(HostBuilt("reactiveList.snapshotRequest", early)),
    ];
    entries.extend(public_recipes("reactive_list"));
    let (first, second) = round_trip(&g, GraphRestoreRegistry::new(entries)).expect("restored");
    assert_eq!(second, first);
}

#[test]
fn a_chain_deeper_than_the_call_stack_each_dependency_made_after_its_dependent() {
    const DEPTH: usize = 12_000;
    let g = graph_opts(stopped());
    g.state_opts(json!(1), GraphNodeOpts::named("a"));
    let nodes: Vec<Node<Value>> = (0..DEPTH)
        .map(|i| {
            let opts = GraphNodeOpts::named(format!("n{i}"));
            g.init_node(distinct_until_changed::<Value>(None), inputs(&g, 1), opts)
        })
        .collect();
    for pair in nodes.windows(2) {
        let own = pair[0].definition();
        let function = own.function.expect("distinct_until_changed has a function");
        pair[0].replace(
            vec![pair[1].erased()],
            move |ctx| function(ctx),
            ReplaceOpts {
                setup: own.setup,
                recipe: own.recipe,
            },
        );
    }
    let (first, second) = round_trip(&g, default_restore_registry()).expect("restored");
    assert_eq!(first["nodes"].as_array().expect("nodes").len(), DEPTH + 1);
    assert_eq!(by_id(&second), by_id(&first));
}
