//! C-61, R-checkpoint@4 (graphrefly:D836): a restore refuses a node over dependencies
//! building it would not give it, such as a number it does not take or one twice.
//!
//! Every such refusal gives one reason, the same in every package (graphrefly:D836):
//! `checkpoint::UNBUILT_DEPENDENCIES`. The built-in operators and derived were checked
//! since graphrefly-rs:D29 (3) and D31; these are the module nodes (pause.pausable, history, demand.holder), the restart
//! owner's inner and restart state, a concat whose one dependency is not its first
//! source, a state, a source and a JSON map. Each node's saved dependencies are edited,
//! one edit per restore, as a checkpoint edited by hand would have them.

use std::cell::RefCell;
use std::rc::Rc;

use graphrefly::checkpoint::{
    restored_opts, GraphRestoreDefinition, GraphRestoreDescriptor, GraphRestoreEntry,
    GraphRestoreRegistry, GraphRestoreResult, MapJsonRestoreDescriptor, OperatorRestoreDescriptor,
    RestoreDefineCtx, RestoreNodeDefinition, RestoreNodeKind, StateRestoreDescriptor,
    UNBUILT_DEPENDENCIES,
};
use graphrefly::modules::demand::HolderRestoreDescriptor;
use graphrefly::modules::history::HistoryRestoreDescriptor;
use graphrefly::modules::pause::PausableRestoreDescriptor;
use graphrefly::modules::restart::OwnerRestoreDescriptor;
use graphrefly::{
    concat, default_restore_registry, distinct_until_changed, history, never, pausable,
    pausable_of, pause, pause_locks, pullable, reactive_list, restartable, restartable_of,
    restore_graph, retry, AnyValue, Ctx, Graph, GraphCheckpoint, GraphNodeOpts, HistoryOpts,
    Message, Operator, PausableOpts, PullableOpts, ReactiveListOptions, ReplaceOpts,
    RestartableOpts, RestoreFactoryMeta, RestoreGraphOptions, RetryOpts,
};
use serde_json::{json, Value};

thread_local! {
    /// The dependencies each `serve` factory was given, by the id of the node it built.
    static SERVED: RefCell<Vec<(String, Vec<String>)>> = const { RefCell::new(Vec::new()) };
}

/// The page a holder serves, restored from its recipe; it serves nothing.
struct Serve;

impl GraphRestoreDescriptor for Serve {
    fn ref_(&self) -> &str {
        "serve"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        SERVED.with(|served| {
            served
                .borrow_mut()
                .push((ctx.id.to_owned(), ctx.deps.to_vec()));
        });
        Ok(RestoreNodeDefinition {
            factory: "serve".to_owned(),
            kind: RestoreNodeKind::NodeJson(Rc::new(|_ctx: &Ctx| {})),
            opts: restored_opts(ctx.checkpoint)?,
        })
    }
}

fn registry() -> GraphRestoreRegistry {
    GraphRestoreRegistry::new([
        GraphRestoreEntry::descriptor(StateRestoreDescriptor),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("concat")),
        GraphRestoreEntry::descriptor(PausableRestoreDescriptor),
        GraphRestoreEntry::descriptor(HistoryRestoreDescriptor),
        GraphRestoreEntry::descriptor(HolderRestoreDescriptor),
        GraphRestoreEntry::descriptor(OwnerRestoreDescriptor),
        GraphRestoreEntry::descriptor(Serve),
    ])
}

/// States a, b and x; a concat c over a then b, a pausable p, a history h and a holder q
/// over a, and a restartable r over a; all cold.
fn checkpoint() -> GraphCheckpoint {
    let g = graphrefly::graph();
    let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
    let b = g.state_opts(json!(2), GraphNodeOpts::named("b"));
    g.state_opts(json!(9), GraphNodeOpts::named("x"));
    g.init_node(
        concat::<Value>(),
        vec![a.erased(), b.erased()],
        GraphNodeOpts::named("c"),
    );
    pausable(&g, &a, PausableOpts::named("p"));
    history(
        &g,
        &a,
        3,
        HistoryOpts {
            name: Some("h".into()),
        },
    );
    let _q = pullable::<Value, Value>(
        &g,
        &a,
        |_ctx, _p| {},
        PullableOpts {
            name: Some("q".into()),
            recipe: Some(json!({ "ref": "serve" })),
        },
    );
    let mut owner = RestartableOpts::new(vec![a.erased()], |_ctx: &Ctx| {});
    owner.recipe = Some(json!({ "ref": "serve" }));
    owner.name = Some("r".into());
    restartable::<Value>(&g, owner);
    g.checkpoint().expect("the nodes are captured")
}

fn restored(cp: GraphCheckpoint) -> Result<graphrefly::Graph, String> {
    restore_graph(cp, RestoreGraphOptions::new(registry())).map_err(|err| err.to_string())
}

/// The refusal of a restore whose checkpoint gives the node `id` the dependencies `deps`.
fn refused_over(id: &str, deps: &[&str]) -> String {
    refused_in(checkpoint(), registry(), id, deps)
}

/// The refusal of a restore of `cp`, edited to give the node `id` the dependencies `deps`.
fn refused_in(
    mut cp: GraphCheckpoint,
    registry: GraphRestoreRegistry,
    id: &str,
    deps: &[&str],
) -> String {
    let node = cp
        .nodes
        .iter_mut()
        .find(|n| n.id == id)
        .expect("the node is captured");
    node.deps = deps.iter().map(|&dep| dep.to_owned()).collect();
    match restore_graph(cp, RestoreGraphOptions::new(registry)) {
        Ok(_) => panic!("{id} over {deps:?} is refused"),
        Err(err) => {
            let err = err.to_string();
            assert_eq!(
                err,
                format!("not restorable: {id}: {UNBUILT_DEPENDENCIES}"),
                "{id} over {deps:?}"
            );
            err
        }
    }
}

#[test]
fn unedited_the_checkpoint_restores() {
    restored(checkpoint()).expect("restores");
}

#[test]
fn a_pausable_is_refused_over_anything_but_an_input_and_a_lock_state() {
    for deps in [
        &[][..],
        &["a"],
        &["a", "a"],
        &["p/locks", "p/locks"],
        &["a", "p/locks", "b"],
        // The right count, the wrong role: its lock is a concat, not a plain state
        // (R-pause@2).
        &["a", "c"],
    ] {
        refused_over("p", deps);
    }
}

#[test]
fn two_pausables_sharing_one_lock_state_restore() {
    let g = graphrefly::graph();
    let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
    let x = g.state_opts(json!(9), GraphNodeOpts::named("x"));
    let locks = pause_locks(&g, "shared");
    for (id, input) in [("p", &a), ("p2", &x)] {
        pausable(
            &g,
            input,
            PausableOpts {
                name: Some(id.into()),
                locks: Some(locks.clone()),
            },
        );
    }
    let restored = restored(g.checkpoint().expect("captured")).expect("restores");
    let saved = restored.checkpoint().expect("captured again");
    for id in ["p", "p2"] {
        pausable_of::<Value>(&restored, id);
        let node = saved.nodes.iter().find(|n| n.id == id).expect("restored");
        assert_eq!(node.deps[1], "shared/locks");
    }
}

#[test]
fn a_state_is_refused_over_any_dependency() {
    refused_over("b", &["a"]);
}

/// States a and b, a JSON map m over a and a never source n; all cold.
fn sources_checkpoint() -> GraphCheckpoint {
    let g = graphrefly::graph();
    let a = g.state_opts(json!(3), GraphNodeOpts::named("a"));
    g.state_opts(json!(4), GraphNodeOpts::named("b"));
    let mut opts = GraphNodeOpts::named("m");
    opts.restore =
        Some(RestoreFactoryMeta::registry_ref("map").with_config(json!({ "fn": "double" })));
    g.node_opts::<Value, _>(vec![a.erased()], |_ctx| {}, opts);
    g.init_node(never::<Value>(), vec![], GraphNodeOpts::named("n"));
    g.checkpoint().expect("the nodes are captured")
}

fn sources_registry() -> GraphRestoreRegistry {
    GraphRestoreRegistry::new([
        GraphRestoreEntry::descriptor(StateRestoreDescriptor),
        GraphRestoreEntry::descriptor(MapJsonRestoreDescriptor),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("never")),
        GraphRestoreEntry::definition(GraphRestoreDefinition::json("double", |v| Ok(v.clone()))),
    ])
}

/// A state a and a reactive list l; cold.
fn list_checkpoint() -> GraphCheckpoint {
    let g = graphrefly::graph();
    g.state_opts(json!(3), GraphNodeOpts::named("a"));
    reactive_list(
        &g,
        vec![json!(1)],
        ReactiveListOptions {
            name: Some("l".into()),
            ..ReactiveListOptions::default()
        },
    );
    g.checkpoint().expect("the nodes are captured")
}

#[test]
fn a_source_or_a_json_map_is_refused_over_dependencies_building_it_would_not_give() {
    restore_graph(
        sources_checkpoint(),
        RestoreGraphOptions::new(sources_registry()),
    )
    .expect("unedited, it restores");
    for (id, deps) in [("n", &["a"][..]), ("m", &[]), ("m", &["a", "b"])] {
        refused_in(sources_checkpoint(), sources_registry(), id, deps);
    }
    // A collection's delta is a source too: a state the collection writes.
    restore_graph(
        list_checkpoint(),
        RestoreGraphOptions::new(default_restore_registry()),
    )
    .expect("unedited, it restores");
    refused_in(
        list_checkpoint(),
        default_restore_registry(),
        "l/delta",
        &["a"],
    );
}

// Codex's second re-review of 2026-12-09, item 5: a collection's snapshot is refused with the
// shared reason, as its delta is.
#[test]
fn a_collection_snapshot_is_refused_over_dependencies_building_it_would_not_give() {
    for deps in [&[][..], &["a"], &["l/delta"]] {
        refused_in(
            list_checkpoint(),
            default_restore_registry(),
            "l/snapshot",
            deps,
        );
    }
}

#[test]
fn a_holder_gives_its_serve_factory_its_own_dependencies() {
    // As the reference's make(ref, config) gives the made recipe the node's dependencies.
    SERVED.with(|served| served.borrow_mut().clear());
    restored(checkpoint()).expect("restores");
    let served = SERVED.with(|served| served.borrow().clone());
    let q: Vec<_> = served.iter().filter(|(id, _)| id == "q").collect();
    assert_eq!(
        q,
        [&("q".to_owned(), vec!["a".to_owned(), "q/demand".to_owned()])]
    );
}

#[test]
fn a_history_is_refused_over_anything_but_one_source() {
    for deps in [&[][..], &["a", "b"], &["a", "a"]] {
        refused_over("h", deps);
    }
}

#[test]
fn a_holder_is_refused_over_anything_but_an_input_and_its_own_demand_state() {
    for deps in [
        &[][..],
        &["a"],
        &["a", "a"],
        &["a", "b"],
        &["q/demand", "q/demand"],
    ] {
        refused_over("q", deps);
    }
}

#[test]
fn a_restart_owner_is_refused_over_another_inner_or_restart_state() {
    refused_over("r", &["a", "x", "r/restart"]);
    refused_over("r", &["a", "r/inner", "x"]);
    refused_over("r", &["a", "r/restart", "r/inner"]);
}

#[test]
fn a_concat_is_refused_over_a_source_that_is_not_its_first() {
    for deps in [&["b"][..], &["x"]] {
        refused_over("c", deps);
    }
}

/// The checkpoint with the record of the node `source` in the place of `slot`'s, with
/// `slot`'s own id and name, as a checkpoint edited by hand would have it.
fn checkpoint_with(source: &str, slot: &str) -> GraphCheckpoint {
    let mut cp = checkpoint();
    let mut record = cp
        .nodes
        .iter()
        .find(|n| n.id == source)
        .expect("the source is captured")
        .clone();
    let slot = cp
        .nodes
        .iter_mut()
        .find(|n| n.id == slot)
        .expect("the slot is captured");
    record.id = slot.id.clone();
    record.name = slot.name.clone();
    *slot = record;
    cp
}

/// The refusal of a restore whose checkpoint gives the control node `control` the record
/// of the history h.
fn refused_with_a_history_as(control: &str, owner: &str) -> String {
    let err = restored(checkpoint_with("h", control))
        .err()
        .expect("refused");
    assert_eq!(
        err,
        format!("not restorable: {owner}: {UNBUILT_DEPENDENCIES}")
    );
    err
}

#[test]
fn a_holder_is_refused_when_its_demand_node_is_not_a_state() {
    // R-demand@1: its demand is a writable state; else pullable_of would panic.
    refused_with_a_history_as("q/demand", "q");
}

#[test]
fn a_restart_owner_is_refused_when_its_restart_node_is_not_a_state() {
    // R-restart@3: its restart is a writable state; else restartable_of would panic.
    refused_with_a_history_as("r/restart", "r");
}

#[test]
fn a_restart_owner_is_refused_when_its_inner_is_a_state() {
    // R-restart@3: each restart replaces the inner, and a state is never replaced
    // (R-node@4); restored, the owner's restart did nothing (Codex's fourth re-review of
    // 2026-12-11, finding 1).
    assert_eq!(
        restored(checkpoint_with("b", "r/inner")).err(),
        Some(format!("not restorable: r: {UNBUILT_DEPENDENCIES}"))
    );
}

#[test]
fn a_restart_owner_restores_and_restarts_over_another_computed_inner() {
    // A replace before the capture can leave the inner another computed node.
    for source in ["h", "c"] {
        let g = restored(checkpoint_with(source, "r/inner")).expect("restores");
        let r = restartable_of::<Value>(&g, "r");
        let values = Rc::new(RefCell::new(0));
        let seen = Rc::clone(&values);
        let _stop = r.node.subscribe(move |msgs: &[Message<AnyValue>]| {
            let data = msgs.iter().filter(|m| matches!(m, Message::Data(_)));
            *seen.borrow_mut() += data.count();
        });
        let before = *values.borrow();
        assert_eq!(before, 1, "{source}");
        r.restart();
        assert_eq!(
            *values.borrow(),
            2,
            "{source}: the new instance sends again"
        );
    }
}

// The follow-up to Codex's fourth re-review (its finding 6), 2026-12-12: `pausable_of` goes by
// the function a node runs, as the root's `pausableOf` does, and not by its two inputs alone.

/// What the lock state `locks` holds after `pausable_of` the node `name` paused it, or the
/// refusal; a lock it took is released again.
fn paused(g: &Graph, name: &str, locks: &str) -> Result<Value, Value> {
    let held = || {
        let locks = g.find(locks).expect("the lock state").as_state::<Value>();
        locks.expect("a state").cache().expect("a value")
    };
    let handle = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let handle = pausable_of::<Value>(g, name);
        handle.pause(Some("one"));
        handle
    }));
    let now = held();
    match handle {
        Ok(handle) => {
            handle.resume("one");
            Ok(now)
        }
        Err(_) => Err(now),
    }
}

/// `g` itself, restored, and restored again; each subscribed at `ids` first when `live`.
fn over_restores(
    g: Graph,
    registry: impl Fn() -> GraphRestoreRegistry,
    live: bool,
    ids: &[&str],
    check: impl Fn(&Graph, &str),
) {
    let mut graph = g;
    for times in ["as built", "restored", "restored twice"] {
        let subscribe = |id: &&str| {
            graph
                .find(id)
                .expect("built")
                .as_node::<Value>()
                .subscribe(|_| {})
        };
        let stops: Vec<_> = ids.iter().filter(|_| live).map(subscribe).collect();
        check(&graph, times);
        let cp = graph.checkpoint().expect("captured");
        drop(stops);
        graph = restore_graph(cp, RestoreGraphOptions::new(registry())).expect("restores");
    }
}

#[test]
fn pausable_of_is_given_over_a_pausable_and_a_pause_node_as_built_and_restored() {
    for live in [false, true] {
        let g = graphrefly::graph();
        let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
        let own = pause_locks(&g, "own");
        let inputs = vec![a.erased(), own.locks.erased()];
        g.init_node(pause::<Value>(), inputs, GraphNodeOpts::named("gate"));
        pausable(&g, &a, PausableOpts::named("module"));
        over_restores(
            g,
            default_restore_registry,
            live,
            &["gate", "module"],
            |g, times| {
                for (id, locks) in [("gate", "own/locks"), ("module", "module/locks")] {
                    assert_eq!(
                        paused(g, id, locks),
                        Ok(json!(["one"])),
                        "{id}, {times}, {live}"
                    );
                }
            },
        );
    }
}

/// Another function, restored from the host's registry under the recipe name it is given.
struct Other(&'static str);

impl GraphRestoreDescriptor for Other {
    fn ref_(&self) -> &str {
        self.0
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        Serve.define(ctx)
    }
}

#[test]
fn pausable_of_is_refused_over_another_function_under_any_recipe_name_and_writes_nothing() {
    for name in ["other", "pause.pausable", "pause"] {
        for live in [false, true] {
            let g = graphrefly::graph();
            let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
            let b = g.state_opts(json!(["user"]), GraphNodeOpts::named("b"));
            let opts = GraphNodeOpts {
                restore: Some(RestoreFactoryMeta::registry_ref(name)),
                ..GraphNodeOpts::named("o")
            };
            g.node_opts::<Value, _>(vec![a.erased(), b.erased()], |_: &Ctx| {}, opts);
            let registry = || {
                GraphRestoreRegistry::new([
                    GraphRestoreEntry::descriptor(StateRestoreDescriptor),
                    GraphRestoreEntry::descriptor(Other(name)),
                ])
            };
            over_restores(g, registry, live, &["o"], |g, times| {
                assert_eq!(
                    paused(g, "o", "b"),
                    Err(json!(["user"])),
                    "{name}, {times}, {live}"
                );
            });
        }
    }
}

#[test]
fn pausable_of_is_refused_over_one_state_twice_and_over_a_computed_lock() {
    let g = graphrefly::graph();
    let b = g.state_opts(json!(["user"]), GraphNodeOpts::named("b"));
    let c = history(
        &g,
        &b,
        1,
        HistoryOpts {
            name: Some("c".into()),
        },
    );
    // `pause` is not built over one node twice (O-common@2); another operator with its function is.
    let mut same_function = Operator::<Value>::new("sameFunction", |_: &Ctx| {});
    same_function.body = pause::<Value>().body;
    let twice = vec![b.erased(), b.erased()];
    g.init_node(same_function, twice, GraphNodeOpts::named("twice"));
    g.init_node(
        pause::<Value>(),
        vec![b.erased(), c.erased()],
        GraphNodeOpts::named("computed"),
    );
    assert_eq!(paused(&g, "twice", "b"), Err(json!(["user"])));
    assert_eq!(paused(&g, "computed", "b"), Err(json!(["user"])));
}

#[test]
fn a_restarted_pausable_inner_keeps_its_handle() {
    let g = graphrefly::graph();
    let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
    let own = pause_locks(&g, "own");
    let inputs = vec![a.erased(), own.locks.erased()];
    let mut opts = RetryOpts::new(pause::<Value>(), inputs);
    opts.name = Some("r".into());
    let r = retry(&g, opts);
    let _stop = r.node.subscribe(|_| {});
    assert_eq!(paused(&g, "r/inner", "own/locks"), Ok(json!(["one"])));
    r.restart();
    assert_eq!(paused(&g, "r/inner", "own/locks"), Ok(json!(["one"])));
}

// Codex's fifth re-review, 2026-12-12, F4: whether a node is a pausable goes with the function
// its definition was given, so a function put in its place, even before `pausable` returns, is none.

#[test]
fn a_pausable_replaced_as_it_is_registered_gives_no_handle_and_writes_nothing() {
    for operator in [false, true] {
        for by in ["its registration", "a later call"] {
            let g = graphrefly::graph();
            let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
            let b = g.state_opts(json!(["user"]), GraphNodeOpts::named("b"));
            let own = pause_locks(&g, "own");
            let replace = {
                let (a, b) = (a.clone(), b.clone());
                move |g: &Graph| {
                    // Before the replace it is a pausable, with its handle.
                    assert_eq!(paused(g, "p", "own/locks"), Ok(json!(["one"])));
                    g.find("p").expect("registered").as_node::<Value>().replace(
                        vec![a.erased(), b.erased()],
                        |_: &Ctx| {},
                        ReplaceOpts::default(),
                    );
                }
            };
            let seen = Rc::new(std::cell::Cell::new(0));
            let (events, count, in_event) = (g.clone(), seen.clone(), replace.clone());
            let _stop = graphrefly::topology::observe(&g).subscribe(move |event| {
                if event.kind == graphrefly::TopologyEventKind::NodeRegistered
                    && event.path == "p"
                    && by == "its registration"
                {
                    count.set(count.get() + 1);
                    in_event(&events);
                }
            });
            if operator {
                let inputs = vec![a.erased(), own.locks.erased()];
                g.init_node(pause::<Value>(), inputs, GraphNodeOpts::named("p"));
            } else {
                let mut opts = PausableOpts::named("p");
                opts.locks = Some(own);
                pausable(&g, &a, opts);
            }
            if by == "a later call" {
                replace(&g);
            } else {
                assert_eq!(seen.get(), 1);
            }
            assert_eq!(
                paused(&g, "p", "b"),
                Err(json!(["user"])),
                "{operator}, {by}"
            );
        }
    }
}

// F6: `pause` takes any lock list it can read (OT-183, OT-185), so it is restored over any two
// nodes; only a pausable's lock state, which it writes, is a state.

/// A lock list computed from the state `raw`: `distinct_until_changed`, or the last one of `history`.
fn computed_locks(g: &Graph, raw: &graphrefly::State<Value>, by: &str) -> graphrefly::Core {
    let named = GraphNodeOpts::named("l");
    if by == "history" {
        let opts = HistoryOpts {
            name: Some("l".into()),
        };
        return history(g, raw, 1, opts).erased();
    }
    g.init_node(
        distinct_until_changed::<Value>(None),
        vec![raw.erased()],
        named,
    )
    .erased()
}

#[test]
fn a_pause_over_a_computed_lock_list_is_restored_and_goes_on_cold_and_live() {
    for by in ["distinctUntilChanged", "history"] {
        for live in [false, true] {
            let g = graphrefly::graph();
            let raw = g.state_opts(json!(["A"]), GraphNodeOpts::named("raw"));
            let locks = computed_locks(&g, &raw, by);
            let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
            let inputs = vec![a.erased(), locks];
            g.init_node(pause::<Value>(), inputs, GraphNodeOpts::named("gate"));
            over_restores(g, default_restore_registry, live, &["gate"], |g, times| {
                let state = |id: &str| g.find(id).expect("built").as_state::<Value>().unwrap();
                let got = Rc::new(RefCell::new(Vec::new()));
                let sink = got.clone();
                let stop = g
                    .find("gate")
                    .unwrap()
                    .as_node::<Value>()
                    .subscribe(move |msgs| {
                        sink.borrow_mut()
                            .extend(msgs.iter().filter_map(|m| match m {
                                Message::Data(v) => v.downcast_ref::<Value>().cloned(),
                                _ => None,
                            }));
                    });
                // What a live one had sent before its locks were taken again is retained.
                got.borrow_mut().clear();
                // `history` gives a list of lists, which holds a lock whatever is in it.
                state("a").set(json!(2));
                assert_eq!(*got.borrow(), Vec::<Value>::new(), "{by}, {live}, {times}");
                if by != "history" {
                    state("raw").set(json!([]));
                    assert_eq!(got.borrow().last(), Some(&json!(2)), "{live}, {times}");
                    state("raw").set(json!(["A"]));
                }
                stop();
            });
        }
    }
}

/// A pause `gate` over the state `a` and a lock list, computed or a state, as a checkpoint holds it.
fn gate(computed: bool, live: bool) -> GraphCheckpoint {
    let g = graphrefly::graph();
    let raw = g.state_opts(json!(["A"]), GraphNodeOpts::named("raw"));
    let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
    let locks = computed_locks(&g, &raw, "distinctUntilChanged");
    let locks = if computed { locks } else { raw.erased() };
    let inputs = vec![a.erased(), locks];
    g.init_node(pause::<Value>(), inputs, GraphNodeOpts::named("gate"));
    let node = g.find("gate").unwrap().as_node::<Value>();
    let _stop = live.then(|| node.subscribe(|_| {}));
    g.checkpoint().expect("captured")
}

/// `cp` with the record of `gate` edited.
fn edited_gate(cp: &GraphCheckpoint, edit: impl Fn(&mut Value)) -> GraphCheckpoint {
    let mut json = serde_json::to_value(cp).expect("a checkpoint is JSON");
    let nodes = json["nodes"].as_array_mut().expect("its nodes");
    edit(nodes.iter_mut().find(|n| n["id"] == "gate").expect("gate"));
    serde_json::from_value(json).expect("still a checkpoint")
}

#[test]
fn a_pause_is_refused_over_dependencies_building_it_would_not_give() {
    let cp = gate(true, false);
    let restore = |cp| restore_graph(cp, RestoreGraphOptions::new(default_restore_registry()));
    assert!(restore(cp.clone()).is_ok());
    for deps in [
        json!([]),
        json!(["a"]),
        json!(["a", "a"]),
        json!(["a", "l", "raw"]),
    ] {
        let error = restore(edited_gate(&cp, |n| n["deps"] = deps.clone())).err();
        let error = error.unwrap_or_else(|| panic!("restored over {deps}"));
        assert_eq!(
            error.to_string(),
            format!("not restorable: gate: {UNBUILT_DEPENDENCIES}"),
            "{deps}"
        );
    }
}

#[test]
fn a_pause_saved_with_a_pausables_recipe_is_restored_over_a_state_and_refused_over_a_computed_list()
{
    for computed in [false, true] {
        let old = edited_gate(&gate(computed, true), |n| {
            let recipe = serde_json::to_string(&n["factory"]).unwrap();
            assert!(recipe.contains("\"pause\""), "{recipe}");
            n["factory"] =
                serde_json::from_str(&recipe.replace("\"pause\"", "\"pause.pausable\"")).unwrap();
        });
        let restored = restore_graph(old, RestoreGraphOptions::new(default_restore_registry()));
        if computed {
            assert_eq!(
                restored.err().expect("refused").to_string(),
                format!("not restorable: gate: {UNBUILT_DEPENDENCIES}")
            );
        } else {
            let g = restored.expect("restores");
            let handle = pausable_of::<Value>(&g, "gate");
            let _stop = handle.node.subscribe(|_| {});
            assert_eq!(handle.node.cache(), None);
            handle.resume("A");
            assert_eq!(handle.node.cache(), Some(json!(1)));
        }
    }
}

#[test]
fn a_retried_pause_over_a_computed_lock_list_is_restored() {
    let g = graphrefly::graph();
    let raw = g.state_opts(json!(["A"]), GraphNodeOpts::named("raw"));
    let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
    let locks = computed_locks(&g, &raw, "distinctUntilChanged");
    let mut opts = RetryOpts::new(pause::<Value>(), vec![a.erased(), locks]);
    opts.name = Some("r".into());
    let r = retry(&g, opts);
    let _stop = r.node.subscribe(|_| {});
    let cp = g.checkpoint().expect("captured");
    let restored =
        restore_graph(cp, RestoreGraphOptions::new(default_restore_registry())).expect("restores");
    let node = restored.find("r").unwrap().as_node::<Value>();
    let _stop = node.subscribe(|_| {});
    let raw = restored.find("raw").unwrap().as_state::<Value>().unwrap();
    assert_eq!(node.cache(), None);
    raw.set(json!([]));
    assert_eq!(node.cache(), Some(json!(1)));
}
