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
    concat, default_restore_registry, history, never, pausable, pausable_of, pause_locks, pullable,
    reactive_list, restartable, restartable_of, restore_graph, AnyValue, Ctx, GraphCheckpoint,
    GraphNodeOpts, HistoryOpts, Message, PausableOpts, PullableOpts, ReactiveListOptions,
    RestartableOpts, RestoreFactoryMeta, RestoreGraphOptions,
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
