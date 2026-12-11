//! Demand as a holder node placed after one input (R-demand@1), ported from the root
//! reference's `reference/modules/demand.mjs`.
//!
//! The holder is quiet: between pulls it holds the arrays that arrived since the last
//! INVALIDATE and sends nothing, not even PENDING. [`Pullable::pull`] sets the demand
//! state, with a function, to `{ "seq": n, "params": p }` with the next request number;
//! the holder then runs its service once with what it held and the params, and what the
//! service sends goes out as a later wave. Several pulls in one wave are served once
//! with the latest params; a pull at an inactive holder is not kept; an INVALIDATE of
//! the demand state is no pull. The held arrays and the last request served are the
//! holder's private state, saved by a checkpoint.
//!
//! The service sees the holder's ctx with two dependencies: `dep(0)` the input, its
//! waves the arrays held, and `dep(1)` the demand state, its value the pull's params.
//! A service rebuilt by a restore from its recipe reads the params there.

use std::rc::Rc;
use std::sync::Once;

use serde_json::{json, Value};

use super::{arrays_from_json, arrays_json, core_named, recipe};
use crate::checkpoint::{
    register_checkpoint_json_encoder, restored_opts, GraphRestoreDescriptor, GraphRestoreError,
    GraphRestoreResult, RestoreDefineCtx, RestoreNodeDefinition, RestoreNodeKind,
};
use crate::ctx::{Ctx, DepTerminal};
use crate::graph::{Graph, GraphNodeOpts};
use crate::lifetime::{Cleanup, Setup};
use crate::node::{Node, NodeFn, NodeOpts, Policy, State, StateWrite};
use crate::protocol::{AnyValue, Message};

/// The recipe reference of a demand holder (R-demand@1, R-checkpoint@3).
pub const HOLDER_REF: &str = "demand.holder";

/// A pullable's service: what the holder runs at each pull, with its ctx and the pull's
/// params (R-demand@1, graphrefly-rs:D17 (3)).
pub type Serve = Rc<dyn Fn(&Ctx, &Value)>;

/// The holder's private state: the arrays held and the last request number served.
struct HolderState {
    queue: Vec<Vec<AnyValue>>,
    seen: u64,
}

fn register_encoders() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        register_checkpoint_json_encoder::<HolderState>(|st, path| {
            Ok(json!({ "queue": arrays_json(&st.queue, &format!("{path}.queue"))?, "seen": st.seen }))
        });
    });
}

/// The holder's state: its own, the JSON a restore brought back, or none yet.
fn holder_state(ctx: &Ctx) -> HolderState {
    if let Some(st) = ctx.state_get::<HolderState>() {
        return HolderState {
            queue: st.queue.clone(),
            seen: st.seen,
        };
    }
    match ctx.state_get::<Value>() {
        Some(saved) => HolderState {
            queue: saved.get("queue").map(arrays_from_json).unwrap_or_default(),
            seen: saved.get("seen").and_then(Value::as_u64).unwrap_or(0),
        },
        None => HolderState {
            queue: Vec::new(),
            seen: 0,
        },
    }
}

fn seq_of(request: &Value) -> u64 {
    request.get("seq").and_then(Value::as_u64).unwrap_or(0)
}

/// The holder's function (R-demand@1; the reference's `holder`).
fn holder_fn(serve: Serve) -> NodeFn {
    Rc::new(move |ctx: &Ctx| {
        let input = ctx.dep(0);
        let demand = ctx.dep(1);
        let st = holder_state(ctx);
        let mut queue = st.queue;
        if input.invalidated() {
            queue.clear();
            ctx.down(vec![Message::Invalidate]);
        }
        if matches!(input.terminal(), Some(DepTerminal::Complete)) {
            ctx.state_set(HolderState {
                queue: Vec::new(),
                seen: st.seen,
            });
            ctx.down(vec![Message::Complete]);
            return;
        }
        queue.extend(input.raw_waves().iter().filter(|w| !w.is_empty()).cloned());
        // An INVALIDATE of the demand state is no pull: request numbers start again.
        let seen = if demand.invalidated() { 0 } else { st.seen };
        let request = demand
            .values::<Value>()
            .into_iter()
            .filter(|r| seq_of(r) > seen)
            .last();
        let Some(request) = request else {
            ctx.state_set(HolderState { queue, seen });
            return;
        };
        ctx.state_set(HolderState {
            queue: Vec::new(),
            seen: seq_of(&request),
        });
        let params = request.get("params").cloned().unwrap_or(Value::Null);
        // The service's view: the input as held, and the demand as the pull's params.
        let records = ctx.dep_records();
        let mut held = records[0].clone();
        held.wave_data = queue;
        held.terminal = None;
        held.invalidated = false;
        held.replaced = false;
        let mut pulled = records[1].clone();
        let shown: AnyValue = Rc::new(params.clone());
        pulled.wave_data = vec![vec![shown.clone()]];
        pulled.latest = Some(shown);
        pulled.terminal = None;
        pulled.invalidated = false;
        pulled.replaced = false;
        serve(&ctx.with_dep_records(vec![held, pulled]), &params);
    })
}

/// At each activation, restored ones included, a request already in the demand state
/// is old: it counts as served (R-demand@1).
fn holder_setup() -> Setup {
    Setup::new(|ctx: &Ctx| -> Option<Cleanup> {
        let st = holder_state(ctx);
        let seen = ctx.dep(1).value::<Value>().map_or(0, |r| seq_of(&r));
        ctx.state_set(HolderState {
            queue: st.queue,
            seen,
        });
        None
    })
}

/// The holder's policies (R-demand@1): quiet, manual COMPLETE (the demand state never
/// completes; the input's COMPLETE ends the holder) and manual INVALIDATE.
fn holder_node_opts(recipe: Option<Value>) -> NodeOpts {
    NodeOpts {
        quiet: true,
        complete: Policy::Manual,
        invalidate: Policy::Manual,
        setup: Some(holder_setup()),
        recipe,
        ..NodeOpts::default()
    }
}

/// The options of [`pullable`] (R-demand@1, graphrefly-rs:D17 (1)).
#[derive(Clone, Debug, Default)]
pub struct PullableOpts {
    /// The holder's id; by default a free `pullable`, `pullable1`, ...
    /// (graphrefly-rs:D17 (2)).
    pub name: Option<String>,
    /// A recipe `{ "ref": ..., "config": ... }` that builds the service, registered in
    /// the restore's registry; with it the holder carries the recipe
    /// `{ ref: "demand.holder", config: { serve } }` and a checkpoint can save it
    /// (R-checkpoint@3). Without it the holder is local-only. The recipe is built over the
    /// holder's input and demand state, so it names a descriptor that takes them (see
    /// [`HolderRestoreDescriptor`]).
    pub recipe: Option<Value>,
}

impl PullableOpts {
    /// Options naming the holder `name` (R-demand@1).
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }
}

/// A demand holder and its demand state (R-demand@1, graphrefly-rs:D17 (1)).
pub struct Pullable<O> {
    /// The holder: what its service sends.
    pub node: Node<O>,
    /// The demand state: `{ "seq": n, "params": p }` of the latest pull.
    pub demand: State<Value>,
}

impl<O> Clone for Pullable<O> {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            demand: self.demand.clone(),
        }
    }
}

impl<O: 'static> Pullable<O> {
    /// Asks for one service with `params` (R-demand@1): a set of the demand state with a
    /// function, taking the next request number from the state's value. A pull while
    /// the holder is inactive is not kept.
    pub fn pull(&self, params: Value) {
        self.demand
            .set(StateWrite::from_fn(move |prev: Option<&Value>| {
                Some(json!({ "seq": prev.map_or(0, seq_of) + 1, "params": params }))
            }));
    }
}

/// Places a quiet holder after `input` (R-demand@1): it holds what arrives and, at
/// each [`Pullable::pull`], runs `serve(ctx, params)` once on what it held since the
/// last service, even when nothing arrived; what `serve` sends goes out as a later
/// wave. `serve`'s ctx shows the held arrays as `dep(0)`'s waves and the params as
/// `dep(1)`'s value.
///
/// # Panics
///
/// Panics as [`Graph::node_opts`] does: a taken id, another graph's node, or a graph
/// that requires recipes when `opts.recipe` is none (the demand state is made first and
/// stays, as in the reference).
pub fn pullable<T: 'static, O: 'static>(
    g: &Graph,
    input: &Node<T>,
    serve: impl Fn(&Ctx, &Value) + 'static,
    opts: PullableOpts,
) -> Pullable<O> {
    let id = opts.name.unwrap_or_else(|| g.module_name("pullable"));
    let demand = g.state_empty_opts::<Value>(GraphNodeOpts::named(format!("{id}/demand")));
    register_encoders();
    let node_recipe = opts
        .recipe
        .map(|serve| recipe(HOLDER_REF, json!({ "serve": serve })));
    let f = holder_fn(Rc::new(serve));
    let node = g.node_opts::<O, _>(
        vec![input.erased(), demand.erased()],
        move |ctx: &Ctx| f(ctx),
        GraphNodeOpts::named(id).with_node(holder_node_opts(node_recipe)),
    );
    Pullable { node, demand }
}

/// The handle of the holder `name`, after a restore (graphrefly-rs:D17 (1)): its demand
/// state is `<name>/demand`, and the request numbers go on from its value (R-demand@1).
///
/// # Panics
///
/// Panics when `g` has no node `name` or no state `<name>/demand`.
pub fn pullable_of<O: 'static>(g: &Graph, name: &str) -> Pullable<O> {
    let node = Node::from_core(core_named(g, name, "pullable_of"));
    let demand_id = format!("{name}/demand");
    let demand = g
        .find(&demand_id)
        .and_then(|found| found.as_state::<Value>())
        .unwrap_or_else(|| panic!("pullable_of: {demand_id} is not a state"));
    Pullable { node, demand }
}

/// Restores a demand holder (`demand.holder`, R-demand@1, R-checkpoint@4): its config's
/// `serve` recipe is built by the registry through [`RestoreDefineCtx::make`]
/// (graphrefly-rs:D17 (10)), and the service is that function, reading the params from
/// `dep(1)`.
///
/// # A service recipe takes the holder's two dependencies
///
/// `make` gives the `serve` recipe the holder's own dependencies, its input and
/// `<name>/demand` (R-checkpoint@4), as the service reads both when it runs. A recipe
/// registered for a node with no input, such as the source `{ "ref": "never" }`, refuses
/// them, so a holder whose `serve` reuses one is refused with the shared reason. Before
/// 0.0.2 `make` gave it no dependencies, and such a checkpoint restored. Register a
/// descriptor of its own for the service instead:
///
/// ```
/// use std::rc::Rc;
///
/// use graphrefly::checkpoint::{
///     restored_opts, GraphRestoreDescriptor, GraphRestoreEntry, GraphRestoreRegistry,
///     GraphRestoreResult, OperatorRestoreDescriptor, RestoreDefineCtx, RestoreNodeDefinition,
///     RestoreNodeKind, StateRestoreDescriptor, UNBUILT_DEPENDENCIES,
/// };
/// use graphrefly::modules::demand::HolderRestoreDescriptor;
/// use graphrefly::{pullable, restore_graph, Ctx, GraphNodeOpts, PullableOpts, RestoreGraphOptions};
/// use serde_json::{json, Value};
///
/// /// The service of the holder q: it serves nothing, over the holder's input and demand.
/// struct ServeNothing;
///
/// impl GraphRestoreDescriptor for ServeNothing {
///     fn ref_(&self) -> &str {
///         "app.serveNothing"
///     }
///
///     fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
///         Ok(RestoreNodeDefinition {
///             factory: "serveNothing".to_owned(),
///             kind: RestoreNodeKind::NodeJson(Rc::new(|_ctx: &Ctx| {})),
///             opts: restored_opts(ctx.checkpoint)?,
///         })
///     }
/// }
///
/// let captured = |serve: Value| {
///     let g = graphrefly::graph();
///     let a = g.state_opts(json!(1), GraphNodeOpts::named("a"));
///     let opts = PullableOpts { name: Some("q".into()), recipe: Some(serve) };
///     pullable::<Value, Value>(&g, &a, |_ctx, _params| {}, opts);
///     g.checkpoint().expect("captured")
/// };
/// let registry = || {
///     GraphRestoreRegistry::new([
///         GraphRestoreEntry::descriptor(StateRestoreDescriptor),
///         GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("never")),
///         GraphRestoreEntry::descriptor(HolderRestoreDescriptor),
///         GraphRestoreEntry::descriptor(ServeNothing),
///     ])
/// };
///
/// let reused = restore_graph(captured(json!({ "ref": "never" })), RestoreGraphOptions::new(registry()));
/// let refused = reused.err().expect("never takes no input").to_string();
/// assert_eq!(refused, format!("not restorable: q: {UNBUILT_DEPENDENCIES}"));
///
/// let own = captured(json!({ "ref": "app.serveNothing" }));
/// restore_graph(own, RestoreGraphOptions::new(registry())).expect("restores");
/// ```
pub struct HolderRestoreDescriptor;

impl GraphRestoreDescriptor for HolderRestoreDescriptor {
    fn ref_(&self) -> &str {
        HOLDER_REF
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        // Built over its input and its own demand state, a plain state (R-demand@1), which a
        // restore builds before the holder; a checkpoint that gives it others is refused
        // (R-checkpoint@4, graphrefly:D836).
        let demand = format!("{}/demand", ctx.id);
        let is_state = ctx.graph.find(&demand).is_some_and(|n| n.core().is_state());
        if ctx.deps.len() != 2 || ctx.deps[1] != demand || ctx.deps[0] == demand || !is_state {
            return Err(crate::checkpoint::unbuilt_dependencies(ctx.id));
        }
        let serve = ctx.config.and_then(|config| config.get("serve"));
        let serve_ref = serve
            .and_then(|s| s.get("ref"))
            .and_then(Value::as_str)
            .filter(|r| !r.is_empty())
            .ok_or_else(|| {
                GraphRestoreError::new(format!(
                    "not restorable: {}: its recipe has no serve reference",
                    ctx.id
                ))
            })?;
        let made = ctx.make(serve_ref, serve.and_then(|s| s.get("config")))?;
        let function = made.function;
        register_encoders();
        let mut opts = restored_opts(ctx.checkpoint)?;
        opts.node.setup = Some(holder_setup());
        Ok(RestoreNodeDefinition {
            factory: "pullable".to_owned(),
            kind: RestoreNodeKind::NodeJson(holder_fn(Rc::new(move |svc: &Ctx, _: &Value| {
                function(svc);
            }))),
            opts,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::checkpoint::{
        restore_graph, GraphRestoreEntry, GraphRestoreRegistry, RestoreGraphOptions,
    };
    use crate::graph::graph;
    use crate::modules::pause::{pausable, PausableOpts};
    use crate::modules::test_support::{Trace, Unsub};

    fn ok() -> Result<(), ()> {
        Ok(())
    }

    /// What one service saw: the held arrays and the params.
    type Seen = Rc<RefCell<Vec<(Vec<Vec<i64>>, Value)>>>;

    fn as_i64(v: &AnyValue) -> Option<i64> {
        v.downcast_ref::<i32>()
            .map(|v| i64::from(*v))
            .or_else(|| v.downcast_ref::<Value>().and_then(Value::as_i64))
    }

    fn param_text(params: &Value) -> String {
        params
            .as_str()
            .map_or_else(|| params.to_string(), str::to_owned)
    }

    /// A service that reports what it saw and sends a page: the params and every held
    /// value.
    fn page(seen: Seen) -> impl Fn(&Ctx, &Value) + 'static {
        move |ctx, params| {
            let waves: Vec<Vec<i64>> = ctx
                .dep(0)
                .raw_waves()
                .iter()
                .map(|w| w.iter().filter_map(as_i64).collect())
                .collect();
            let flat: Vec<String> = waves.iter().flatten().map(i64::to_string).collect();
            seen.borrow_mut().push((waves, params.clone()));
            ctx.down(vec![Message::Data(Rc::new(format!(
                "{}:{}",
                param_text(params),
                flat.join(",")
            )))]);
        }
    }

    type Fixture = (Graph, State<i32>, Pullable<String>, Seen, Trace, Unsub);

    fn setup() -> Fixture {
        let g = graph();
        let a = g.state_opts(0i32, GraphNodeOpts::named("a"));
        let seen: Seen = Rc::new(RefCell::new(Vec::new()));
        let h = pullable(&g, &a, page(seen.clone()), PullableOpts::named("h"));
        let t = Trace::new();
        let s = t.sub("s", "h", &h.node);
        (g, a, h, seen, t, s)
    }

    fn params(seen: &Seen) -> Vec<Value> {
        seen.borrow().iter().map(|(_, p)| p.clone()).collect()
    }

    #[test]
    fn quiet_input_between_pulls_reaches_no_subscriber() {
        let (_g, a, _h, seen, t, _s) = setup();
        assert!(t
            .during(|| {
                a.set(1);
                a.set(2);
            })
            .is_empty());
        assert!(seen.borrow().is_empty());
    }

    #[test]
    fn a_pull_runs_the_holder_once_with_every_array_held_and_the_params() {
        let (g, a, h, seen, t, _s) = setup();
        a.set(1);
        g.batch(|| {
            a.set(2);
            a.set(3);
            ok()
        })
        .unwrap();
        assert_eq!(
            t.during(|| h.pull(json!("p1"))),
            ["s <- h: [PENDING, DATA(\"p1:0,1,2,3\")]"]
        );
        assert_eq!(
            *seen.borrow(),
            [(vec![vec![0], vec![1], vec![2, 3]], json!("p1"))]
        );
    }

    #[test]
    fn a_pull_with_nothing_new_still_runs_and_a_silent_service_sends_nothing() {
        let g = graph();
        let a = g.state(0i32);
        let runs = Rc::new(RefCell::new(0));
        let h = {
            let runs = runs.clone();
            pullable::<i32, String>(
                &g,
                &a,
                move |ctx, params| {
                    *runs.borrow_mut() += 1;
                    if params == "send" {
                        ctx.down(vec![Message::Data(Rc::new("x".to_owned()))]);
                    }
                },
                PullableOpts::named("h"),
            )
        };
        let t = Trace::new();
        let _s = t.sub("s", "h", &h.node);
        h.pull(json!("send"));
        assert!(t.during(|| h.pull(json!("quiet"))).is_empty());
        assert_eq!(*runs.borrow(), 2);
    }

    #[test]
    fn a_pull_at_an_inactive_holder_neither_activates_it_nor_is_kept() {
        let g = graph();
        let a = g.state(0i32);
        let seen: Seen = Rc::new(RefCell::new(Vec::new()));
        let h = pullable::<i32, String>(&g, &a, page(seen.clone()), PullableOpts::named("h"));
        h.pull(json!("early"));
        assert_eq!(h.node.status().lifecycle, crate::node::Lifecycle::Inactive);
        let t = Trace::new();
        let mut s = None;
        assert_eq!(
            t.during(|| s = Some(t.sub("s", "h", &h.node))),
            ["s <- h: [START]"]
        );
        assert!(seen.borrow().is_empty());
        assert_eq!(
            t.during(|| h.pull(json!("now"))),
            ["s <- h: [PENDING, DATA(\"now:0\")]"]
        );
    }

    // C-32.
    #[test]
    fn several_pulls_before_one_service_keep_only_the_latest_params() {
        let (g, _a, h, seen, _t, _s) = setup();
        g.batch(|| {
            h.pull(json!("params1"));
            h.pull(json!("params2"));
            ok()
        })
        .unwrap();
        assert_eq!(params(&seen), [json!("params2")]);
    }

    // C-32.
    #[test]
    fn a_pull_inside_a_batch_is_served_after_the_commit_and_a_failed_batch_serves_nothing() {
        let (g, _a, h, seen, t, _s) = setup();
        let b = g.state(0i32);
        let _sb = t.sub("sb", "b", &b);
        let out = t.during(|| {
            g.batch(|| {
                b.set(1);
                h.pull(json!("p"));
                ok()
            })
            .unwrap();
        });
        assert_eq!(
            out,
            [
                "sb <- b: [PENDING, DATA(1)]",
                "s <- h: [PENDING, DATA(\"p:0\")]"
            ]
        );
        let failed = g.batch(|| {
            h.pull(json!("lost"));
            Err::<(), _>("rollback")
        });
        assert_eq!(failed, Err("rollback"));
        assert_eq!(params(&seen), [json!("p")]);
    }

    #[test]
    fn an_invalidate_drops_what_was_held_and_reaches_subscribers() {
        let (_g, a, h, _seen, t, _s) = setup();
        h.pull(json!("first"));
        a.set(1);
        assert_eq!(
            t.during(|| a.invalidate()),
            ["s <- h: [PENDING, INVALIDATE]"]
        );
        a.set(2);
        assert_eq!(
            t.during(|| h.pull(json!("second"))),
            ["s <- h: [PENDING, DATA(\"second:2\")]"]
        );
    }

    #[test]
    fn the_first_subscriber_gets_start_only_and_a_later_one_the_last_served_value() {
        let g = graph();
        let a = g.state(0i32);
        let h = pullable::<i32, String>(&g, &a, page(Rc::default()), PullableOpts::named("h"));
        let t = Trace::new();
        let (mut s1, mut s2) = (None, None);
        assert_eq!(
            t.during(|| s1 = Some(t.sub("s1", "h", &h.node))),
            ["s1 <- h: [START]"]
        );
        h.pull(json!("p"));
        assert_eq!(
            t.during(|| s2 = Some(t.sub("s2", "h", &h.node))),
            ["s2 <- h: [START, DATA(\"p:0\")]"]
        );
    }

    #[test]
    fn a_pull_issued_during_a_wave_is_served_after_it() {
        let (g, _a, h, _seen, t, _s) = setup();
        let tick = g.state(0i32);
        let _st = t.sub("st", "t", &tick);
        let _pull = {
            let h = h.clone();
            tick.subscribe(move |msgs: &[Message<AnyValue>]| {
                if matches!(msgs.first(), Some(Message::Pending)) {
                    h.pull(json!("from a callback"));
                }
            })
        };
        assert_eq!(
            t.during(|| tick.set(1)),
            [
                "st <- t: [PENDING, DATA(1)]",
                "s <- h: [PENDING, DATA(\"from a callback:0\")]"
            ]
        );
    }

    #[test]
    fn closing_the_holder_drops_what_it_held() {
        let (_g, a, h, seen, t, s) = setup();
        a.set(1);
        s();
        a.set(2);
        let _s = t.sub("s", "h", &h.node);
        seen.borrow_mut().clear();
        h.pull(json!("p"));
        assert_eq!(*seen.borrow(), [(vec![vec![2]], json!("p"))]);
    }

    #[test]
    fn the_inputs_complete_ends_the_holder_and_drops_what_was_held() {
        let (_g, a, h, seen, t, _s) = setup();
        a.set(1);
        assert_eq!(t.during(|| a.complete()), ["s <- h: [PENDING, COMPLETE]"]);
        assert!(t.during(|| h.pull(json!("late"))).is_empty());
        assert!(seen.borrow().is_empty());
    }

    #[test]
    fn every_invalidate_drops_what_was_held_before_it() {
        let (_g, a, h, seen, _t, _s) = setup();
        h.pull(json!("first"));
        a.set(1);
        a.invalidate();
        a.set(2);
        a.invalidate();
        a.set(3);
        seen.borrow_mut().clear();
        h.pull(json!("p"));
        assert_eq!(*seen.borrow(), [(vec![vec![3]], json!("p"))]);
    }

    #[test]
    fn a_service_hands_over_what_it_held() {
        let (_g, a, h, seen, _t, _s) = setup();
        h.pull(json!("p1"));
        a.set(1);
        h.pull(json!("p2"));
        h.pull(json!("p3"));
        let waves: Vec<Vec<Vec<i64>>> = seen.borrow().iter().map(|(w, _)| w.clone()).collect();
        assert_eq!(waves, [vec![vec![0]], vec![vec![1]], vec![]]);
    }

    // C-32.
    #[test]
    fn with_a_pausable_before_the_holder_a_resume_without_a_pull_runs_nothing() {
        let g = graph();
        let src = g.state(0i32);
        let p = pausable(&g, &src, PausableOpts::named("a"));
        let seen: Seen = Rc::new(RefCell::new(Vec::new()));
        let h = pullable::<i32, String>(&g, &p.node, page(seen.clone()), PullableOpts::named("h"));
        let t = Trace::new();
        let _s = t.sub("s", "h", &h.node);
        let lock = p.pause(None);
        src.set(1);
        assert!(t.during(|| p.resume(&lock)).is_empty());
        assert!(seen.borrow().is_empty());
        assert_eq!(
            t.during(|| h.pull(json!("p"))),
            ["s <- h: [PENDING, DATA(\"p:0,1\")]"]
        );
    }

    #[test]
    fn the_request_number_lives_in_the_demand_state() {
        let g = graph();
        let a = g.state(0i32);
        let seen: Seen = Rc::new(RefCell::new(Vec::new()));
        let h = pullable::<i32, String>(&g, &a, page(seen.clone()), PullableOpts::named("h"));
        h.demand.set(json!({ "seq": 5, "params": "old" }));
        let t = Trace::new();
        let _s = t.sub("s", "h", &h.node);
        assert!(seen.borrow().is_empty());
        assert_eq!(
            t.during(|| h.pull(json!("p1"))),
            ["s <- h: [PENDING, DATA(\"p1:0\")]"]
        );
        assert_eq!(h.demand.cache(), Some(json!({ "seq": 6, "params": "p1" })));
    }

    // graphrefly:D830 (R-demand@1).
    #[test]
    fn an_invalidate_of_the_demand_state_is_no_pull_and_a_pull_after_it_is_served() {
        let (g, a, h, seen, t, s) = setup();
        h.pull(json!("p1"));
        a.set(1);
        assert!(t.during(|| h.demand.invalidate()).is_empty());
        assert_eq!(seen.borrow().len(), 1);
        assert_eq!(
            t.during(|| h.pull(json!("p2"))),
            ["s <- h: [PENDING, DATA(\"p2:1\")]"]
        );
        assert_eq!(
            t.during(|| h.pull(json!("p3"))),
            ["s <- h: [PENDING, DATA(\"p3:\")]"]
        );
        a.set(2);
        let out = t.during(|| {
            g.batch(|| {
                h.demand.invalidate();
                h.pull(json!("p4"));
                ok()
            })
            .unwrap();
        });
        assert_eq!(out, ["s <- h: [PENDING, DATA(\"p4:2\")]"]);
        s();
        h.demand.invalidate();
        let _s = t.sub("s", "h", &h.node);
        assert_eq!(seen.borrow().len(), 4);
        assert_eq!(
            t.during(|| h.pull(json!("p5"))),
            ["s <- h: [PENDING, DATA(\"p5:2\")]"]
        );
    }

    // checkpoint.test.mjs, F6: the service registered as a recipe.
    struct PageDescriptor;

    impl GraphRestoreDescriptor for PageDescriptor {
        fn ref_(&self) -> &str {
            "page"
        }

        fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
            Ok(RestoreNodeDefinition {
                factory: "page".to_owned(),
                kind: RestoreNodeKind::NodeJson(Rc::new(|ctx: &Ctx| {
                    let params = ctx.dep(1).value::<Value>().map(|p| (*p).clone());
                    page(Rc::default())(ctx, &params.unwrap_or(Value::Null));
                })),
                opts: restored_opts(ctx.checkpoint)?,
            })
        }
    }

    fn registry() -> GraphRestoreRegistry {
        GraphRestoreRegistry::new([
            GraphRestoreEntry::descriptor(crate::checkpoint::StateRestoreDescriptor),
            GraphRestoreEntry::descriptor(HolderRestoreDescriptor),
            GraphRestoreEntry::descriptor(PageDescriptor),
        ])
    }

    /// a = 0; pulled once after a = 1 ("p1:0,1"); then a = 2 and 3 held.
    type Served = (
        Graph,
        State<i32>,
        Pullable<String>,
        Trace,
        Unsub,
        crate::checkpoint::GraphCheckpoint,
    );

    fn served_holder() -> Served {
        let g = graph();
        let a = g.state_opts(0i32, GraphNodeOpts::named("a"));
        let h = pullable(
            &g,
            &a,
            page(Rc::default()),
            PullableOpts {
                name: Some("h".into()),
                recipe: Some(json!({ "ref": "page" })),
            },
        );
        let t = Trace::new();
        let s = t.sub("s", "h", &h.node);
        a.set(1);
        h.pull(json!("p1"));
        a.set(2);
        a.set(3);
        let cp = g.checkpoint().unwrap();
        (g, a, h, t, s, cp)
    }

    #[test]
    fn a_holder_is_restored_with_its_queue_and_request_number() {
        let (_g, _a, h, t, _s, cp) = served_holder();
        let r = restore_graph(cp, RestoreGraphOptions::new(registry())).unwrap();
        let rh = pullable_of::<Value>(&r, "h");
        let rt = Trace::new();
        let mut rs = None;
        assert_eq!(
            rt.during(|| rs = Some(rt.sub("s", "h", &rh.node))),
            ["s <- h: [START, DATA(\"p1:0,1\")]"]
        );
        let served = rt.during(|| rh.pull(json!("p2")));
        assert_eq!(served, t.during(|| h.pull(json!("p2"))));
        assert_eq!(served, ["s <- h: [PENDING, DATA(\"p2:2,3\")]"]);
        assert_eq!(rh.demand.cache(), h.demand.cache());
    }

    #[test]
    fn a_pull_at_a_restored_holder_before_its_first_subscription_is_not_served() {
        let (.., cp) = served_holder();
        let r = restore_graph(cp, RestoreGraphOptions::new(registry())).unwrap();
        let rh = pullable_of::<Value>(&r, "h");
        rh.pull(json!("early"));
        let rt = Trace::new();
        let mut rs = None;
        assert_eq!(
            rt.during(|| rs = Some(rt.sub("s", "h", &rh.node))),
            ["s <- h: [START, DATA(\"p1:0,1\")]"]
        );
        assert_eq!(
            rt.during(|| rh.pull(json!("p3"))),
            ["s <- h: [PENDING, DATA(\"p3:2,3\")]"]
        );
    }

    #[test]
    fn a_restored_holder_whose_demand_changed_before_its_first_subscription_does_not_fail() {
        let (.., cp) = served_holder();
        let r = restore_graph(cp, RestoreGraphOptions::new(registry())).unwrap();
        let rh = pullable_of::<Value>(&r, "h");
        r.find("a")
            .unwrap()
            .as_state::<Value>()
            .unwrap()
            .set(json!(4));
        rh.pull(json!("early"));
        let rt = Trace::new();
        let _rs = rt.sub("s", "h", &rh.node);
        assert!(!rh.node.status().is_terminal());
        assert_eq!(
            rt.during(|| rh.pull(json!("p3"))),
            ["s <- h: [PENDING, DATA(\"p3:2,3,4\")]"]
        );
    }

    #[test]
    fn a_holder_without_a_serve_recipe_is_local_only() {
        let g = graph();
        let a = g.state(0i32);
        let h = pullable::<i32, String>(&g, &a, |_, _| {}, PullableOpts::named("d"));
        assert_eq!(h.node.definition().recipe, None);
        let err = g.checkpoint().unwrap_err().to_string();
        assert!(err.contains("not restorable: d"), "{err}");
    }
}
