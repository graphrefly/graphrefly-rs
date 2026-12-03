//! The higher-order operators switchMap, mergeMap, concatMap and exhaustMap, written
//! from their contracts (root `operators/contracts.jsonl`: O-switchMap, O-mergeMap,
//! O-concatMap, O-exhaustMap, with O-common@2) and the root reference's
//! `reference/operators/higher-order.mjs`.
//!
//! One function in four modes. The operator depends on its outer and on every inner it
//! holds; `project(value)` returns the inner Node, and a change of the held inners is
//! one [`Ctx::rewire`], asked for in the run and made after the wave
//! (R-request-order), so what an inner holds when it is attached arrives as a wave of
//! its own.
//!
//! - switch holds the inner of the latest outer value. The new selection is applied
//!   first: what the inner it supersedes delivers in that wave, DATA or ERROR, is not
//!   sent; its INVALIDATE still retracts. An outer INVALIDATE releases the selection,
//!   also one that came while the graph was saved. A value that projects to the inner
//!   held supersedes nothing.
//! - merge holds up to `capacity` inners; further outer values wait in order,
//!   unprojected.
//! - concat is merge with a capacity of one.
//! - exhaust holds one inner and drops the outer values that arrive while it does.
//!
//! In a run the held inners' DATA goes out first, each array as it came, and the slots
//! of those that ended are freed; then outer values are admitted. An outer value that
//! projects to an inner already held adds none. After the outer's COMPLETE the operator
//! ends when it holds no inner. An ERROR of the outer or of a held inner ends it without
//! that wave's DATA. A panic of `project` is a panic of the function: what the run had
//! sent is dropped and the node ends with ERROR (R-failure).
//!
//! The private state is JSON a checkpoint carries (graphrefly-rs:D19 (3)): the held
//! inners by graph id, the waiting outer values and whether the outer completed. A
//! checkpoint restores the operator's lifetime dependencies by id, so a restored
//! operator holds its inners again without calling `project`. An inner a checkpoint
//! must keep is a node of the graph; one `project` built outside it is refused at
//! capture. `project` is a callback, so the caller gives the recipe in the node
//! options and registers its restore descriptor (graphrefly-rs:D19 (5)).
//!
//! Policies: manual COMPLETE, ERROR and INVALIDATE, since an inner's COMPLETE frees a
//! slot, a superseded inner's ERROR is not the operator's, and an outer INVALIDATE
//! releases a switch's selection. Every input's INVALIDATE retracts the output.

use std::any::Any;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::Once;

use serde_json::{json, Value};

use crate::checkpoint::{register_checkpoint_json_encoder, value_json, GraphRestoreResult};
use crate::ctx::{Ctx, DepTerminal};
use crate::node::{Core, Node, NodeOpts, Policy};
use crate::operators::Operator;
use crate::protocol::{AnyValue, Message};

type Project<TIn, TOut> = Rc<dyn Fn(&TIn) -> Node<TOut>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Merge,
    Switch,
    Exhaust,
}

/// The operator's private state (graphrefly-rs:D19 (3)).
#[derive(Clone, Default)]
struct MapState {
    /// The held inners by graph id, in the order they were accepted.
    inners: Vec<String>,
    /// The outer values that wait, unprojected.
    queue: VecDeque<AnyValue>,
    /// Whether the outer has ended.
    source_done: bool,
}

impl MapState {
    fn json(&self, path: &str) -> GraphRestoreResult<Value> {
        let queue = self
            .queue
            .iter()
            .enumerate()
            .map(|(i, v)| value_json(v.as_ref(), &format!("{path}.queue[{i}]")))
            .collect::<GraphRestoreResult<Vec<_>>>()?;
        Ok(json!({ "inners": self.inners, "queue": queue, "sourceDone": self.source_done }))
    }

    /// The state a restore brought back as JSON; its values are `serde_json::Value`.
    fn from_json(saved: &Value) -> Self {
        Self {
            inners: saved["inners"]
                .as_array()
                .map(|ids| {
                    ids.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
            queue: saved["queue"]
                .as_array()
                .map(|values| {
                    values
                        .iter()
                        .map(|v| Rc::new(v.clone()) as AnyValue)
                        .collect()
                })
                .unwrap_or_default(),
            source_done: saved["sourceDone"].as_bool().unwrap_or(false),
        }
    }

    fn load(ctx: &Ctx) -> Self {
        if let Some(st) = ctx.state_get::<MapState>() {
            return (*st).clone();
        }
        ctx.state_get::<Value>()
            .map(|saved| Self::from_json(&saved))
            .unwrap_or_default()
    }
}

fn register_encoder() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        register_checkpoint_json_encoder::<MapState>(|st, path| st.json(path));
    });
}

/// Options for [`merge_map_with_options`] (O-mergeMap).
#[derive(Clone, Copy, Debug, Default)]
pub struct MergeMapOptions {
    /// How many inners are held at once; a positive integer. `None` is no bound.
    pub capacity: Option<usize>,
}

/// switchMap (contract O-switchMap@1): follows the inner Node that `project` returns for
/// the latest outer value, releasing the one before it, and sends the selected inner's
/// DATA. After the outer's COMPLETE it ends when the selected inner ends, or at once
/// when none is selected. An inner's ERROR, the outer's ERROR or a panic of `project`
/// ends it with ERROR. Only the last outer value of a wave is projected, and what the
/// superseded inner delivers in the switching wave is not sent; an outer INVALIDATE
/// releases the selected inner.
///
/// A result that is no node, which O-common calls an error, cannot be written
/// (graphrefly-rs:D21): the project's type returns a Node.
///
/// ```compile_fail,E0308
/// use graphrefly::higher_order::switch_map;
/// use graphrefly::Node;
/// let g = graphrefly::graph();
/// let inner: Node<i32> = g.state(1i32).node().clone();
/// let _ = switch_map(move |v: &i32| if *v == 0 {} else { inner.clone() });
/// ```
#[must_use]
pub fn switch_map<TIn: 'static, TOut: 'static>(
    project: impl Fn(&TIn) -> Node<TOut> + 'static,
) -> Operator<TOut> {
    map_operator("switchMap", Rc::new(project), Mode::Switch, None)
}

/// mergeMap (contract O-mergeMap@1): projects every outer value to an inner Node and
/// sends the DATA of every inner it holds, with no bound on how many. An outer value
/// that projects to an inner it already holds adds none. After the outer's COMPLETE it
/// ends when the accepted work is done. An inner's ERROR, the outer's ERROR or a panic
/// of `project` ends it with ERROR. [`merge_map_with_options`] gives a capacity.
///
/// A result that is no node, which O-common calls an error, cannot be written
/// (graphrefly-rs:D21): the project's type returns a Node.
///
/// ```compile_fail,E0308
/// use graphrefly::higher_order::merge_map;
/// use graphrefly::Node;
/// let g = graphrefly::graph();
/// let inner: Node<i32> = g.state(1i32).node().clone();
/// let _ = merge_map(move |v: &i32| if *v == 0 {} else { inner.clone() });
/// ```
#[must_use]
pub fn merge_map<TIn: 'static, TOut: 'static>(
    project: impl Fn(&TIn) -> Node<TOut> + 'static,
) -> Operator<TOut> {
    map_operator("mergeMap", Rc::new(project), Mode::Merge, None)
}

/// mergeMap with a capacity (contract O-mergeMap@1): at most `capacity` inners are held at
/// once; outer values beyond it wait in order, unprojected, and are projected only when
/// an inner ends and frees a slot.
///
/// # Panics
///
/// Panics when the capacity is 0: it is a positive integer.
#[must_use]
pub fn merge_map_with_options<TIn: 'static, TOut: 'static>(
    project: impl Fn(&TIn) -> Node<TOut> + 'static,
    opts: MergeMapOptions,
) -> Operator<TOut> {
    assert!(
        opts.capacity != Some(0),
        "mergeMap: its capacity is a positive integer"
    );
    map_operator("mergeMap", Rc::new(project), Mode::Merge, opts.capacity)
}

/// concatMap (contract O-concatMap@1): holds one inner at a time; it projects an outer
/// value when no inner is held and keeps later outer values in order, unprojected,
/// until the held inner ends. After the outer's COMPLETE it ends when the accepted work
/// is done. An inner's ERROR, the outer's ERROR or a panic of `project` ends it with
/// ERROR.
///
/// A result that is no node, which O-common calls an error, cannot be written
/// (graphrefly-rs:D21): the project's type returns a Node.
///
/// ```compile_fail,E0308
/// use graphrefly::higher_order::concat_map;
/// use graphrefly::Node;
/// let g = graphrefly::graph();
/// let inner: Node<i32> = g.state(1i32).node().clone();
/// let _ = concat_map(move |v: &i32| if *v == 0 {} else { inner.clone() });
/// ```
#[must_use]
pub fn concat_map<TIn: 'static, TOut: 'static>(
    project: impl Fn(&TIn) -> Node<TOut> + 'static,
) -> Operator<TOut> {
    map_operator("concatMap", Rc::new(project), Mode::Merge, Some(1))
}

/// exhaustMap (contract O-exhaustMap@1): projects an outer value only when it holds no
/// inner, and ignores outer values that arrive while one is held. After the outer's
/// COMPLETE it ends when the held inner ends, or at once when none is held. An inner's
/// ERROR, the outer's ERROR or a panic of `project` ends it with ERROR.
///
/// A result that is no node, which O-common calls an error, cannot be written
/// (graphrefly-rs:D21): the project's type returns a Node.
///
/// ```compile_fail,E0308
/// use graphrefly::higher_order::exhaust_map;
/// use graphrefly::Node;
/// let g = graphrefly::graph();
/// let inner: Node<i32> = g.state(1i32).node().clone();
/// let _ = exhaust_map(move |v: &i32| if *v == 0 {} else { inner.clone() });
/// ```
#[must_use]
pub fn exhaust_map<TIn: 'static, TOut: 'static>(
    project: impl Fn(&TIn) -> Node<TOut> + 'static,
) -> Operator<TOut> {
    map_operator("exhaustMap", Rc::new(project), Mode::Exhaust, None)
}

fn map_operator<TIn: 'static, TOut: 'static>(
    factory: &'static str,
    project: Project<TIn, TOut>,
    mode: Mode,
    capacity: Option<usize>,
) -> Operator<TOut> {
    register_encoder();
    Operator::fixed(
        factory,
        1,
        NodeOpts {
            error: Policy::Manual,
            complete: Policy::Manual,
            invalidate: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| run(ctx, &project, mode, capacity),
    )
}

/// `project` of an outer value. A value that is not a `TIn` is one a restore brought
/// back as JSON for an operator over another type; it is the operator's ERROR.
fn projected<TIn: 'static, TOut: 'static>(project: &Project<TIn, TOut>, value: &AnyValue) -> Core {
    let value: &dyn Any = value.as_ref();
    let Some(value) = value.downcast_ref::<TIn>() else {
        panic!("higher-order operator: an outer value is not of the projector's type");
    };
    project(value).erased()
}

/// An inner must be a node of the operator's own graph: inners are named by graph id,
/// so one of another graph could pass for a held one. It is the operator's ERROR.
fn assert_same_graph(ctx: &Ctx, inner: &Core) {
    assert!(
        inner.same_graph(&ctx.node),
        "higher-order operator: the projected inner belongs to another graph; cross-graph inners require a wire bridge"
    );
}

fn run<TIn: 'static, TOut: 'static>(
    ctx: &Ctx,
    project: &Project<TIn, TOut>,
    mode: Mode,
    capacity: Option<usize>,
) {
    let bound = match mode {
        Mode::Merge => capacity.unwrap_or(usize::MAX),
        Mode::Switch | Mode::Exhaust => 1,
    };
    let st = MapState::load(ctx);
    let mut inners = st.inners;
    let mut queue = st.queue;
    let mut changed = false;
    let source = ctx.dep(0);
    let values: Vec<AnyValue> = source
        .raw_waves()
        .iter()
        .flatten()
        .filter(|v| v.as_ref().is::<TIn>())
        .cloned()
        .collect();

    if ctx.deps().any(|d| d.invalidated()) {
        ctx.down(vec![Message::Invalidate]);
    }
    if let Some(DepTerminal::Error(e)) = source.terminal() {
        ctx.down(vec![Message::Error(e.clone())]);
        return;
    }

    // New inners, as `project` returned them: the cores the rewire attaches.
    let mut attached: Vec<Core> = Vec::new();

    // switch: the selection is settled before anything of the held inner is sent.
    let mut selected: Option<Core> = None;
    if mode == Mode::Switch {
        // A restored switch's first run (its seed): an outer that holds no value now
        // was invalidated while the graph was saved, which releases the selection too.
        if source.invalidated() || (ctx.seed.is_some() && !source.has()) {
            changed |= !inners.is_empty();
            inners.clear();
        }
        if let Some(last) = values.last() {
            let next = projected(project, last);
            assert_same_graph(ctx, &next);
            if !inners.contains(&next.graph_id()) {
                selected = Some(next);
            }
        }
        if selected.is_some() {
            inners.clear();
        }
    }

    // The held inners, in the order they were accepted: an ERROR ends the operator,
    // DATA goes out, and one that ended frees its slot.
    let held: Vec<_> = inners
        .iter()
        .filter_map(|id| ctx.deps().skip(1).find(|d| d.id() == id))
        .collect();
    if let Some(DepTerminal::Error(e)) = held.iter().find_map(|d| match d.terminal() {
        Some(t @ DepTerminal::Error(_)) => Some(t),
        _ => None,
    }) {
        ctx.down(vec![Message::Error(e.clone())]);
        return;
    }
    for d in &held {
        for wave in d.raw_waves() {
            if !wave.is_empty() {
                ctx.down(wave.iter().cloned().map(Message::Data).collect());
            }
        }
    }
    let ended: Vec<String> = held
        .iter()
        .filter(|d| d.terminal().is_some())
        .map(|d| d.id().to_owned())
        .collect();
    if !ended.is_empty() {
        inners.retain(|id| !ended.contains(id));
        changed = true;
    }

    if let Some(next) = selected {
        inners = vec![next.graph_id()];
        attached.push(next);
        changed = true;
    } else if mode == Mode::Exhaust {
        if inners.is_empty() {
            if let Some(first) = values.first() {
                queue = VecDeque::from([first.clone()]);
            }
        }
    } else if mode == Mode::Merge {
        queue.extend(values);
    }
    while inners.len() < bound {
        let Some(value) = queue.front().cloned() else {
            break;
        };
        let next = projected(project, &value);
        assert_same_graph(ctx, &next);
        queue.pop_front();
        let id = next.graph_id();
        if inners.contains(&id) {
            continue;
        }
        inners.push(id);
        attached.push(next);
        changed = true;
    }

    let source_done = st.source_done || source.terminal().is_some();
    if changed {
        // One rewire to the outer and the held inners, so that inners attached together
        // deliver what they hold in one wave.
        let records = ctx.dep_records();
        let mut deps = vec![records[0].core.clone()];
        for id in &inners {
            let core = attached.iter().find(|c| &c.graph_id() == id).or_else(|| {
                records
                    .iter()
                    .skip(1)
                    .find(|r| &r.id == id)
                    .map(|r| &r.core)
            });
            if let Some(core) = core {
                if !deps.iter().any(|d| d.ptr_eq(core)) {
                    deps.push(core.clone());
                }
            }
        }
        // An inner selected again while it is still attached, after it was released in
        // this wave, is detached first, so that it is attached anew and its value arrives
        // as a wave of its own: a rewire that keeps it would change nothing.
        for again in attached
            .iter()
            .filter(|c| records.iter().skip(1).any(|r| r.core.ptr_eq(c)))
        {
            ctx.rewire_remove(again.clone());
        }
        ctx.rewire(deps);
    }
    let done = source_done && inners.is_empty();
    ctx.state_set(MapState {
        inners,
        queue,
        source_done,
    });
    // A waiting value implies a held inner.
    if done {
        ctx.down(vec![Message::Complete]);
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use serde_json::{json, Value};

    use super::{merge_map_with_options, switch_map, MergeMapOptions};
    use crate::graph::{Graph, GraphNodeOpts, GraphOptions, RestoreFactoryMeta};
    use crate::node::Node;

    /// The trace runner's `follow`: the node of the graph its value names.
    fn follow(g: &Graph) -> impl Fn(&Value) -> Node<Value> + 'static {
        let g = g.clone();
        move |v| {
            g.find(v.as_str().expect("a node id"))
                .expect("the named node")
                .as_node::<Value>()
        }
    }

    /// A node named `id` with a recipe reference, as a caller gives an operator with a
    /// callback (graphrefly-rs:D19 (5)).
    fn recipe(id: &str) -> GraphNodeOpts {
        GraphNodeOpts {
            restore: Some(RestoreFactoryMeta::registry_ref("test:follow")),
            ..GraphNodeOpts::named(id)
        }
    }

    fn saved_state(g: &Graph, id: &str) -> Option<Value> {
        g.checkpoint()
            .expect("capture")
            .nodes
            .into_iter()
            .find(|n| n.id == id)
            .and_then(|n| n.private_state)
    }

    #[test]
    fn capacity_is_a_positive_integer_and_zero_is_refused_when_built() {
        // O-mergeMap: capacity is a positive integer.
        let build = |capacity| {
            catch_unwind(AssertUnwindSafe(|| {
                drop(merge_map_with_options(
                    |_: &Value| -> Node<Value> { unreachable!() },
                    MergeMapOptions { capacity },
                ));
            }))
            .is_err()
        };
        assert!(build(Some(0)));
        assert!(!build(Some(1)));
        assert!(!build(None));
    }

    #[test]
    fn a_switch_names_its_selected_inner_by_graph_id_in_json_private_state() {
        // graphrefly-rs:D19 (3), O-switchMap recovery: the selected inner's identity and
        // whether the outer completed are JSON a checkpoint carries.
        let g = Graph::new(GraphOptions::default());
        g.state_opts::<Value>(json!("a1"), GraphNodeOpts::named("A"));
        let o = g.state_empty_opts::<Value>(GraphNodeOpts::named("o"));
        let x = g.init_node(switch_map(follow(&g)), vec![o.erased()], recipe("x"));
        let _sub = x.subscribe(|_| {});
        o.set(json!("A"));
        o.complete();
        assert_eq!(
            saved_state(&g, "x"),
            Some(json!({ "inners": ["A"], "queue": [], "sourceDone": true }))
        );
    }

    #[test]
    fn merge_map_keeps_waiting_outer_values_in_order_in_json_private_state() {
        // O-mergeMap recovery: the accepted inners and the waiting outer values in order.
        let g = Graph::new(GraphOptions::default());
        g.state_opts::<Value>(json!("a1"), GraphNodeOpts::named("A"));
        g.state_opts::<Value>(json!("b1"), GraphNodeOpts::named("B"));
        let o = g.state_empty_opts::<Value>(GraphNodeOpts::named("o"));
        let x = g.init_node(
            merge_map_with_options(follow(&g), MergeMapOptions { capacity: Some(1) }),
            vec![o.erased()],
            recipe("x"),
        );
        let _sub = x.subscribe(|_| {});
        o.set(json!("A"));
        o.set(json!("B"));
        o.set(json!("A"));
        assert_eq!(
            saved_state(&g, "x"),
            Some(json!({ "inners": ["A"], "queue": ["B", "A"], "sourceDone": false }))
        );
    }
}
