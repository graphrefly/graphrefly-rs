//! The combine operators (withLatestFrom, zip, concat, race; merge is in
//! [`crate::operators`]) and the notifier operators (sample, takeUntil, buffer,
//! bufferCount), written from their root contracts (graphrefly:D813) following the
//! root's `reference/operators/{combine,notifier}.mjs` (D6/D24/B53).
//!
//! These are Rust-native graph-visible operator factories over declared deps plus ctx
//! state; no internal subscribe islands (D45). A list the TS reference sends is a
//! homogeneous `Vec<T>` here. Progress is private state a checkpoint carries
//! (graphrefly-rs:D19 (3)); each operator carries its built-in recipe. The inputs of
//! each are distinct nodes, refused when the operator is built (O-common@2). There is
//! no `combine`: derived is the one latest-value combinator.
//!
//! sample, takeUntil and buffer have two inputs of different roles, a source and a
//! notifier, and the manual INVALIDATE, COMPLETE and ERROR policies
//! (the reference's `twoRoles`): a source INVALIDATE retracts the output and a
//! notifier's alone changes nothing, the source's COMPLETE ends the node and the
//! notifier's alone does not, and either input's ERROR ends it. What a notifier
//! delivers in the run of activation is not an action; its DATA in any later wave is.

use std::rc::Rc;

use serde_json::{json, Value};

use crate::ctx::Ctx;
use crate::graph::RestoreFactoryMeta;
use crate::node::{Core, NodeOpts, Policy};
use crate::operators::{
    activation_run, completed, delivered, first_error, register_list_encoder, send_arrays,
    two_roles, typed, Declared, Operator, Saved,
};
use crate::protocol::{AnyValue, Message, Wave};

/// The values of a held list that are a `T`, as one `Vec<T>`.
fn list_of<T: Clone + 'static>(values: &[AnyValue]) -> Vec<T> {
    values
        .iter()
        .filter_map(typed::<T>)
        .map(|v| (*v).clone())
        .collect()
}

/// The DATA payloads of the input that are a `T`, in order, held as values.
fn occurrences<T: 'static>(ctx: &Ctx, i: usize) -> Vec<AnyValue> {
    ctx.dep(i)
        .values::<T>()
        .into_iter()
        .map(|v| v as AnyValue)
        .collect()
}

// ---------------------------------------------------------------------------
// combine
// ---------------------------------------------------------------------------

/// with_latest_from: over `[primary, ...secondaries]` (one secondary at least), send
/// for each DATA of the primary the list of that value followed by the latest value of
/// each secondary in declared order, one output array for each primary array. A
/// primary occurrence is dropped while any secondary has no value; a secondary's
/// occurrence alone sends nothing. The primary's COMPLETE ends it; a secondary that
/// completed keeps its latest value. A secondary's INVALIDATE clears its latest value.
///
/// Contract: O-withLatestFrom@1. It carries the recipe `withLatestFrom`.
pub fn with_latest_from<T: Clone + 'static>() -> Operator<Vec<T>> {
    register_list_encoder::<T>();
    Operator::with_opts(
        "withLatestFrom",
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let latest: Option<Vec<T>> = (1..ctx.dep_len())
                .map(|i| ctx.dep(i).value::<T>().map(|v| (*v).clone()))
                .collect();
            if let Some(latest) = latest {
                for wave in ctx.dep(0).waves::<T>() {
                    ctx.down(crate::protocol::data_wave(wave.iter().map(|primary| {
                        let mut tuple = Vec::with_capacity(latest.len() + 1);
                        tuple.push((**primary).clone());
                        tuple.extend(latest.iter().cloned());
                        tuple
                    })));
                }
            }
            if completed(&ctx.dep(0)) {
                ctx.down(vec![Message::Complete]);
            }
        },
    )
    .over_distinct(2)
    .with_recipe("withLatestFrom", None)
}

/// zip: queue each input's DATA by position and send, in one array, every tuple a run
/// can form, each the list of one item from every input in declared order. It has no
/// capacity and drops nothing. It ends when an input that has completed has no queued
/// item left, its COMPLETE in the array of that run's tuples; an ERROR of that run is
/// then not sent. An input's ERROR otherwise ends it without that run's tuples. An
/// INVALIDATE retracts the output and keeps the queues; an input replaced by a new
/// instance is no longer counted as completed.
///
/// Contract: O-zip@2. It carries the recipe `zip`.
pub fn zip<T: Clone + 'static>() -> Operator<Vec<T>> {
    register_list_encoder::<T>();
    Operator::with_opts(
        "zip",
        NodeOpts {
            complete: Policy::Manual,
            error: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let n = ctx.dep_len();
            let mut saved = Saved::load(ctx).unwrap_or_default();
            let mut queues = saved.lists("queues");
            queues.resize_with(n, Vec::new);
            let was_done: Vec<bool> = saved
                .json("done")
                .and_then(Value::as_array)
                .map(|done| done.iter().map(|d| d.as_bool() == Some(true)).collect())
                .unwrap_or_default();
            let mut done = Vec::with_capacity(n);
            for (i, queue) in queues.iter_mut().enumerate() {
                let dep = ctx.dep(i);
                queue.extend(occurrences::<T>(ctx, i));
                let was = was_done.get(i).copied().unwrap_or(false);
                done.push((was && !dep.replaced()) || completed(&dep));
            }
            let formed = queues.iter().map(Vec::len).min().unwrap_or(0);
            let mut out: Wave<AnyValue> = (0..formed)
                .map(|k| {
                    let tuple: Vec<T> =
                        list_of(&queues.iter().map(|q| q[k].clone()).collect::<Vec<_>>());
                    Message::Data(Rc::new(tuple) as AnyValue)
                })
                .collect();
            for queue in &mut queues {
                queue.drain(..formed);
            }
            // No tuple can form after a completed input runs dry.
            let ends = done.iter().zip(&queues).any(|(d, q)| *d && q.is_empty());
            saved.set_lists("queues", queues);
            saved.set_json(
                "done",
                Value::Array(done.into_iter().map(Value::Bool).collect()),
            );
            saved.save(ctx);
            // An ERROR ends zip without this run's tuples, unless one of them ended it first.
            if let Some(error) = first_error(ctx) {
                if !ends || out.is_empty() {
                    ctx.down(vec![error]);
                    return;
                }
            }
            if ends {
                out.push(Message::Complete);
            }
            ctx.down(out);
        },
    )
    .over_distinct(1)
    .with_recipe("zip", None)
}

/// The node of the graph id `id` in `ctx`'s graph.
fn node_of(ctx: &Ctx, id: &str) -> Core {
    let kernel = ctx.node.graph_kernel();
    let idx = kernel
        .0
        .index_of(id)
        .unwrap_or_else(|| panic!("concat: its source {id} does not exist"));
    kernel.0.core(idx)
}

/// concat's function over its sources, named by graph id. Which source it is at is
/// private state.
fn concat_body<T: 'static>(sources: Rc<[String]>) -> Rc<dyn Fn(&Ctx)> {
    Rc::new(move |ctx: &Ctx| {
        let current = ctx.dep(0);
        let mut saved = Saved::load(ctx).unwrap_or_default();
        let mut index = saved
            .json("index")
            .and_then(Value::as_u64)
            .and_then(|i| usize::try_from(i).ok())
            .unwrap_or(0);
        // A saved position that is not the source it depends on, as in a checkpoint
        // edited by hand, would wait for good or end early.
        assert!(
            sources.get(index).is_some_and(|id| id == current.id()),
            "concat: its saved position is not the source it depends on"
        );
        send_arrays::<T>(ctx, &current);
        if completed(&current) {
            index += 1;
            match sources.get(index) {
                Some(next) => ctx.rewire(vec![node_of(ctx, next)]),
                None => ctx.down(vec![Message::Complete]),
            }
        }
        saved.set_json("index", json!(index));
        saved.save(ctx);
    })
}

fn concat_op<T: 'static>(body: Rc<dyn Fn(&Ctx)>) -> Operator<T> {
    Operator::with_opts(
        "concat",
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| body(ctx),
    )
}

/// concat: follow one source at a time, in the order given, and complete when the last
/// one does. Built as `g.init_node(concat(), vec![a, b, c], opts)`, its declared
/// dependency is the first source; when the current one completes it makes the next
/// its one dependency (`ctx.rewire`, R-request-order), so what that source holds
/// arrives as a wave of its own. A later source's earlier DATA is not replayed, and one
/// that has already completed is passed in turn. Only the current source's terminal
/// and INVALIDATE reach concat.
///
/// Contract: O-concat@1. It carries the recipe `concat` with `{ "sources": [ids] }`,
/// which [`concat_of`] builds again.
pub fn concat<T: Clone + 'static>() -> Operator<T> {
    // The function is the one `declare` builds over the sources; this one is only
    // reached by a caller that takes the body without building the node.
    concat_op::<T>(Rc::new(|_: &Ctx| {
        panic!("concat: built by init_node, which gives it its sources (or use concat_of)")
    }))
    .over_distinct(1)
    .with_declare(|inputs: &[Core]| {
        let ids: Vec<String> = inputs.iter().map(Core::graph_id).collect();
        Declared {
            deps: vec![inputs[0].clone()],
            body: concat_body::<T>(ids.clone().into()),
            recipe: Some(RestoreFactoryMeta {
                ref_: "concat".to_owned(),
                config: Some(json!({ "sources": ids })),
            }),
        }
    })
}

/// A concat over the sources named by their graph ids, as a restore builds it from the
/// recipe of [`concat()`]: given its first source as its one dependency, it finds the
/// next source by id when it moves on.
///
/// Contract: O-concat@1.
///
/// # Panics
///
/// Panics when `sources` is empty or names a node twice, and when it is built over a
/// node that is not its first source.
pub fn concat_of<T: Clone + 'static>(sources: Vec<String>) -> Operator<T> {
    assert!(!sources.is_empty(), "concat: a list of at least one source");
    for (i, id) in sources.iter().enumerate() {
        assert!(
            !sources[..i].contains(id),
            "concat: its inputs are distinct nodes"
        );
    }
    let first = sources[0].clone();
    let body = concat_body::<T>(sources.clone().into());
    concat_op::<T>(body.clone())
        .with_arity(1)
        .with_recipe("concat", Some(json!({ "sources": sources })))
        .with_declare(move |inputs: &[Core]| {
            // Built over its first source, as `concat` declares it (R-checkpoint@4).
            assert!(
                inputs[0].graph_id() == first,
                "concat: it is built over its first source, {first}"
            );
            Declared {
                deps: inputs.to_vec(),
                body: body.clone(),
                recipe: None,
            }
        })
}

/// race: select the first input, in declared order, to deliver DATA or a terminal,
/// then release the others (`ctx.rewire`) and follow the one selected: its arrays and
/// its terminal. What the others deliver in the selecting wave, an ERROR included, is
/// not sent; an input that lost does not end race. After the selection only the
/// selected input's INVALIDATE retracts the output.
///
/// Contract: O-race@1. It carries the recipe `race`.
pub fn race<T: Clone + 'static>() -> Operator<T> {
    Operator::with_opts("race", two_roles(), move |ctx| {
        let mut saved = Saved::load(ctx).unwrap_or_default();
        let mut winner = saved
            .json("winner")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if winner.is_none() {
            let Some(first) = ctx
                .deps()
                .position(|d| delivered(&d) || d.terminal().is_some())
            else {
                return;
            };
            let id = ctx.dep(first).id().to_owned();
            saved.set_json("winner", Value::String(id.clone()));
            saved.save(ctx);
            if ctx.dep_len() > 1 {
                ctx.rewire(vec![ctx.dep_records()[first].core.clone()]);
            }
            winner = Some(id);
        }
        let Some(selected) = ctx.deps().find(|d| Some(d.id()) == winner.as_deref()) else {
            return;
        };
        if selected.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(crate::ctx::DepTerminal::Error(e)) = selected.terminal() {
            ctx.down(vec![Message::Error(e.clone())]);
            return;
        }
        send_arrays::<T>(ctx, &selected);
        if completed(&selected) {
            ctx.down(vec![Message::Complete]);
        }
    })
    .over_distinct(1)
    .with_recipe("race", None)
}

// ---------------------------------------------------------------------------
// notifier
// ---------------------------------------------------------------------------

/// sample: over `[source, clock]`, send the source's pending value at a clock DATA. A
/// value is sent once: further ticks send nothing until the source delivers again. The
/// wave's source DATA is taken before the clock's. What the clock delivers in the run
/// of activation is not a tick. The source's COMPLETE ends it, a tick of that wave
/// sending the pending value first; the clock's COMPLETE alone does not. A source
/// INVALIDATE retracts the output and discards the pending value; a clock INVALIDATE
/// retracts nothing. A restored sample whose source holds no value discards it.
///
/// Contract: O-sample@1. It carries the recipe `sample`.
pub fn sample<T: Clone + 'static>() -> Operator<T> {
    Operator::fixed("sample", 2, two_roles(), move |ctx| {
        let (source, clock) = (ctx.dep(0), ctx.dep(1));
        let activation = activation_run(ctx);
        let mut saved = Saved::load(ctx).unwrap_or_default();
        let mut pending = saved.values("pending");
        if source.invalidated() {
            pending.clear();
            ctx.down(vec![Message::Invalidate]);
        } else if activation && !source.has() {
            pending.clear();
        }
        if let Some(error) = first_error(ctx) {
            ctx.down(vec![error]);
            return;
        }
        if let Some(value) = occurrences::<T>(ctx, 0).pop() {
            pending = vec![value];
        }
        let tick = !activation && delivered(&clock);
        let sent = if tick {
            std::mem::take(&mut pending)
        } else {
            Vec::new()
        };
        saved.set_values("pending", pending);
        saved.save(ctx);
        if let Some(value) = sent.first().and_then(typed::<T>) {
            ctx.down(vec![Message::Data(value as AnyValue)]);
        }
        if completed(&source) {
            // A pending value no tick took is not sent.
            ctx.down(vec![Message::Complete]);
        }
    })
    .over_distinct(2)
    .with_recipe("sample", None)
}

/// take_until: over `[source, notifier]`, send the source's arrays, each as it came,
/// until the notifier delivers DATA, and then complete. What the notifier delivers in
/// the run of activation does not stop it. A notifier DATA completes the branch, and
/// neither that wave's source DATA nor any ERROR in it is sent. The source's COMPLETE
/// ends it as an array of its own; the notifier's alone does nothing. A source
/// INVALIDATE retracts the output; a notifier INVALIDATE retracts and stops nothing.
/// It is not resource cancellation, which an `AbortSignal` handles.
///
/// Contract: O-takeUntil@1. It carries the recipe `takeUntil`.
pub fn take_until<T: Clone + 'static>() -> Operator<T> {
    take_until_op::<T>().with_recipe("takeUntil", None)
}

fn take_until_op<T: Clone + 'static>() -> Operator<T> {
    Operator::fixed("takeUntil", 2, two_roles(), move |ctx: &Ctx| {
        let (source, notifier) = (ctx.dep(0), ctx.dep(1));
        let activation = activation_run(ctx);
        let mut saved = Saved::load(ctx).unwrap_or_default();
        saved.set_json("started", Value::Bool(true));
        saved.save(ctx);
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if !activation && delivered(&notifier) {
            ctx.down(vec![Message::Complete]);
            return;
        }
        if let Some(error) = first_error(ctx) {
            ctx.down(vec![error]);
            return;
        }
        send_arrays::<T>(ctx, &source);
        if completed(&source) {
            ctx.down(vec![Message::Complete]);
        }
    })
    .over_distinct(2)
}

/// buffer: over `[source, flush]`, collect the source's DATA payloads and at a flush
/// DATA send what was collected as one DATA; an empty batch is not sent. What the flush
/// input delivers in the run of activation is not a flush. The wave's source DATA is
/// taken before the flush. The source's normal COMPLETE sends a nonempty tail in the
/// terminal's array; a batch flushed in that wave is an array of its own before the
/// COMPLETE. An ERROR of either input drops the tail. A source INVALIDATE retracts the
/// output and keeps the collected payloads; a flush INVALIDATE retracts nothing.
///
/// Contract: O-buffer@1. It carries the recipe `buffer`.
pub fn buffer<T: Clone + 'static>() -> Operator<Vec<T>> {
    register_list_encoder::<T>();
    Operator::fixed("buffer", 2, two_roles(), move |ctx| {
        let (source, flush) = (ctx.dep(0), ctx.dep(1));
        let activation = activation_run(ctx);
        let mut saved = Saved::load(ctx).unwrap_or_default();
        let mut items = saved.values("items");
        items.extend(occurrences::<T>(ctx, 0));
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(error) = first_error(ctx) {
            ctx.down(vec![error]);
            return;
        }
        let flushed = !activation && delivered(&flush);
        let mut out: Wave<AnyValue> = Vec::new();
        if !items.is_empty() && (flushed || completed(&source)) {
            out.push(Message::Data(Rc::new(list_of::<T>(&items)) as AnyValue));
            items.clear();
        }
        if completed(&source) {
            out.push(Message::Complete);
        }
        saved.set_values("items", items);
        saved.save(ctx);
        if out.len() == 2 && flushed {
            for message in out {
                ctx.down(vec![message]);
            }
        } else {
            ctx.down(out);
        }
    })
    .over_distinct(2)
    .with_recipe("buffer", None)
}

/// buffer_count: collect the source's DATA payloads, as [`buffer`] does, and send each
/// `count` of them as one DATA, each batch its own array. The source's normal COMPLETE
/// sends a nonempty tail in the terminal's array, and otherwise is an array of its own;
/// a source ERROR drops the tail. A source INVALIDATE retracts the output and keeps the
/// collected payloads.
///
/// Contract: O-bufferCount@1. It carries the recipe `bufferCount` with
/// `{ "n": count }`.
///
/// # Panics
///
/// Panics when `count` is 0.
pub fn buffer_count<T: Clone + 'static>(count: usize) -> Operator<Vec<T>> {
    assert!(count > 0, "buffer_count: count must be positive");
    register_list_encoder::<T>();
    Operator::fixed(
        "bufferCount",
        1,
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let source = ctx.dep(0);
            let mut saved = Saved::load(ctx).unwrap_or_default();
            let mut items = saved.values("items");
            items.extend(occurrences::<T>(ctx, 0));
            let mut at = 0;
            while items.len() - at >= count {
                let batch = list_of::<T>(&items[at..at + count]);
                ctx.down(vec![Message::Data(Rc::new(batch) as AnyValue)]);
                at += count;
            }
            let tail = items.split_off(at);
            if completed(&source) {
                saved.set_values("items", Vec::new());
                saved.save(ctx);
                let mut out: Wave<AnyValue> = Vec::new();
                if !tail.is_empty() {
                    out.push(Message::Data(Rc::new(list_of::<T>(&tail)) as AnyValue));
                }
                out.push(Message::Complete);
                ctx.down(out);
            } else {
                saved.set_values("items", tail);
                saved.save(ctx);
            }
        },
    )
    .with_recipe("bufferCount", Some(json!({ "n": count })))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use serde_json::json;

    use super::*;
    use crate::checkpoint::{default_restore_registry, restore_graph, RestoreGraphOptions};
    use crate::graph::{Graph, GraphNodeOpts};

    fn named(id: &str) -> GraphNodeOpts {
        GraphNodeOpts::named(id)
    }

    type Recorded = (Rc<RefCell<Vec<Value>>>, Box<dyn FnOnce()>);

    /// The DATA and COMPLETE a node of `g` sends after its subscription, as JSON.
    fn record(g: &Graph, id: &str) -> Recorded {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let sink = seen.clone();
        let node = g.find(id).expect("a node").as_node::<Value>();
        let stop = node.subscribe(move |msgs: &[Message<AnyValue>]| {
            // The snapshot that comes with START is not a new send.
            if matches!(msgs.first(), Some(Message::Start)) {
                return;
            }
            for m in msgs {
                match m {
                    Message::Data(v) => sink.borrow_mut().push(
                        v.downcast_ref::<Value>()
                            .cloned()
                            .or_else(|| v.downcast_ref::<Vec<Value>>().map(|l| json!(l)))
                            .or_else(|| {
                                v.downcast_ref::<(Value, Value)>()
                                    .map(|(a, b)| json!([a, b]))
                            })
                            .expect("a JSON value"),
                    ),
                    Message::Complete => sink.borrow_mut().push(json!("COMPLETE")),
                    _ => {}
                }
            }
        });
        (seen, stop)
    }

    fn state(g: &Graph, id: &str) -> crate::node::State<Value> {
        g.find(id)
            .expect("a node")
            .as_state::<Value>()
            .expect("a state")
    }

    /// O-common@2 and R-checkpoint: the built-in recipes of the combine and notifier
    /// operators rebuild them from a checkpoint with their progress, and a restored
    /// concat finds a later source by its id (O-concat@1).
    #[test]
    fn built_in_recipes_restore_progress() {
        let g = crate::graph();
        let a = g.state_opts(json!(1), named("a"));
        let b = g.state_opts(json!(10), named("b"));
        let d = g.state_opts(json!(20), named("d"));
        let za = g.state_empty_opts::<Value>(named("za"));
        let zb = g.state_empty_opts::<Value>(named("zb"));
        let ba = g.state_empty_opts::<Value>(named("ba"));
        let bf = g.state_empty_opts::<Value>(named("bf"));
        let sa = g.state_empty_opts::<Value>(named("sa"));
        let sc = g.state_empty_opts::<Value>(named("sc"));
        let ca = g.state_empty_opts::<Value>(named("ca"));
        g.init_node(
            concat::<Value>(),
            vec![a.erased(), b.erased(), d.erased()],
            named("cc"),
        );
        g.init_node(zip::<Value>(), vec![za.erased(), zb.erased()], named("z"));
        g.init_node(
            buffer::<Value>(),
            vec![ba.erased(), bf.erased()],
            named("buf"),
        );
        g.init_node(
            sample::<Value>(),
            vec![sa.erased(), sc.erased()],
            named("sam"),
        );
        g.init_node(buffer_count::<Value>(3), vec![ca.erased()], named("bc"));
        let ids = ["cc", "z", "buf", "sam", "bc"];
        let recorded: Vec<_> = ids.iter().map(|id| record(&g, id)).collect();
        a.complete();
        za.set(json!(1));
        za.set(json!(2));
        zb.set(json!(10));
        ba.set(json!(1));
        ba.set(json!(2));
        sa.set(json!(5));
        ca.set(json!(1));
        ca.set(json!(2));
        // a's 1 came with the subscription's START; b's 10 is a wave of its own.
        assert_eq!(*recorded[0].0.borrow(), vec![json!(10)]);
        assert_eq!(*recorded[1].0.borrow(), vec![json!([1, 10])]);
        assert!(recorded[2].0.borrow().is_empty());
        assert!(recorded[3].0.borrow().is_empty());

        let checkpoint = g.checkpoint().expect("the operators' state is JSON");
        drop(recorded);
        let r = restore_graph(
            checkpoint,
            RestoreGraphOptions::new(default_restore_registry()),
        )
        .expect("the default registry rebuilds them");
        let seen: Vec<_> = ids.iter().map(|id| record(&r, id)).collect();
        state(&r, "b").set(json!(11));
        state(&r, "b").complete();
        state(&r, "d").complete();
        state(&r, "zb").set(json!(20));
        state(&r, "bf").set(json!(true));
        state(&r, "sc").set(json!(true));
        state(&r, "ca").set(json!(3));
        assert_eq!(
            *seen[0].0.borrow(),
            vec![json!(11), json!(20), json!("COMPLETE")]
        );
        assert_eq!(*seen[1].0.borrow(), vec![json!([2, 20])]);
        assert_eq!(*seen[2].0.borrow(), vec![json!([1, 2])]);
        assert_eq!(*seen[3].0.borrow(), vec![json!(5)]);
        assert_eq!(*seen[4].0.borrow(), vec![json!([1, 2, 3])]);
    }

    /// O-common@2: an operator's inputs are distinct nodes, refused when it is built.
    #[test]
    fn a_node_given_twice_is_refused() {
        use std::panic::{catch_unwind, AssertUnwindSafe};
        let g = crate::graph();
        let a = g.state(1i32);
        let twice = || vec![a.erased(), a.erased()];
        let refused = |f: &dyn Fn()| catch_unwind(AssertUnwindSafe(f)).is_err();
        assert!(refused(&|| {
            g.init_node(with_latest_from::<i32>(), twice(), named("w"));
        }));
        assert!(refused(&|| {
            g.init_node(zip::<i32>(), twice(), named("z"));
        }));
        assert!(refused(&|| {
            g.init_node(race::<i32>(), twice(), named("r"));
        }));
        assert!(refused(&|| {
            g.init_node(sample::<i32>(), twice(), named("s"));
        }));
        assert!(refused(&|| {
            g.init_node(take_until::<i32>(), twice(), named("t"));
        }));
        assert!(refused(&|| {
            g.init_node(buffer::<i32>(), twice(), named("b"));
        }));
        assert!(refused(&|| {
            g.init_node(
                concat_of::<i32>(vec!["x".into(), "x".into()]),
                vec![a.erased()],
                named("c"),
            );
        }));
        assert!(g.describe().len() == 1, "nothing refused was registered");
    }

    /// O-concat@1: a concat of its sources by id depends on the first, refused when it is
    /// built over another, not when it is activated or restored (R-checkpoint@4).
    #[test]
    fn a_concat_of_built_over_a_source_that_is_not_its_first_is_refused() {
        use std::panic::{catch_unwind, AssertUnwindSafe};
        let g = crate::graph();
        let a = g.state_opts(json!(1), named("a"));
        let b = g.state_opts(json!(2), named("b"));
        let sources = || vec!["a".to_owned(), "b".to_owned()];
        let built = catch_unwind(AssertUnwindSafe(|| {
            g.init_node(concat_of::<Value>(sources()), vec![b.erased()], named("c"));
        }));
        assert!(built.is_err(), "c over b is refused when it is built");
        assert!(g.describe().len() == 2, "nothing refused was registered");
        g.init_node(concat_of::<Value>(sources()), vec![a.erased()], named("c"));
        let checkpoint = g.checkpoint().expect("captured");
        restore_graph(
            checkpoint,
            RestoreGraphOptions::new(default_restore_registry()),
        )
        .expect("c over a restores");
    }

    /// O-race@1: once race has selected an input it depends on that one alone, so a
    /// loser no longer runs it.
    #[test]
    fn race_releases_the_losers() {
        let g = crate::graph();
        let left = g.state_empty_opts::<i32>(named("left"));
        let right = g.state_empty_opts::<i32>(named("right"));
        let r = g.init_node(
            race::<i32>(),
            vec![left.erased(), right.erased()],
            named("r"),
        );
        let _keep = r.subscribe(|_| {});
        right.set(2);
        let deps = g
            .describe()
            .into_iter()
            .find(|n| n.id == "r")
            .expect("race")
            .deps;
        assert_eq!(deps, vec!["right".to_owned()]);
    }
}
