//! Bounded history as a node over one source (R-history@1), ported from the root
//! reference's `reference/modules/history.mjs`.
//!
//! The node's value is the list of the last `n` waves in which the source sent DATA
//! since the node was activated, oldest first; each entry is that wave's arrays that
//! carried DATA, each as its payloads in order, so `[[[2]], [[3], [4]]]` is a wave of
//! one array `[2]` and then a wave of two arrays `[3]` and `[4]`. On activation the list
//! starts with the source's snapshot as one entry of one array. The list is private
//! state: the auto INVALIDATE policy removes the node's value and keeps the list,
//! deactivation drops it, and a checkpoint saves it.

use std::rc::Rc;
use std::sync::Once;

use serde_json::Value;

use super::{arrays_from_json, arrays_json, recipe};
use crate::checkpoint::{
    register_checkpoint_json_encoder, restored_opts, value_json, GraphCheckpointJson,
    GraphRestoreDescriptor, GraphRestoreError, GraphRestoreResult, RestoreDefineCtx,
    RestoreNodeDefinition, RestoreNodeKind,
};
use crate::ctx::Ctx;
use crate::graph::{Graph, GraphNodeOpts};
use crate::node::{Node, NodeFn, NodeOpts};
use crate::protocol::{AnyValue, Message};

/// The recipe reference of a history node (R-history@1, R-checkpoint@3).
pub const HISTORY_REF: &str = "history";

/// The waves a history node keeps: its private state.
struct HistoryList(Vec<Vec<Vec<AnyValue>>>);

fn list_json(list: &[Vec<Vec<AnyValue>>], path: &str) -> GraphRestoreResult<GraphCheckpointJson> {
    list.iter()
        .enumerate()
        .map(|(i, entry)| arrays_json(entry, &format!("{path}[{i}]")))
        .collect::<GraphRestoreResult<Vec<_>>>()
        .map(Value::Array)
}

fn register_encoders() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        register_checkpoint_json_encoder::<HistoryList>(|list, path| list_json(&list.0, path));
    });
}

/// The typed list a history over `T` sends is JSON when each `T` is.
fn register_list_encoder<T: 'static>() {
    register_checkpoint_json_encoder::<Vec<Vec<Vec<T>>>>(|list, path| {
        list.iter()
            .enumerate()
            .map(|(i, entry)| {
                entry
                    .iter()
                    .enumerate()
                    .map(|(j, array)| {
                        array
                            .iter()
                            .enumerate()
                            .map(|(k, v)| value_json(v, &format!("{path}[{i}][{j}][{k}]")))
                            .collect::<GraphRestoreResult<Vec<_>>>()
                            .map(Value::Array)
                    })
                    .collect::<GraphRestoreResult<Vec<_>>>()
                    .map(Value::Array)
            })
            .collect::<GraphRestoreResult<Vec<_>>>()
            .map(Value::Array)
    });
}

/// The list: the node's own state, or the JSON a restore brought back.
fn list_of(ctx: &Ctx) -> Vec<Vec<Vec<AnyValue>>> {
    if let Some(list) = ctx.state_get::<HistoryList>() {
        return list.0.clone();
    }
    ctx.state_get::<Value>()
        .and_then(|saved| saved.as_array().cloned())
        .map(|entries| entries.iter().map(arrays_from_json).collect())
        .unwrap_or_default()
}

/// The list as a `Vec<Vec<Vec<T>>>`.
fn typed_list<T: Clone + 'static>(list: &[Vec<Vec<AnyValue>>]) -> AnyValue {
    let typed: Vec<Vec<Vec<T>>> = list
        .iter()
        .map(|entry| {
            entry
                .iter()
                .map(|array| {
                    array
                        .iter()
                        .filter_map(|v| v.downcast_ref::<T>().cloned())
                        .collect()
                })
                .collect()
        })
        .collect();
    Rc::new(typed)
}

/// The list as JSON, as a restored history sends it (its values are JSON).
fn json_list(list: &[Vec<Vec<AnyValue>>]) -> AnyValue {
    Rc::new(list_json(list, "history").unwrap_or(Value::Null))
}

/// The history function (R-history@1; the reference's `historyRecipe`): a wave with
/// DATA appends its arrays as one entry, keeps the last `n` and sends the list once; a
/// wave without DATA is no entry and sends nothing.
fn history_fn(n: usize, out: fn(&[Vec<Vec<AnyValue>>]) -> AnyValue) -> NodeFn {
    Rc::new(move |ctx: &Ctx| {
        let wave: Vec<Vec<AnyValue>> = ctx
            .dep(0)
            .raw_waves()
            .iter()
            .filter(|w| !w.is_empty())
            .cloned()
            .collect();
        if wave.is_empty() {
            return;
        }
        let mut list = list_of(ctx);
        list.push(wave);
        let excess = list.len().saturating_sub(n);
        list.drain(..excess);
        let value = out(&list);
        ctx.state_set(HistoryList(list));
        ctx.down(vec![Message::Data(value)]);
    })
}

/// The options of [`history`] (R-history@1, graphrefly-rs:D17 (1)).
#[derive(Clone, Debug, Default)]
pub struct HistoryOpts {
    /// The node's id; by default a free `history`, `history1`, ...
    /// (graphrefly-rs:D17 (2)).
    pub name: Option<String>,
}

impl HistoryOpts {
    /// Options naming the node `name` (R-history@1).
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
        }
    }
}

/// A node over `source` whose value is the list of the last `n` waves in which
/// `source` sent DATA since the node was activated, oldest first, each entry the
/// wave's arrays of DATA payloads (R-history@1). It has the default policies: an
/// INVALIDATE removes its value and keeps the list, an ERROR ends it without a list for
/// that wave, and the source's end ends it. It carries the recipe
/// `{ ref: "history", config: { n } }`, so a checkpoint saves the list (R-checkpoint@3).
///
/// # Panics
///
/// Panics when `n` is 0, and as [`Graph::node_opts`] does.
pub fn history<T: Clone + 'static>(
    g: &Graph,
    source: &Node<T>,
    n: usize,
    opts: HistoryOpts,
) -> Node<Vec<Vec<Vec<T>>>> {
    // Refused before a default name is taken, as the reference refuses before naming.
    let label = opts.name.as_deref().unwrap_or("history");
    assert!(n >= 1, "history {label}: n must be a positive integer");
    let id = opts.name.unwrap_or_else(|| g.module_name("history"));
    register_encoders();
    register_list_encoder::<T>();
    let f = history_fn(n, typed_list::<T>);
    g.node_opts(
        vec![source.erased()],
        move |ctx: &Ctx| f(ctx),
        GraphNodeOpts::named(id).with_node(NodeOpts {
            recipe: Some(recipe(HISTORY_REF, serde_json::json!({ "n": n }))),
            ..NodeOpts::default()
        }),
    )
}

/// Restores a history node (`history`, R-history@1, R-checkpoint@3): its config gives
/// `n`, and the restored node sends its list as JSON.
pub struct HistoryRestoreDescriptor;

impl GraphRestoreDescriptor for HistoryRestoreDescriptor {
    fn ref_(&self) -> &str {
        HISTORY_REF
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        // Built over one source; a checkpoint that gives it another number is refused
        // (R-checkpoint@4, graphrefly:D836).
        if ctx.deps.len() != 1 {
            return Err(GraphRestoreError::new(format!(
                "not restorable: {}: history: it takes 1 source, got {}",
                ctx.id,
                ctx.deps.len()
            )));
        }
        let n = ctx
            .config
            .and_then(|config| config.get("n"))
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n >= 1)
            .ok_or_else(|| {
                GraphRestoreError::new(format!(
                    "not restorable: {}: its recipe has no positive 'n'",
                    ctx.id
                ))
            })?;
        register_encoders();
        Ok(RestoreNodeDefinition {
            factory: "history".to_owned(),
            kind: RestoreNodeKind::NodeJson(history_fn(n, json_list)),
            opts: restored_opts(ctx.checkpoint)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use serde_json::json;

    use super::*;
    use crate::checkpoint::{default_restore_registry, restore_graph, RestoreGraphOptions};
    use crate::graph::graph;
    use crate::modules::test_support::{Trace, Unsub};
    use crate::node::{OutputStatus, Policy, State};

    fn ok() -> Result<(), ()> {
        Ok(())
    }

    type Fixture = (Graph, State<i32>, Node<Vec<Vec<Vec<i32>>>>, Trace, Unsub);

    fn setup(n: usize) -> Fixture {
        let g = graph();
        let s = g.state_empty_opts::<i32>(GraphNodeOpts::named("s"));
        let h = history(&g, &s, n, HistoryOpts::named("h"));
        let t = Trace::new();
        let k = t.sub("k", "h", &h);
        (g, s, h, t, k)
    }

    #[test]
    fn a_late_subscriber_gets_the_sources_last_n_waves_oldest_first() {
        let (_g, s, h, t, _k) = setup(3);
        for v in 1..=4 {
            s.set(v);
        }
        let mut late = None;
        assert_eq!(
            t.during(|| late = Some(t.sub("late", "h", &h))),
            ["late <- h: [START, DATA([[[2]],[[3]],[[4]]])]"]
        );
    }

    #[test]
    fn equal_values_are_occurrences_and_an_array_keeps_its_values_together() {
        let (g, s, h, _t, _k) = setup(4);
        s.set(7);
        s.set(7);
        g.batch(|| {
            s.set(8);
            s.set(9);
            ok()
        })
        .unwrap();
        assert_eq!(
            h.cache(),
            Some(vec![vec![vec![7]], vec![vec![7]], vec![vec![8, 9]]])
        );
    }

    #[test]
    fn a_dependent_gets_the_list_like_any_value() {
        let (g, s, h, _t, _k) = setup(2);
        for v in 1..=3 {
            s.set(v);
        }
        let seen = Rc::new(RefCell::new(Vec::new()));
        let d = {
            let seen = seen.clone();
            g.node::<(), _>(vec![h.erased()], move |ctx| {
                seen.borrow_mut().push(
                    ctx.dep(0)
                        .value::<Vec<Vec<Vec<i32>>>>()
                        .map(|v| (*v).clone()),
                );
            })
        };
        let _kd = d.subscribe(|_| {});
        assert_eq!(*seen.borrow(), [Some(vec![vec![vec![2]], vec![vec![3]]])]);
    }

    #[test]
    fn a_resolved_array_is_not_recorded_and_a_wave_without_values_sends_nothing() {
        let g = graph();
        let s = g.state_empty::<i32>();
        let f = g.node::<i32, _>(vec![s.erased()], |ctx| {
            if let Some(v) = ctx.dep(0).value::<i32>() {
                if *v % 2 == 0 {
                    ctx.down(vec![Message::Data(v as AnyValue)]);
                }
            }
        });
        let h = history(&g, &f, 3, HistoryOpts::named("h"));
        let t = Trace::new();
        let _k = t.sub("k", "h", &h);
        s.set(2);
        assert_eq!(t.during(|| s.set(3)), ["k <- h: [PENDING, RESOLVED]"]);
        assert_eq!(h.cache(), Some(vec![vec![vec![2]]]));
    }

    // D812 (3): the auto INVALIDATE policy keeps the list.
    #[test]
    fn an_invalidate_removes_its_value_and_keeps_the_list_and_deactivation_drops_it() {
        let (_g, s, h, t, k) = setup(3);
        s.set(1);
        s.set(2);
        s.invalidate();
        let mut late = None;
        assert_eq!(
            t.during(|| late = Some(t.sub("late", "h", &h))),
            ["late <- h: [START]"]
        );
        let out: Vec<String> = t
            .during(|| s.set(3))
            .into_iter()
            .filter(|l| l.starts_with("late <-"))
            .collect();
        assert_eq!(out, ["late <- h: [PENDING, DATA([[[1]],[[2]],[[3]]])]"]);
        k();
        late.take().unwrap()();
        s.set(4);
        let _k = h.subscribe(|_| {});
        assert_eq!(h.cache(), Some(vec![vec![vec![4]]]));
    }

    #[test]
    fn arrays_before_an_invalidate_in_the_same_wave_are_not_part_of_that_waves_entry() {
        let g = graph();
        let trigger = g.state_empty::<String>();
        let x = g.node::<String, _>(vec![trigger.erased()], |ctx| {
            let last = ctx.dep(0).values::<String>().last().map(|v| (**v).clone());
            match last.as_deref() {
                Some("go") => {
                    let d = |v: &str| Message::Data(Rc::new(v.to_owned()) as AnyValue);
                    ctx.down(vec![d("a")]);
                    ctx.down(vec![Message::Invalidate]);
                    ctx.down(vec![d("b")]);
                }
                Some(v) => ctx.down(vec![Message::Data(Rc::new(v.to_owned()) as AnyValue)]),
                None => {}
            }
        });
        let h = history(&g, &x, 5, HistoryOpts::named("h"));
        let t = Trace::new();
        let _k = t.sub("k", "h", &h);
        trigger.set("v1".to_owned());
        assert_eq!(
            t.during(|| trigger.set("go".to_owned())),
            [
                "k <- h: [PENDING, INVALIDATE]",
                "k <- h: [PENDING, DATA([[[\"v1\"]],[[\"b\"]]])]"
            ]
        );
    }

    #[test]
    fn a_wave_whose_only_value_comes_before_an_invalidate_is_not_an_entry() {
        let g = graph();
        let a = g.state(1i32);
        let h = history(&g, &a, 5, HistoryOpts::named("h"));
        let t = Trace::new();
        let _k = t.sub("k", "h", &h);
        let out = t.during(|| {
            g.batch(|| {
                a.set(7);
                a.invalidate();
                ok()
            })
            .unwrap();
        });
        assert_eq!(out, ["k <- h: [PENDING, INVALIDATE]"]);
        assert_eq!(
            t.during(|| a.set(8)),
            ["k <- h: [PENDING, DATA([[[1]],[[8]]])]"]
        );
    }

    #[test]
    fn a_wave_with_data_and_the_sources_error_ends_it_with_no_list_for_that_wave() {
        let g = graph();
        let a = g.state(1i32);
        let h = history(&g, &a, 5, HistoryOpts::named("h"));
        let t = Trace::new();
        let _k = t.sub("k", "h", &h);
        let out = t.during(|| {
            g.batch(|| {
                a.set(5);
                a.error("E");
                ok()
            })
            .unwrap();
        });
        assert_eq!(out, ["k <- h: [PENDING, ERROR(\"E\")]"]);
        assert_eq!(h.cache(), Some(vec![vec![vec![1]]]));
        assert_eq!(h.status().output, OutputStatus::Errored);
    }

    #[test]
    fn the_sources_end_ends_it_and_a_new_subscriber_gets_the_list_and_the_terminal() {
        let (_g, s, h, t, _k) = setup(3);
        s.set(1);
        s.set(2);
        s.complete();
        let mut late = None;
        assert_eq!(
            t.during(|| late = Some(t.sub("late", "h", &h))),
            ["late <- h: [START, DATA([[[1]],[[2]]]), COMPLETE]"]
        );
    }

    #[test]
    fn n_counts_waves_and_an_entry_keeps_how_its_wave_was_split_into_arrays() {
        let g = graph();
        let s = g.state(vec![1i32]);
        let x = g.node::<i32, _>(vec![s.erased()], |ctx| {
            for v in ctx
                .dep(0)
                .value::<Vec<i32>>()
                .map(|v| (*v).clone())
                .unwrap_or_default()
            {
                ctx.down(vec![Message::Data(Rc::new(v) as AnyValue)]);
            }
        });
        let h = history(&g, &x, 2, HistoryOpts::named("h"));
        let t = Trace::new();
        let _k = t.sub("k", "h", &h);
        assert_eq!(h.cache(), Some(vec![vec![vec![1]]]));
        assert_eq!(
            t.during(|| s.set(vec![2, 3])),
            ["k <- h: [PENDING, DATA([[[1]],[[2],[3]]])]"]
        );
        s.set(vec![4]);
        assert_eq!(h.cache(), Some(vec![vec![vec![2], vec![3]], vec![vec![4]]]));
        let y = g.node::<i32, _>(vec![s.erased()], |ctx| {
            let values = ctx
                .dep(0)
                .value::<Vec<i32>>()
                .map(|v| (*v).clone())
                .unwrap_or_default();
            ctx.down(
                values
                    .into_iter()
                    .map(|v| Message::Data(Rc::new(v) as AnyValue))
                    .collect(),
            );
        });
        let hy = history(&g, &y, 2, HistoryOpts::named("hy"));
        let _ky = hy.subscribe(|_| {});
        s.set(vec![5, 6]);
        assert_eq!(hy.cache(), Some(vec![vec![vec![4]], vec![vec![5, 6]]]));
    }

    #[test]
    fn n_must_be_a_positive_integer() {
        let g = graph();
        let s = g.state_empty::<i32>();
        let refused = catch_unwind(AssertUnwindSafe(|| {
            history(&g, &s, 0, HistoryOpts::named("h"))
        }));
        let message = refused
            .err()
            .and_then(|p| p.downcast::<String>().ok())
            .unwrap();
        assert!(message.contains("n must be a positive integer"));
    }

    #[test]
    fn it_carries_its_recipe_so_a_checkpoint_saves_the_list_and_a_restore_brings_it_back() {
        let (g, s, h, _t, _k) = setup(3);
        assert_eq!(
            h.definition().recipe,
            Some(json!({ "ref": "history", "config": { "n": 3 } }))
        );
        for v in 1..=4 {
            s.set(v);
        }
        let cp = g.checkpoint().unwrap();
        let saved = cp.nodes.iter().find(|n| n.id == "h").unwrap();
        assert_eq!(saved.policies.invalidate, Policy::Auto);
        assert_eq!(saved.private_state, Some(json!([[[2]], [[3]], [[4]]])));
        let r = restore_graph(cp, RestoreGraphOptions::new(default_restore_registry())).unwrap();
        let rh = r.find("h").unwrap().as_node::<Value>();
        let rt = Trace::new();
        let mut k = None;
        assert_eq!(
            rt.during(|| k = Some(rt.sub("k", "h", &rh))),
            ["k <- h: [START, DATA([[[2]],[[3]],[[4]]])]"]
        );
        r.find("s")
            .unwrap()
            .as_state::<Value>()
            .unwrap()
            .set(json!(5));
        assert_eq!(rh.cache(), Some(json!([[[3]], [[4]], [[5]]])));
    }

    // checkpoint.test.mjs (D812): a restored history keeps its list across an INVALIDATE.
    #[test]
    fn a_restored_history_needs_no_rerun_and_keeps_its_list_across_an_invalidate() {
        let pair = || {
            let (g, s, h, t, k) = setup(3);
            for v in 1..=3 {
                s.set(v);
            }
            let cp = g.checkpoint().unwrap();
            (g, s, h, t, k, cp)
        };
        let restore = |cp| {
            let r =
                restore_graph(cp, RestoreGraphOptions::new(default_restore_registry())).unwrap();
            let s = r.find("s").unwrap().as_state::<Value>().unwrap();
            let h = r.find("h").unwrap().as_node::<Value>();
            (r, s, h)
        };
        let (_g, s, h, _t, _k, cp) = pair();
        let (_r, rs, rh) = restore(cp.clone());
        let rt = Trace::new();
        let mut k = None;
        assert_eq!(
            rt.during(|| k = Some(rt.sub("k", "h", &rh))),
            ["k <- h: [START, DATA([[[1]],[[2]],[[3]]])]"]
        );
        s.invalidate();
        s.set(9);
        rs.invalidate();
        rs.set(json!(9));
        assert_eq!(rh.cache(), Some(json!([[[2]], [[3]], [[9]]])));
        assert_eq!(
            serde_json::to_value(h.cache().unwrap()).unwrap(),
            rh.cache().unwrap()
        );
        // Unseen before the first subscription: the write after it is seen.
        let (_u, us, uh) = restore(cp);
        us.invalidate();
        us.set(json!(9));
        let _uk = uh.subscribe(|_| {});
        assert_eq!(uh.cache(), Some(json!([[[2]], [[3]], [[9]]])));
    }
    // A refused history takes no default name (the reference refuses before naming).
    #[test]
    fn a_refused_history_takes_no_default_name() {
        let g = crate::graph::graph();
        let s = g.state(1i32);
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            history(&g, &s, 0, HistoryOpts::default());
        }));
        assert!(refused.is_err());
        let h = history(&g, &s, 1, HistoryOpts::default());
        assert_eq!(h.erased().graph_id(), "history");
    }
}
