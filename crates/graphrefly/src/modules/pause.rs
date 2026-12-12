//! Pause as a node placed in the graph (R-pause@2), ported from the root reference's
//! `reference/modules/pause.mjs` and the pause function of
//! `reference/operators/gate.mjs`.
//!
//! A pausable is one node after one input that depends on a lock state: a plain state
//! node whose value is the JSON list of the locks held. [`Pausable::pause`] and
//! [`Pausable::resume`] set the lock state with a function (R-request-order), so the
//! lock state is the only copy of the locks and two controllers acting in one wave do
//! not lose each other's. While any lock is held nothing goes out and every array that
//! arrives is held, in order and with its boundaries; the final resume sends every
//! held array in one wave, each as it arrived. An INVALIDATE passes at once and drops
//! what was held before it; a terminal passes at once and drops what was held, unless
//! the locks after its wave are none, and then what was held goes out first. The held
//! arrays are the node's private state, saved by a checkpoint.

use std::cell::RefCell;
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Once;

use serde_json::Value;

use super::{arrays_from_json, arrays_json, core_named, data_of, recipe, terminal_msg};
use crate::checkpoint::{
    register_checkpoint_json_encoder, restored_opts, GraphRestoreDescriptor, GraphRestoreResult,
    RestoreDefineCtx, RestoreNodeDefinition, RestoreNodeKind,
};
use crate::ctx::{Ctx, DepTerminal, DepView};
use crate::graph::{Graph, GraphNodeOpts};
use crate::node::{Node, NodeFn, NodeOpts, Policy, State, StateWrite};
use crate::protocol::{AnyValue, Message};

/// The recipe reference of a pausable (R-pause@2, R-checkpoint@3).
pub const PAUSABLE_REF: &str = "pause.pausable";

/// The arrays a pausable holds: its private state.
struct Held(Vec<Vec<AnyValue>>);

pub(crate) fn register_encoders() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        register_checkpoint_json_encoder::<Held>(|held, path| arrays_json(&held.0, path));
    });
}

/// What the pausable holds: its own state, or the JSON a restore brought back.
fn held_of(ctx: &Ctx) -> Vec<Vec<AnyValue>> {
    if let Some(held) = ctx.state_get::<Held>() {
        return held.0.clone();
    }
    ctx.state_get::<Value>()
        .map(|saved| arrays_from_json(&saved))
        .unwrap_or_default()
}

/// Whether a lock state, as `locks` shows it to a function, holds a lock (R-pause@2):
/// only a non-empty list does. A lock state without a value, or whose value is no list
/// (a JSON array or a `Vec<String>`), holds none. A source that must stop working
/// declares the lock state as a dependency and reads it with this.
#[must_use]
pub fn is_paused(locks: &DepView<'_>) -> bool {
    if let Some(list) = locks.value::<Value>() {
        return list.as_array().is_some_and(|l| !l.is_empty());
    }
    locks.value::<Vec<String>>().is_some_and(|l| !l.is_empty())
}

fn errored(dep: &DepView<'_>) -> bool {
    matches!(dep.terminal(), Some(DepTerminal::Error(_)))
}

/// The pausable's function (R-pause@2; the reference's `pausableFn`).
pub(crate) fn pausable_fn(ctx: &Ctx) {
    let input = ctx.dep(0);
    let control = ctx.dep(1);
    let mut held = held_of(ctx);
    if input.invalidated() {
        held.clear();
        ctx.down(vec![Message::Invalidate]);
    }
    // A restored pausable's first run: a source that holds no value now was invalidated
    // while the graph was saved, and what was held is dropped (R-checkpoint@3).
    if ctx.seed.is_some() && !input.has() {
        held.clear();
    }
    // The lock state's ERROR ends the pausable without what was held, unless the input
    // ended with an ERROR of its own, which comes first in declared order.
    if errored(&control) && !errored(&input) {
        ctx.state_set(Held(Vec::new()));
        if let Some(t) = control.terminal() {
            ctx.down(vec![terminal_msg(t)]);
        }
        return;
    }
    held.extend(input.raw_waves().iter().filter(|w| !w.is_empty()).cloned());
    let end = input.terminal().map(terminal_msg);
    if is_paused(&control) {
        ctx.state_set(Held(if end.is_some() { Vec::new() } else { held }));
        if let Some(end) = end {
            ctx.down(vec![end]);
        }
        return;
    }
    ctx.state_set(Held(Vec::new()));
    let last = held.len().checked_sub(1);
    for (i, array) in held.iter().enumerate() {
        let mut msgs = data_of(array);
        if Some(i) == last {
            if let Some(end) = &end {
                msgs.push(end.clone());
            }
        }
        ctx.down(msgs);
    }
    if let (Some(end), None) = (end, last) {
        ctx.down(vec![end]);
    }
}

/// Functions by address; a weak reference keeps an address from being used again.
type Listed = HashMap<*const (), Weak<dyn Fn(&Ctx)>>;

thread_local! {
    /// The functions of this thread that run [`pausable_fn`], by address: those nodes are
    /// built with, and what a graph wraps round them (a restored first run, profiling).
    static PAUSABLE_FNS: RefCell<Listed> = RefCell::default();
}

/// Whether `f` is the pausable's function (the reference's `realFn(fn) === pausableFn`).
pub(crate) fn is_pausable_fn(f: &NodeFn) -> bool {
    PAUSABLE_FNS.with(|fns| fns.borrow().contains_key(&Rc::as_ptr(f).cast()))
}

pub(crate) fn mark_pausable_fn(f: &NodeFn) {
    PAUSABLE_FNS.with(|fns| {
        let mut fns = fns.borrow_mut();
        if fns.len() == fns.capacity() {
            fns.retain(|_, listed| listed.strong_count() > 0);
        }
        fns.insert(Rc::as_ptr(f).cast(), Rc::downgrade(f));
    });
}

/// The pausable's policies (R-pause@2): manual COMPLETE and ERROR, so the input's
/// terminal passes with the array it came in and the lock state's COMPLETE ends
/// nothing; manual INVALIDATE, so the input's INVALIDATE is the function's input.
pub(crate) fn pausable_node_opts() -> NodeOpts {
    NodeOpts {
        complete: Policy::Manual,
        error: Policy::Manual,
        invalidate: Policy::Manual,
        recipe: Some(recipe(PAUSABLE_REF, Value::Null)),
        ..NodeOpts::default()
    }
}

/// A fresh lock id, random so that a lock taken after a restore cannot be one already
/// held (R-pause@2).
fn fresh_lock(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    // RandomState's keys are random per process; no clock is read (graphrefly:D832).
    let mut a = RandomState::new().build_hasher();
    a.write_u64(n);
    let mut b = RandomState::new().build_hasher();
    b.write_u64(!n);
    format!("{prefix}#{:016x}{:016x}", a.finish(), b.finish())
}

/// A lock state and the handle that changes it (R-pause@2): each pause or resume is a
/// set of the lock state with a function, so the lock state is the only copy of the
/// locks. Several pausables given one `PauseLocks` are released by one resume, in one
/// wave.
#[derive(Clone)]
pub struct PauseLocks {
    /// The lock state: a JSON list of the locks held.
    pub locks: State<Value>,
    prefix: String,
}

impl PauseLocks {
    /// Takes `lock`, or a fresh random one when none is given, and returns it
    /// (R-pause@2). Taking a lock already held writes nothing.
    pub fn pause(&self, lock: Option<&str>) -> String {
        let taken = lock.map_or_else(|| fresh_lock(&self.prefix), str::to_owned);
        let add = taken.clone();
        self.locks
            .set(StateWrite::from_fn(move |held: Option<&Value>| {
                let mut list = held.and_then(Value::as_array).cloned().unwrap_or_default();
                let lock = Value::String(add);
                if list.contains(&lock) {
                    return None;
                }
                list.push(lock);
                Some(Value::Array(list))
            }));
        taken
    }

    /// Releases `lock` (R-pause@2); releasing a lock not held writes nothing.
    pub fn resume(&self, lock: &str) {
        let lock = Value::String(lock.to_owned());
        self.locks
            .set(StateWrite::from_fn(move |held: Option<&Value>| {
                let list = held.and_then(Value::as_array)?;
                if !list.contains(&lock) {
                    return None;
                }
                Some(Value::Array(
                    list.iter().filter(|l| **l != lock).cloned().collect(),
                ))
            }));
    }
}

/// The lock state `<name>/locks` and its handle (R-pause@2): made with no lock held if
/// the graph has no such node, found otherwise, as after a restore. Its caller names
/// it; give it to several pausables through [`PausableOpts::locks`] so one resume
/// releases them in one wave, or declare it as a dependency of a source that must stop
/// working and read it with [`is_paused`].
///
/// # Panics
///
/// Panics when `<name>/locks` exists and is not a state.
pub fn pause_locks(g: &Graph, name: &str) -> PauseLocks {
    let locks_id = format!("{name}/locks");
    let locks = match g.find(&locks_id) {
        Some(found) => found
            .as_state::<Value>()
            .unwrap_or_else(|| panic!("pause_locks: {locks_id} is not a state")),
        None => g.state_opts(Value::Array(Vec::new()), GraphNodeOpts::named(locks_id)),
    };
    PauseLocks {
        locks,
        prefix: name.to_owned(),
    }
}

/// The options of [`pausable`] (R-pause@2, graphrefly-rs:D17 (1)).
#[derive(Clone, Default)]
pub struct PausableOpts {
    /// The pausable's id; by default a free `pausable`, `pausable1`, ...
    /// (graphrefly-rs:D17 (2)).
    pub name: Option<String>,
    /// A lock state shared with other pausables; by default the pausable's own
    /// `<id>/locks`.
    pub locks: Option<PauseLocks>,
}

impl PausableOpts {
    /// Options naming the pausable `name` (R-pause@2).
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }
}

/// A pausable node and the handle of its lock state (R-pause@2, graphrefly-rs:D17 (1)).
pub struct Pausable<T> {
    /// The pausable: it sends its input's arrays on, or holds them while paused.
    pub node: Node<T>,
    /// The lock state the pausable depends on: a JSON list of the locks held.
    pub locks: State<Value>,
    prefix: String,
}

impl<T> Clone for Pausable<T> {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            locks: self.locks.clone(),
            prefix: self.prefix.clone(),
        }
    }
}

impl<T: 'static> Pausable<T> {
    fn control(&self) -> PauseLocks {
        PauseLocks {
            locks: self.locks.clone(),
            prefix: self.prefix.clone(),
        }
    }

    /// Takes `lock`, or a fresh random one, and returns it (R-pause@2); see
    /// [`PauseLocks::pause`].
    pub fn pause(&self, lock: Option<&str>) -> String {
        self.control().pause(lock)
    }

    /// Releases `lock` (R-pause@2); see [`PauseLocks::resume`].
    pub fn resume(&self, lock: &str) {
        self.control().resume(lock);
    }
}

/// Places a pausable after `input` (R-pause@2): while its lock state holds any lock it
/// sends nothing and holds every array that arrives, and when the last lock is released
/// it sends them all in one wave, each as it arrived. It carries the recipe
/// `pause.pausable`, so a checkpoint saves what it holds (R-checkpoint@3).
///
/// # Panics
///
/// Panics when `input` is the lock state ("its inputs are distinct nodes"), and as
/// [`Graph::node_opts`] does (a taken id, another graph's node).
pub fn pausable<T: 'static>(g: &Graph, input: &Node<T>, opts: PausableOpts) -> Pausable<T> {
    if let Some(locks) = &opts.locks {
        // Refused before a default name is taken.
        let label = opts.name.as_deref().unwrap_or("pausable");
        assert!(
            !input.erased().ptr_eq(&locks.locks.erased()),
            "pausable {label}: its inputs are distinct nodes"
        );
    }
    let id = opts.name.unwrap_or_else(|| g.module_name("pausable"));
    let control = opts.locks.unwrap_or_else(|| pause_locks(g, &id));
    assert!(
        !input.erased().ptr_eq(&control.locks.erased()),
        "pausable {id}: its inputs are distinct nodes"
    );
    register_encoders();
    let node = g.node_opts::<T, _>(
        vec![input.erased(), control.locks.erased()],
        pausable_fn,
        GraphNodeOpts::named(id).with_node(pausable_node_opts()),
    );
    if let Some(function) = &node.definition().function {
        mark_pausable_fn(function);
    }
    Pausable {
        node,
        locks: control.locks,
        prefix: control.prefix,
    }
}

/// The handle of the pausable `name`, after a restore (graphrefly-rs:D17 (1)): its
/// lock state is the second dependency the pausable declares, so the handle changes
/// the locks that pause it (R-pause@2). A [`pause`](crate::pause()) node runs the same
/// function, and this is its handle too.
///
/// # Panics
///
/// Panics, writing nothing, when `g` has no node `name`, or when that node does not run
/// the pausable's function over an input and another node, a state.
pub fn pausable_of<T: 'static>(g: &Graph, name: &str) -> Pausable<T> {
    let node = Node::<T>::from_core(core_named(g, name, "pausable_of"));
    let definition = node.definition();
    let deps = definition.deps;
    assert!(
        definition.function.as_ref().is_some_and(is_pausable_fn)
            && deps.len() == 2
            && !deps[0].ptr_eq(&deps[1])
            && deps[1].is_state(),
        "pausable_of: {name} is not a pausable: its second input is not a lock state"
    );
    let locks = State::from_node(Node::from_core(deps[1].clone()));
    let locks_id = deps[1].graph_id();
    let prefix = locks_id
        .strip_suffix("/locks")
        .unwrap_or(&locks_id)
        .to_owned();
    Pausable {
        node,
        locks,
        prefix,
    }
}

/// Restores a pausable (`pause.pausable`, R-pause@2, R-checkpoint@3).
pub struct PausableRestoreDescriptor;

impl GraphRestoreDescriptor for PausableRestoreDescriptor {
    fn ref_(&self) -> &str {
        PAUSABLE_REF
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        // Built over an input and a lock state, distinct, the lock state a plain state
        // (R-pause@2), which a restore builds before the pausable; a checkpoint that gives
        // it others is refused (R-checkpoint@4, graphrefly:D836).
        let lock_state = |id: &String| ctx.graph.find(id).is_some_and(|n| n.core().is_state());
        if ctx.deps.len() != 2 || ctx.deps[0] == ctx.deps[1] || !lock_state(&ctx.deps[1]) {
            return Err(crate::checkpoint::unbuilt_dependencies(ctx.id));
        }
        register_encoders();
        let function: NodeFn = Rc::new(pausable_fn);
        mark_pausable_fn(&function);
        Ok(RestoreNodeDefinition {
            factory: "pausable".to_owned(),
            kind: RestoreNodeKind::NodeJson(function),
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
    use crate::graph::{graph, graph_opts, GraphOptions};
    use crate::modules::test_support::{Trace, Unsub};
    use crate::node::Lifecycle;

    fn ok() -> Result<(), ()> {
        Ok(())
    }

    type Fixture = (Graph, State<i32>, Pausable<i32>, Trace, Unsub);

    fn setup(initial: i32) -> Fixture {
        let g = graph();
        let a = g.state_opts(initial, GraphNodeOpts::named("a"));
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let t = Trace::new();
        let s = t.sub("s", "p", &p.node);
        (g, a, p, t, s)
    }

    #[test]
    fn nothing_is_forwarded_while_paused_and_the_final_resume_sends_every_held_array() {
        let (_g, a, p, t, _s) = setup(0);
        let lock = p.pause(None);
        let out = t.during(|| {
            a.set(1);
            a.set(2);
            p.resume(&lock);
        });
        assert_eq!(
            out,
            [
                "s <- p: [PENDING, RESOLVED]",
                "s <- p: [PENDING, RESOLVED]",
                "s <- p: [PENDING, DATA(1)]",
                "s <- p: [PENDING, DATA(2)]",
            ]
        );
    }

    #[test]
    fn every_pause_and_resume_is_a_wave_settled_by_resolved() {
        let (_g, _a, p, t, _s) = setup(0);
        let out = t.during(|| {
            let l = p.pause(None);
            p.resume(&l);
        });
        assert_eq!(
            out,
            ["s <- p: [PENDING, RESOLVED]", "s <- p: [PENDING, RESOLVED]"]
        );
    }

    #[test]
    fn locks_compose_and_are_idempotent_by_identity() {
        let (_g, a, p, t, _s) = setup(0);
        p.pause(Some("ui"));
        p.pause(Some("ui"));
        p.pause(Some("sync"));
        assert_eq!(p.locks.cache(), Some(json!(["ui", "sync"])));
        a.set(1);
        assert!(t.during(|| p.resume("nobody")).is_empty());
        p.resume("ui");
        assert_eq!(t.during(|| a.set(2)), ["s <- p: [PENDING, RESOLVED]"]);
        assert_eq!(
            t.during(|| p.resume("sync")),
            ["s <- p: [PENDING, DATA(1)]", "s <- p: [PENDING, DATA(2)]"]
        );
    }

    #[test]
    fn pause_is_directed() {
        let g = graph();
        let a = g.state(0i32);
        let t = Trace::new();
        let ps: Vec<Pausable<i32>> = (1..=3)
            .map(|i| pausable(&g, &a, PausableOpts::named(format!("p{i}"))))
            .collect();
        let _subs: Vec<_> = ps
            .iter()
            .enumerate()
            .map(|(i, p)| t.sub(&format!("sp{}", i + 1), &format!("p{}", i + 1), &p.node))
            .collect();
        ps[1].pause(None);
        let mut out = t.during(|| a.set(5));
        out.sort();
        assert_eq!(
            out,
            [
                "sp1 <- p1: [PENDING, DATA(5)]",
                "sp2 <- p2: [PENDING, RESOLVED]",
                "sp3 <- p3: [PENDING, DATA(5)]",
            ]
        );
    }

    #[test]
    fn a_pause_issued_during_a_wave_applies_at_the_wave_boundary() {
        let g = graph();
        let a = g.state(0i32);
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let t = Trace::new();
        let s1 = {
            let p = p.clone();
            let inner = t.sub("s1", "p", &p.node);
            let p2 = p.clone();
            let _pauser = p.node.subscribe(move |msgs: &[Message<AnyValue>]| {
                if msgs
                    .iter()
                    .any(|m| matches!(m, Message::Data(v) if v.downcast_ref::<i32>() == Some(&1)))
                {
                    p2.pause(Some("late"));
                }
            });
            (inner, _pauser)
        };
        let _s2 = t.sub("s2", "p", &p.node);
        assert_eq!(
            t.during(|| a.set(1)),
            [
                "s1 <- p: [PENDING, DATA(1)]",
                "s2 <- p: [PENDING, DATA(1)]",
                "s1 <- p: [PENDING, RESOLVED]",
                "s2 <- p: [PENDING, RESOLVED]",
            ]
        );
        assert_eq!(
            t.during(|| a.set(2)),
            [
                "s1 <- p: [PENDING, RESOLVED]",
                "s2 <- p: [PENDING, RESOLVED]"
            ]
        );
        drop(s1);
    }

    #[test]
    fn paused_before_activation_the_first_subscription_gets_no_value_until_resume() {
        let g = graph();
        let a = g.state(7i32);
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let lock = p.pause(None);
        assert_eq!(p.node.status().lifecycle, Lifecycle::Inactive);
        let t = Trace::new();
        let mut sub = None;
        assert_eq!(
            t.during(|| sub = Some(t.sub("s", "p", &p.node))),
            ["s <- p: [START]"]
        );
        assert_eq!(t.during(|| p.resume(&lock)), ["s <- p: [PENDING, DATA(7)]"]);
    }

    #[test]
    fn locks_survive_the_pausables_close() {
        let (_g, a, p, t, s) = setup(1);
        let lock = p.pause(None);
        s();
        a.set(2);
        let mut sub = None;
        assert_eq!(
            t.during(|| sub = Some(t.sub("s", "p", &p.node))),
            ["s <- p: [START]"]
        );
        assert_eq!(t.during(|| p.resume(&lock)), ["s <- p: [PENDING, DATA(2)]"]);
    }

    #[test]
    fn a_terminal_passes_while_paused_and_drops_what_was_held() {
        let (_g, a, p, t, _s) = setup(0);
        p.pause(None);
        a.set(5);
        assert_eq!(t.during(|| a.complete()), ["s <- p: [PENDING, COMPLETE]"]);
    }

    #[test]
    fn unpaused_an_array_with_data_and_a_terminal_passes_unchanged_paused_only_the_terminal() {
        for (error, shown) in [(false, "COMPLETE"), (true, "ERROR(\"boom\")")] {
            let end = |a: &State<i32>| {
                if error {
                    a.error("boom");
                } else {
                    a.complete();
                }
            };
            let (g, a, _p, t, _s) = setup(0);
            let out = t.during(|| {
                g.batch(|| {
                    a.set(5);
                    end(&a);
                    ok()
                })
                .unwrap();
            });
            assert_eq!(out, [format!("s <- p: [PENDING, DATA(5), {shown}]")]);
            let (h, b, q, t, _s) = setup(0);
            q.pause(None);
            let out = t.during(|| {
                h.batch(|| {
                    b.set(5);
                    end(&b);
                    ok()
                })
                .unwrap();
            });
            assert_eq!(out, [format!("s <- p: [PENDING, {shown}]")]);
        }
    }

    #[test]
    fn an_invalidate_while_paused_passes_at_once_and_the_resume_has_nothing_to_send() {
        let (_g, a, p, t, _s) = setup(1);
        let lock = p.pause(None);
        a.set(2);
        assert_eq!(
            t.during(|| a.invalidate()),
            ["s <- p: [PENDING, INVALIDATE]"]
        );
        assert_eq!(
            t.during(|| p.resume(&lock)),
            ["s <- p: [PENDING, RESOLVED]"]
        );
        p.pause(Some("again"));
        a.set(3);
        assert_eq!(
            t.during(|| p.resume("again")),
            ["s <- p: [PENDING, DATA(3)]"]
        );
    }

    #[test]
    fn every_array_that_arrives_while_paused_goes_out_in_order_each_as_it_arrived() {
        let (g, a, p, t, _s) = setup(0);
        let lock = p.pause(None);
        a.set(1);
        g.batch(|| {
            a.set(2);
            a.set(2);
            ok()
        })
        .unwrap();
        assert_eq!(
            t.during(|| p.resume(&lock)),
            [
                "s <- p: [PENDING, DATA(1)]",
                "s <- p: [PENDING, DATA(2), DATA(2)]"
            ]
        );
    }

    #[test]
    fn an_invalidate_that_reaches_downstream_drops_what_was_held_before_it() {
        let (_g, a, p, t, _s) = setup(0);
        let lock = p.pause(None);
        a.set(1);
        let out = t.during(|| {
            a.invalidate();
            a.set(2);
            p.resume(&lock);
        });
        assert_eq!(
            out,
            [
                "s <- p: [PENDING, INVALIDATE]",
                "s <- p: [PENDING, RESOLVED]",
                "s <- p: [PENDING, DATA(2)]",
            ]
        );
    }

    #[test]
    fn every_invalidate_drops_what_was_held_including_one_downstream_never_sees() {
        let (_g, a, p, t, _s) = setup(0);
        let lock = p.pause(None);
        a.set(1);
        a.invalidate();
        a.set(2);
        let out = t.during(|| {
            a.invalidate();
            a.set(3);
            p.resume(&lock);
        });
        assert_eq!(
            out,
            [
                "s <- p: [PENDING, RESOLVED]",
                "s <- p: [PENDING, RESOLVED]",
                "s <- p: [PENDING, DATA(3)]",
            ]
        );
    }

    fn saved_state(g: &Graph, id: &str) -> Option<Value> {
        g.checkpoint()
            .unwrap()
            .nodes
            .into_iter()
            .find(|n| n.id == id)
            .and_then(|n| n.private_state)
    }

    #[test]
    fn the_held_arrays_are_the_pausables_private_state() {
        let (g, a, p, _t, _s) = setup(0);
        let lock = p.pause(None);
        a.set(1);
        a.set(2);
        assert_eq!(saved_state(&g, "p"), Some(json!([[1], [2]])));
        a.invalidate();
        assert_eq!(saved_state(&g, "p"), Some(json!([])));
        p.resume(&lock);
        assert_eq!(
            p.node.cache(),
            None,
            "downstream ends absent, like upstream"
        );
    }

    #[test]
    fn a_source_that_must_stop_declares_the_lock_state_and_stops_in_its_own_function() {
        let g = graph();
        let control = pause_locks(&g, "ticker");
        let log = Rc::new(RefCell::new(Vec::<&str>::new()));
        let tick: Rc<RefCell<Option<crate::ctx::DeferredCtx>>> = Rc::new(RefCell::new(None));
        let ticker = {
            let (log, tick) = (log.clone(), tick.clone());
            g.node_opts::<i32, _>(
                vec![control.locks.erased()],
                move |ctx| {
                    let running = !is_paused(&ctx.dep(0));
                    log.borrow_mut()
                        .push(if running { "start" } else { "stop" });
                    *tick.borrow_mut() = running.then(|| ctx.defer());
                },
                GraphNodeOpts::named("ticker"),
            )
        };
        let t = Trace::new();
        let _s = t.sub("s", "ticker", &ticker);
        let send = |n: i32| {
            if let Some(later) = tick.borrow().clone() {
                later.down(vec![Message::Data(Rc::new(n))]);
            }
        };
        let out = t.during(|| {
            send(1);
            let lock = control.pause(None);
            send(2);
            control.resume(&lock);
            send(3);
        });
        assert_eq!(*log.borrow(), ["start", "stop", "start"]);
        assert_eq!(
            out,
            [
                "s <- ticker: [PENDING, DATA(1)]",
                "s <- ticker: [PENDING, RESOLVED]",
                "s <- ticker: [PENDING, RESOLVED]",
                "s <- ticker: [PENDING, DATA(3)]",
            ]
        );
    }

    #[test]
    fn several_pauses_issued_inside_one_wave_keep_every_lock() {
        let (g, a, p, t, _s) = setup(0);
        let tick = g.state(0i32);
        let _st = {
            let p = p.clone();
            tick.subscribe(move |msgs: &[Message<AnyValue>]| {
                if matches!(msgs.first(), Some(Message::Pending)) {
                    p.pause(Some("x"));
                    p.pause(Some("y"));
                }
            })
        };
        tick.set(1);
        assert_eq!(p.locks.cache(), Some(json!(["x", "y"])));
        p.resume("x");
        assert_eq!(t.during(|| a.set(1)), ["s <- p: [PENDING, RESOLVED]"]);
    }

    #[test]
    fn values_held_before_an_invalidate_that_nothing_followed_are_dropped_on_resume() {
        let (_g, a, p, t, _s) = setup(0);
        let lock = p.pause(None);
        a.set(1);
        let out = t.during(|| {
            a.invalidate();
            p.resume(&lock);
        });
        assert_eq!(
            out,
            [
                "s <- p: [PENDING, INVALIDATE]",
                "s <- p: [PENDING, RESOLVED]"
            ]
        );
        assert_eq!(p.node.cache(), None);
    }

    #[test]
    fn paused_before_p_had_a_value_values_held_before_an_invalidate_are_dropped() {
        let g = graph();
        let a = g.state(0i32);
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let lock = p.pause(None);
        let t = Trace::new();
        let _s = t.sub("s", "p", &p.node);
        a.set(1);
        let out = t.during(|| {
            a.invalidate();
            p.resume(&lock);
        });
        assert_eq!(
            out,
            ["s <- p: [PENDING, RESOLVED]", "s <- p: [PENDING, RESOLVED]"]
        );
        assert_eq!(p.node.cache(), None);
    }

    #[test]
    fn after_a_resume_nothing_is_sent_twice() {
        let (_g, a, p, t, _s) = setup(0);
        let out: Vec<String> = t
            .during(|| {
                let first = p.pause(None);
                a.set(1);
                p.resume(&first);
                a.set(2);
                let second = p.pause(None);
                a.set(3);
                p.resume(&second);
            })
            .into_iter()
            .filter(|l| !l.ends_with("[PENDING, RESOLVED]"))
            .collect();
        assert_eq!(
            out,
            [
                "s <- p: [PENDING, DATA(1)]",
                "s <- p: [PENDING, DATA(2)]",
                "s <- p: [PENDING, DATA(3)]",
            ]
        );
    }

    #[test]
    fn arrays_keep_their_boundaries_and_an_invalidate_drops_the_ones_before_it() {
        let g = graph();
        let src_ctx: Rc<RefCell<Option<crate::ctx::DeferredCtx>>> = Rc::new(RefCell::new(None));
        let src = {
            let src_ctx = src_ctx.clone();
            g.producer::<i32, _>(move |ctx| *src_ctx.borrow_mut() = Some(ctx.defer()))
        };
        let p = pausable(&g, &src, PausableOpts::named("p"));
        let t = Trace::new();
        let _s = t.sub("s", "p", &p.node);
        let lock = p.pause(None);
        let src = src_ctx.borrow().clone().unwrap();
        let d = |v: i32| Message::Data(Rc::new(v) as AnyValue);
        src.down(vec![d(1)]);
        let out: Vec<String> = t
            .during(|| {
                src.down(vec![Message::Invalidate]);
                src.down(vec![d(2), d(3)]);
                src.down(vec![d(4), d(5)]);
                p.resume(&lock);
            })
            .into_iter()
            .filter(|l| !l.ends_with("[PENDING, RESOLVED]"))
            .collect();
        assert_eq!(
            out,
            [
                "s <- p: [PENDING, DATA(2), DATA(3)]",
                "s <- p: [PENDING, DATA(4), DATA(5)]",
            ]
        );
    }

    #[test]
    fn placed_before_a_node_the_node_runs_once_on_every_held_array_at_resume() {
        let g = graph();
        let a = g.state(0i32);
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let seen: Rc<RefCell<Vec<Vec<Vec<i32>>>>> = Rc::new(RefCell::new(Vec::new()));
        let n = {
            let seen = seen.clone();
            g.node_opts::<i32, _>(
                vec![p.node.erased()],
                move |ctx| {
                    let waves: Vec<Vec<i32>> = ctx
                        .dep(0)
                        .waves::<i32>()
                        .into_iter()
                        .map(|w| w.into_iter().map(|v| *v).collect())
                        .collect();
                    seen.borrow_mut().push(waves);
                    if let Some(v) = ctx.dep(0).value::<i32>() {
                        ctx.down(vec![Message::Data(v as AnyValue)]);
                    }
                },
                GraphNodeOpts::named("n"),
            )
        };
        let t = Trace::new();
        let _s = t.sub("s", "n", &n);
        seen.borrow_mut().clear();
        let lock = p.pause(None);
        a.set(1);
        g.batch(|| {
            a.set(2);
            a.set(3);
            ok()
        })
        .unwrap();
        assert!(seen.borrow().iter().all(|w| w.iter().all(Vec::is_empty)));
        seen.borrow_mut().clear();
        assert_eq!(t.during(|| p.resume(&lock)), ["s <- n: [PENDING, DATA(3)]"]);
        assert_eq!(*seen.borrow(), [vec![vec![1], vec![2, 3]]]);
    }

    #[test]
    fn the_lock_state_is_the_authority() {
        let (_g, _a, p, _t, _s) = setup(1);
        p.locks.set(json!(["p#saved"]));
        p.resume("p#saved");
        assert_eq!(p.locks.cache(), Some(json!([])));
    }

    #[test]
    fn two_pauses_made_in_one_wave_both_hold_and_a_default_lock_never_repeats() {
        let g = graph();
        let a = g.state(1i32);
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let locks = Rc::new(RefCell::new(Vec::<String>::new()));
        let _s = {
            let (p, locks) = (p.clone(), locks.clone());
            a.subscribe(move |msgs: &[Message<AnyValue>]| {
                if !matches!(msgs.first(), Some(Message::Start)) {
                    let x = p.pause(None);
                    let y = p.pause(None);
                    locks.borrow_mut().extend([x, y]);
                }
            })
        };
        let t = Trace::new();
        let _t = t.sub("t", "p", &p.node);
        a.set(2);
        let taken = locks.borrow().clone();
        assert_eq!(taken.len(), 2);
        assert_ne!(taken[0], taken[1]);
        assert!(taken[0].starts_with("p#"));
        assert_eq!(p.locks.cache(), Some(json!(taken)));
        p.resume(&taken[0]);
        assert_eq!(p.locks.cache(), Some(json!([taken[1]])));
    }

    // graphrefly:D830 (4) (R-pause@2).
    #[test]
    fn in_a_wave_that_also_changes_the_locks_the_locks_after_the_wave_decide_for_the_terminal() {
        for (error, shown) in [(false, "COMPLETE"), (true, "ERROR(\"boom\")")] {
            let end = |a: &State<i32>| {
                if error {
                    a.error("boom");
                } else {
                    a.complete();
                }
            };
            for release_first in [true, false] {
                let (g, a, p, t, _s) = setup(0);
                let lock = p.pause(None);
                a.set(5);
                a.set(6);
                let got = t.during(|| {
                    g.batch(|| {
                        if release_first {
                            p.resume(&lock);
                            end(&a);
                        } else {
                            end(&a);
                            p.resume(&lock);
                        }
                        ok()
                    })
                    .unwrap();
                });
                assert_eq!(
                    got,
                    [
                        "s <- p: [PENDING, DATA(5)]".to_owned(),
                        format!("s <- p: [PENDING, DATA(6), {shown}]")
                    ],
                    "release first: {release_first}"
                );
            }
            let (h, b, q, t, _s) = setup(0);
            let got = t.during(|| {
                h.batch(|| {
                    b.set(5);
                    end(&b);
                    q.pause(None);
                    ok()
                })
                .unwrap();
            });
            assert_eq!(got, [format!("s <- p: [PENDING, {shown}]")]);
        }
    }

    // gate.test.mjs: the recipe, and restore on a requiring graph.
    #[test]
    fn a_pausable_carries_its_recipe_so_a_requiring_graph_takes_it_and_a_restore_builds_it() {
        let g = graph_opts(GraphOptions {
            require_recipe: true,
            ..GraphOptions::default()
        });
        let s = g.state_opts(json!(1), GraphNodeOpts::named("s"));
        let p = pausable(&g, &s, PausableOpts::named("p"));
        assert_eq!(
            p.node.definition().recipe,
            Some(json!({ "ref": "pause.pausable", "config": null }))
        );
        let _k = p.node.subscribe(|_| {});
        let cp = g.checkpoint().unwrap();
        let mut options = RestoreGraphOptions::new(default_restore_registry());
        options.graph.require_recipe = true;
        let r = restore_graph(cp, options).unwrap();
        assert_eq!(
            r.find("p").unwrap().as_node::<Value>().cache(),
            Some(json!(1))
        );
    }

    // gate.test.mjs: what a pausable holds is saved as JSON; a restored one sends it.
    #[test]
    fn a_pausable_that_holds_arrays_is_captured_with_them_and_the_restored_one_sends_them() {
        let g = graph();
        let s = g.state_empty_opts::<i32>(GraphNodeOpts::named("s"));
        let l = pause_locks(&g, "l");
        let p = pausable(
            &g,
            &s,
            PausableOpts {
                name: Some("p".into()),
                locks: Some(l.clone()),
            },
        );
        let _k = p.node.subscribe(|_| {});
        s.set(1);
        l.locks.set(json!(["A"]));
        s.set(2);
        g.batch(|| {
            s.set(3);
            s.set(4);
            ok()
        })
        .unwrap();
        let cp = g.checkpoint().unwrap();
        let p_saved = cp.nodes.iter().find(|n| n.id == "p").unwrap();
        assert_eq!(p_saved.private_state, Some(json!([[2], [3, 4]])));
        let r = restore_graph(cp, RestoreGraphOptions::new(default_restore_registry())).unwrap();
        let rp = pausable_of::<Value>(&r, "p");
        let t = Trace::new();
        let _k = t.sub("k", "p", &rp.node);
        rp.locks.set(json!([]));
        assert_eq!(t.data("k"), ["1", "2", "3", "4"]);
        assert_eq!(rp.node.cache(), Some(json!(4)));
    }

    #[test]
    fn one_node_given_as_both_inputs_is_refused() {
        let g = graph();
        let l = pause_locks(&g, "x");
        let refused = catch_unwind(AssertUnwindSafe(|| {
            pausable(
                &g,
                l.locks.node(),
                PausableOpts {
                    name: Some("p".into()),
                    locks: Some(l.clone()),
                },
            )
        }));
        let message = refused
            .err()
            .and_then(|p| p.downcast::<String>().ok())
            .unwrap();
        assert!(message.contains("its inputs are distinct nodes"));
        let ids: Vec<String> = g.describe().into_iter().map(|n| n.id).collect();
        assert_eq!(ids, ["x/locks"], "no node is left behind");
    }

    #[test]
    fn a_lock_state_whose_value_is_no_list_holds_no_lock() {
        let run = |value: Value| {
            let g = graph();
            let s = g.state(1i32);
            let l = pause_locks(&g, "l");
            l.locks.set(value);
            let p = pausable(
                &g,
                &s,
                PausableOpts {
                    name: Some("p".into()),
                    locks: Some(l),
                },
            );
            let t = Trace::new();
            let mut sub = None;
            let first = t.during(|| sub = Some(t.sub("k", "p", &p.node)));
            let next = t.during(|| s.set(2));
            (first, next, p.node.status().is_terminal())
        };
        for value in [
            json!("A"),
            json!(""),
            json!(1),
            json!(true),
            json!({"A": true}),
            Value::Null,
        ] {
            assert_eq!(
                run(value.clone()),
                (
                    vec!["k <- p: [START, DATA(1)]".to_owned()],
                    vec!["k <- p: [PENDING, DATA(2)]".to_owned()],
                    false
                ),
                "a lock state that holds {value}"
            );
        }
        assert_eq!(
            run(json!(["A"])),
            (
                vec!["k <- p: [START]".to_owned()],
                vec!["k <- p: [PENDING, RESOLVED]".to_owned()],
                false
            )
        );
        assert_eq!(
            run(json!([])),
            (
                vec!["k <- p: [START, DATA(1)]".to_owned()],
                vec!["k <- p: [PENDING, DATA(2)]".to_owned()],
                false
            )
        );
    }

    // checkpoint.test.mjs, F6.
    #[test]
    fn a_paused_pausable_is_restored_with_its_locks_and_held_arrays() {
        let g = graph();
        let a = g.state_opts(1i32, GraphNodeOpts::named("a"));
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let t = Trace::new();
        let _s = t.sub("s", "p", &p.node);
        p.pause(Some("L"));
        a.set(2);
        a.set(3);
        let cp = g.checkpoint().unwrap();
        let r = restore_graph(cp, RestoreGraphOptions::new(default_restore_registry())).unwrap();
        let rp = pausable_of::<Value>(&r, "p");
        assert_eq!(rp.locks.cache(), Some(json!(["L"])));
        let rt = Trace::new();
        let _rs = rt.sub("s", "p", &rp.node);
        let restored = rt.during(|| rp.resume("L"));
        assert_eq!(restored, t.during(|| p.resume("L")));
        assert_eq!(
            restored,
            ["s <- p: [PENDING, DATA(2)]", "s <- p: [PENDING, DATA(3)]"]
        );
        assert!(rt.during(|| rp.resume("L")).is_empty());
        let ra = r.find("a").unwrap().as_state::<Value>().unwrap();
        assert_eq!(rt.during(|| ra.set(json!(4))), t.during(|| a.set(4)));
    }
}
