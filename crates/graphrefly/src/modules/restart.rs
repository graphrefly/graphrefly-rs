//! Restart as an owner node with an inner node at a fixed path (R-restart@3), ported
//! from the restart owner of the root reference's `reference/operators/recover.mjs`
//! and the handle of `reference/modules/restart.mjs`.
//!
//! The owner faces downstream for good and forwards the inner's values. The inner, at
//! `<id>/inner`, depends on long-lived nodes, which the owner holds too, ahead of the
//! inner, so an upstream stays active across attempts. The owner's terminals are
//! manual: the inner's COMPLETE starts the next round while rounds are left, its ERROR
//! the next attempt after the retry policy's delay while the round has attempts left,
//! and otherwise the owner ends with that terminal. [`Restartable::restart`] sets the
//! restart state `<id>/restart` to the next request number and starts an attempt that
//! counts toward neither. A new attempt replaces the inner with a new instance of its
//! own definition. A retry's delay runs only on the graph's environment driver
//! (graphrefly-rs:D17 (7)); while it waits, the owner's private state says so, and a
//! restored owner starts that delay again in full.

use std::cell::RefCell;
use std::rc::{Rc, Weak};
use std::sync::Once;
use std::time::Duration;

use serde_json::{json, Value};

use super::{core_named, data_of, ended_of, recipe, terminal_msg};
use crate::async_driver::DriverCancel;
use crate::checkpoint::{
    register_checkpoint_json_encoder, restored_opts, GraphRestoreDescriptor, GraphRestoreError,
    GraphRestoreResult, RestoreDefineCtx, RestoreNodeDefinition, RestoreNodeKind,
};
use crate::ctx::{Ctx, DepTerminal};
use crate::graph::{Graph, GraphNodeOpts};
use crate::lifetime::{cleanup, Setup};
use crate::node::{Core, Node, NodeFn, NodeOpts, Policy, State, StateWrite};
use crate::protocol::Message;

/// The recipe reference of a restart owner (R-restart@3, R-checkpoint@3).
pub const OWNER_REF: &str = "restart.owner";

/// The restart owner's retry policy, the reference's `retryPolicy` config
/// (graphrefly-rs:D17 (11)), apart from [`crate::RetryPolicy`]: after attempt `n` of a
/// round failed, the next waits `min(initial_ms * factor^(n-1), max_ms)` milliseconds,
/// while fewer than `max_attempts` attempts were made (R-restart@3). The default is one
/// attempt and no retry.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RestartRetry {
    /// Every attempt of a round, the first included; at least 1.
    pub max_attempts: u32,
    /// The delay after the first failure, in milliseconds; finite and at least 0.
    pub initial_ms: f64,
    /// The factor each further delay grows by; finite and at least 1.
    pub factor: f64,
    /// The longest delay, in milliseconds; none means no cap.
    pub max_ms: Option<f64>,
}

impl Default for RestartRetry {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            initial_ms: 0.0,
            factor: 1.0,
            max_ms: None,
        }
    }
}

impl RestartRetry {
    /// Why the policy is refused, as the reference's `retryPolicy` refuses it.
    fn invalid(&self) -> Option<&'static str> {
        if self.max_attempts < 1 {
            Some("retryPolicy: maxAttempts must be a positive integer")
        } else if !self.initial_ms.is_finite() || self.initial_ms < 0.0 {
            Some("retryPolicy: initialMs must be a finite number >= 0")
        } else if !self.factor.is_finite() || self.factor < 1.0 {
            Some("retryPolicy: factor must be a finite number >= 1")
        } else if self.max_ms.is_some_and(|m| !m.is_finite() || m < 0.0) {
            Some("retryPolicy: maxMs must be a finite number >= 0")
        } else {
            None
        }
    }

    /// The delay in milliseconds before the next attempt after attempt
    /// `failed_attempt` (1 for the first) failed, or `None` when no attempt is left
    /// (the reference's `retryDelayMs`, R-restart@3).
    #[must_use]
    pub fn delay_ms(&self, failed_attempt: u64) -> Option<f64> {
        if failed_attempt < 1 || failed_attempt >= u64::from(self.max_attempts) {
            return None;
        }
        let exponent = i32::try_from(failed_attempt - 1).unwrap_or(i32::MAX);
        let delay = self.initial_ms * self.factor.powi(exponent);
        let delay = if delay.is_nan() { 0.0 } else { delay };
        Some(self.max_ms.map_or(delay, |max| delay.min(max)))
    }

    /// Whether a retry can wait, so that the graph needs an environment driver
    /// (graphrefly-rs:D17 (7)).
    #[must_use]
    pub fn waits(&self) -> bool {
        self.max_attempts > 1 && self.initial_ms > 0.0 && self.max_ms.is_none_or(|max| max > 0.0)
    }

    /// The policy as a recipe configuration, in the reference's field names.
    fn to_json(self) -> Value {
        // An integral number is written as an integer, as the reference writes it.
        let number = |v: f64| {
            if v.fract() == 0.0 && v.abs() < 9.0e15 {
                #[allow(clippy::cast_possible_truncation)]
                let n = v as i64;
                json!(n)
            } else {
                json!(v)
            }
        };
        let mut out = json!({
            "maxAttempts": self.max_attempts,
            "initialMs": number(self.initial_ms),
            "factor": number(self.factor),
        });
        if let Some(max) = self.max_ms {
            out["maxMs"] = number(max);
        }
        out
    }

    fn from_json(config: &Value) -> Option<Self> {
        let number = |name: &str, default: f64| match config.get(name) {
            None => Some(default),
            Some(v) => v.as_f64(),
        };
        let retry = Self {
            max_attempts: match config.get("maxAttempts") {
                None => 1,
                Some(v) => u32::try_from(v.as_u64()?).ok()?,
            },
            initial_ms: number("initialMs", 0.0)?,
            factor: number("factor", 1.0)?,
            max_ms: match config.get("maxMs") {
                None | Some(Value::Null) => None,
                Some(v) => Some(v.as_f64()?),
            },
        };
        retry.invalid().is_none().then_some(retry)
    }
}

/// The owner's private state (R-restart@3): the round that runs, the failures counted
/// in it, the replaces this lifetime asked for, whether a retry waits for its delay,
/// and the last request served. The timer is the lifetime's one waiting retry: it is
/// cancelled when another attempt is started or scheduled and when the lifetime
/// closes, dropped when it fires, and not saved.
struct OwnerState {
    round: u64,
    failures: u64,
    attempt: u64,
    waiting: bool,
    seen: u64,
    timer: Option<DriverCancel>,
}

impl OwnerState {
    fn fresh() -> Self {
        Self {
            round: 1,
            failures: 0,
            attempt: 0,
            waiting: false,
            seen: 0,
            timer: None,
        }
    }

    fn json(&self) -> Value {
        json!({
            "round": self.round,
            "failures": self.failures,
            "attempt": self.attempt,
            "waiting": self.waiting,
            "seen": self.seen,
        })
    }

    fn from_json(saved: &Value) -> Self {
        let n =
            |name: &str, default: u64| saved.get(name).and_then(Value::as_u64).unwrap_or(default);
        Self {
            round: n("round", 1),
            failures: n("failures", 0),
            attempt: n("attempt", 0),
            waiting: saved
                .get("waiting")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            seen: n("seen", 0),
            timer: None,
        }
    }
}

type Shared = RefCell<OwnerState>;

fn register_encoders() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        register_checkpoint_json_encoder::<Shared>(|st, _path| Ok(st.borrow().json()));
    });
}

/// What the owner's function and setup work over.
struct OwnerConfig {
    deps: Vec<Core>,
    inner: Core,
    rounds: u64,
    retry: RestartRetry,
}

/// No attempt is made once every dependency the owner holds for its inner has ended,
/// or one of them has ended with ERROR, whatever the inner's terminal policies; an
/// inner without dependencies is not stopped so (R-restart@3).
fn no_attempt_on(deps: &[Core]) -> bool {
    let ends: Vec<Option<DepTerminal>> = deps.iter().map(ended_of).collect();
    (!ends.is_empty() && ends.iter().all(Option::is_some))
        || ends
            .iter()
            .any(|e| matches!(e, Some(DepTerminal::Error(_))))
}

/// A new instance of the inner's own current definition (R-restart@3), as a request.
fn renew(inner: &Core) {
    let Some(k) = inner.try_kernel() else {
        return;
    };
    let definition = Node::<()>::from_core(inner.clone()).definition();
    let Some(function) = inner.knode().d.borrow().fn_.clone() else {
        return;
    };
    let key = inner.identity_key();
    k.replace(
        inner.idx,
        definition.deps.iter().map(|d| d.idx).collect(),
        function,
        definition.setup,
        definition.recipe,
        Box::new(move || crate::checkpoint::unregister_backend_state_contributor_key(key)),
    );
}

fn duration_of(ms: f64) -> Duration {
    Duration::try_from_secs_f64(ms / 1000.0).unwrap_or(Duration::MAX)
}

/// Starts attempt `st.attempt` after `delay`: at once without one, else when the
/// driver's timer ends, unless the lifetime has closed or another attempt has started
/// by then. `end` is the terminal the owner ends with when no attempt can be made.
/// The retry that waited for the attempt before it can no longer start, so its timer
/// is cancelled first.
fn schedule(
    ctx: &Ctx,
    st: &Rc<Shared>,
    delay: f64,
    end: Option<DepTerminal>,
    cfg: &Rc<OwnerConfig>,
) {
    let replaced = st.borrow_mut().timer.take();
    if let Some(cancel) = replaced {
        cancel();
    }
    if delay > 0.0 {
        let driver = ctx
            .local_async_driver()
            .expect("restartable: a retry that waits needs the graph's environment driver");
        let attempt = st.borrow().attempt;
        st.borrow_mut().waiting = true;
        let weak: Weak<Shared> = Rc::downgrade(st);
        let signal = ctx.signal();
        let later = ctx.defer();
        let cfg = cfg.clone();
        let cancel = driver.sleep(
            duration_of(delay),
            Box::new(move || {
                let Some(st) = weak.upgrade() else {
                    return;
                };
                if signal.is_aborted() || st.borrow().attempt != attempt {
                    return;
                }
                // This attempt's timer has fired: its handle is held no longer.
                let fired = st.borrow_mut().timer.take();
                drop(fired);
                st.borrow_mut().waiting = false;
                // An upstream may have ended while the retry waited.
                if no_attempt_on(&cfg.deps) {
                    if let Some(end) = &end {
                        later.down(vec![terminal_msg(end)]);
                    }
                    return;
                }
                renew(&cfg.inner);
            }),
        );
        st.borrow_mut().timer = Some(cancel);
    } else {
        st.borrow_mut().waiting = false;
        if no_attempt_on(&cfg.deps) {
            if let Some(end) = &end {
                ctx.down(vec![terminal_msg(end)]);
            }
            return;
        }
        renew(&cfg.inner);
    }
}

/// The owner's private state of this lifetime, made from what a restore brought back
/// or fresh when there is none.
fn owner_state(ctx: &Ctx) -> Rc<Shared> {
    if let Some(st) = ctx.state_get::<Shared>() {
        return st;
    }
    let st = ctx
        .state_get::<Value>()
        .map_or_else(OwnerState::fresh, |saved| OwnerState::from_json(&saved));
    ctx.state_set(RefCell::new(st));
    ctx.state_get::<Shared>()
        .expect("the owner's state was just set in an open lifetime")
}

fn request_of(ctx: &Ctx, cfg: &OwnerConfig) -> u64 {
    ctx.dep(cfg.deps.len() + 1)
        .value::<Value>()
        .and_then(|v| v.as_u64())
        .unwrap_or(0)
}

/// The owner's function and setup (R-restart@3; the reference's `owner`).
fn owner(cfg: Rc<OwnerConfig>) -> (NodeFn, Setup) {
    let run_cfg = cfg.clone();
    let function: NodeFn = Rc::new(move |ctx: &Ctx| {
        let cfg = &run_cfg;
        let n = cfg.deps.len();
        let inner = ctx.dep(n);
        let request = ctx.dep(n + 1);
        let requested = request_of(ctx, cfg);
        let st = owner_state(ctx);
        // An INVALIDATE of the restart state is no request; numbers start again.
        if request.invalidated() {
            st.borrow_mut().seen = 0;
        }
        let end = inner.terminal().cloned();
        let ended = end.is_some() || ended_of(&cfg.inner).is_some();
        if inner.invalidated() || (ended && (0..n).any(|i| ctx.dep(i).invalidated())) {
            ctx.down(vec![Message::Invalidate]);
        }
        for array in inner.raw_waves() {
            if !array.is_empty() {
                ctx.down(data_of(array));
            }
        }
        let restartable = !no_attempt_on(&cfg.deps);
        let mut delay = 0.0;
        let again = {
            let mut s = st.borrow_mut();
            let mut again = restartable && requested != s.seen;
            s.seen = requested;
            if restartable
                && !again
                && matches!(end, Some(DepTerminal::Complete))
                && s.round < cfg.rounds
            {
                s.round += 1;
                s.failures = 0;
                again = true;
            }
            if restartable && !again && matches!(end, Some(DepTerminal::Error(_))) {
                if let Some(wait) = cfg.retry.delay_ms(s.failures + 1) {
                    s.failures += 1;
                    delay = wait;
                    again = true;
                }
            }
            if again {
                s.attempt += 1;
            }
            again
        };
        if !again {
            if let Some(end) = &end {
                ctx.down(vec![terminal_msg(end)]);
            }
            return;
        }
        schedule(ctx, &st, delay, end, cfg);
    });
    let setup = Setup::new(move |ctx: &Ctx| {
        // At each activation a request already in the restart state is old.
        let earlier = match ctx.state_get::<Shared>() {
            Some(st) => OwnerState::from_json(&st.borrow().json()),
            None => ctx
                .state_get::<Value>()
                .map_or_else(OwnerState::fresh, |saved| OwnerState::from_json(&saved)),
        };
        let st = OwnerState {
            seen: request_of(ctx, &cfg),
            ..earlier
        };
        let waiting = st.waiting;
        let failures = st.failures;
        ctx.state_set(RefCell::new(st));
        let st = ctx
            .state_get::<Shared>()
            .expect("the owner's state was just set in an open lifetime");
        // A restored owner whose record says a retry was waiting starts that retry's
        // delay again in full, for the same attempt (R-restart@3).
        if waiting {
            let delay = cfg.retry.delay_ms(failures).unwrap_or(0.0);
            schedule(ctx, &st, delay, ended_of(&cfg.inner), &cfg);
        }
        let owner_core = ctx.node.clone();
        let cfg = cfg.clone();
        cleanup(move |closing| {
            let waiting = closing
                .state_get::<Shared>()
                .and_then(|st| st.borrow_mut().timer.take());
            if let Some(cancel) = waiting {
                cancel();
            }
            // Unless the owner itself has ended, its next activation starts a fresh inner.
            if ended_of(&owner_core).is_none() && ended_of(&cfg.inner).is_some() {
                renew(&cfg.inner);
            }
        })
    });
    (function, setup)
}

/// The owner's policies (R-restart@3): manual COMPLETE, ERROR and INVALIDATE.
fn owner_node_opts(setup: Setup, recipe: Option<Value>) -> NodeOpts {
    NodeOpts {
        complete: Policy::Manual,
        error: Policy::Manual,
        invalidate: Policy::Manual,
        setup: Some(setup),
        recipe,
        ..NodeOpts::default()
    }
}

fn has_driver(g: &Graph) -> bool {
    g.domain().environment().local_async_driver().is_some()
}

/// The options of [`restartable`] (R-restart@3, graphrefly-rs:D17 (1)).
#[derive(Clone)]
pub struct RestartableOpts {
    /// The inner's dependencies: long-lived nodes, which the owner holds too.
    pub deps: Vec<Core>,
    /// The inner's function.
    pub f: NodeFn,
    /// The inner's setup.
    pub setup: Option<Setup>,
    /// A recipe `{ "ref": ..., "config": ... }` that builds the inner, registered in the
    /// restore's registry; with it the inner carries it and the owner carries
    /// `{ ref: "restart.owner", config: { deps, rounds, retry } }`, so a checkpoint can
    /// save both (R-checkpoint@3). Without it both are local-only.
    pub recipe: Option<Value>,
    /// How many times the inner may complete in all; at least 1.
    pub rounds: usize,
    /// Whether and after what delay an inner ERROR is retried, within each round.
    pub retry: RestartRetry,
    /// The owner's id; by default a free `restartable`, `restartable1`, ...
    /// (graphrefly-rs:D17 (2)).
    pub name: Option<String>,
}

impl RestartableOpts {
    /// Options for an inner `f` over `deps`: one round, no retry, no recipe
    /// (R-restart@3).
    pub fn new(deps: Vec<Core>, f: impl Fn(&Ctx) + 'static) -> Self {
        Self {
            deps,
            f: Rc::new(f),
            setup: None,
            recipe: None,
            rounds: 1,
            retry: RestartRetry::default(),
            name: None,
        }
    }
}

/// A restart owner, its inner and its restart state (R-restart@3,
/// graphrefly-rs:D17 (1)).
pub struct Restartable<T> {
    /// The owner: it faces downstream for good and forwards the inner's values.
    pub node: Node<T>,
    /// The inner at `<id>/inner`, replaced at each attempt.
    pub inner: Node<T>,
    /// The restart state `<id>/restart`: the number of the latest request.
    pub restart_state: State<Value>,
}

impl<T> Clone for Restartable<T> {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            inner: self.inner.clone(),
            restart_state: self.restart_state.clone(),
        }
    }
}

impl<T: 'static> Restartable<T> {
    /// Asks for a new attempt (R-restart@3): a set of the restart state with a function,
    /// to the next request number taken from its value. A request made while the owner
    /// is inactive starts no attempt.
    pub fn restart(&self) {
        self.restart_state
            .set(StateWrite::from_fn(|n: Option<&Value>| {
                Some(json!(n.and_then(Value::as_u64).unwrap_or(0) + 1))
            }));
    }
}

/// An owner that faces downstream for good, with `opts.f` as an inner at
/// `<id>/inner` over `opts.deps` that may end and start again (R-restart@3): the
/// inner's COMPLETE starts the next round while rounds are left, its ERROR a retry
/// under `opts.retry`, and otherwise the owner ends with that terminal. Made in order:
/// the restart state, the inner, the owner.
///
/// # Panics
///
/// Panics when `opts.rounds` is 0 ("rounds is a positive integer") or `opts.retry` is
/// invalid, when the retry waits and the graph has no environment driver
/// (graphrefly-rs:D17 (7)); these come before any node is made. Then as
/// [`Graph::node_opts`] does: a graph that requires recipes refuses an inner without
/// one, after the restart state was made.
pub fn restartable<T: 'static>(g: &Graph, opts: RestartableOpts) -> Restartable<T> {
    let f = opts.f;
    let (setup, inner_recipe) = (opts.setup, opts.recipe);
    owned(
        g,
        "restartable",
        opts.name,
        opts.deps,
        opts.rounds,
        opts.retry,
        move |g, inner_id, deps| {
            g.node_opts::<T, _>(
                deps,
                move |ctx: &Ctx| f(ctx),
                GraphNodeOpts::named(inner_id).with_node(NodeOpts {
                    setup,
                    recipe: inner_recipe,
                    ..NodeOpts::default()
                }),
            )
        },
    )
}

/// A restart owner named `name` (by default a free `factory`, `factory1`, ...) over
/// `deps`, whose inner `make_inner(g, "<id>/inner", deps)` builds (R-restart@3): the
/// restart state, the inner and the owner, in that order. The owner carries
/// `restart.owner` when the inner carries a recipe. [`restartable`] and the recover
/// operators retry and repeat (O-retry@1, O-repeat@1) are built on it.
///
/// # Panics
///
/// As [`restartable`] does, its messages naming `factory`.
pub(crate) fn owned<T: 'static>(
    g: &Graph,
    factory: &str,
    name: Option<String>,
    deps: Vec<Core>,
    rounds: usize,
    retry: RestartRetry,
    make_inner: impl FnOnce(&Graph, String, Vec<Core>) -> Node<T>,
) -> Restartable<T> {
    // Refused before a default name is taken, as the reference refuses before naming.
    let label = name.as_deref().unwrap_or(factory);
    assert!(
        rounds >= 1,
        "{factory} {label}: rounds is a positive integer"
    );
    if let Some(reason) = retry.invalid() {
        panic!("{factory} {label}: {reason}");
    }
    assert!(
        !retry.waits() || has_driver(g),
        "{factory} {label}: a retry that waits needs the graph's environment driver"
    );
    let id = name.unwrap_or_else(|| g.module_name(factory));
    register_encoders();
    let restart_state = g.state_empty_opts::<Value>(GraphNodeOpts::named(format!("{id}/restart")));
    let inner = make_inner(g, format!("{id}/inner"), deps.clone());
    let rounds = rounds as u64;
    let owner_recipe = inner.erased().recipe().map(|_| {
        let ids: Vec<String> = deps.iter().map(Core::graph_id).collect();
        recipe(
            OWNER_REF,
            json!({ "deps": ids, "rounds": rounds, "retry": retry.to_json() }),
        )
    });
    let (function, setup) = owner(Rc::new(OwnerConfig {
        deps: deps.clone(),
        inner: inner.erased(),
        rounds,
        retry,
    }));
    let mut owner_deps = deps;
    owner_deps.extend([inner.erased(), restart_state.erased()]);
    let node = g.node_opts::<T, _>(
        owner_deps,
        move |ctx: &Ctx| function(ctx),
        GraphNodeOpts::named(id).with_node(owner_node_opts(setup, owner_recipe)),
    );
    Restartable {
        node,
        inner,
        restart_state,
    }
}

/// The handle of the restart owner `name`, after a restore (graphrefly-rs:D17 (1)):
/// its inner is `<name>/inner` and its restart state `<name>/restart`, whose request
/// numbers go on from its value (R-restart@3).
///
/// # Panics
///
/// Panics when `g` lacks one of the three nodes.
pub fn restartable_of<T: 'static>(g: &Graph, name: &str) -> Restartable<T> {
    let restart_id = format!("{name}/restart");
    Restartable {
        node: Node::from_core(core_named(g, name, "restartable_of")),
        inner: Node::from_core(core_named(g, &format!("{name}/inner"), "restartable_of")),
        restart_state: g
            .find(&restart_id)
            .and_then(|found| found.as_state::<Value>())
            .unwrap_or_else(|| panic!("restartable_of: {restart_id} is not a state")),
    }
}

/// Restores a restart owner (`restart.owner`, R-restart@3, R-checkpoint@3): its config
/// gives the inner's dependencies, the rounds and the retry policy; the inner and the
/// restart state are its next declared dependencies, already built in the restored
/// graph. A retry that waits needs the restored graph's environment driver.
pub struct OwnerRestoreDescriptor;

impl GraphRestoreDescriptor for OwnerRestoreDescriptor {
    fn ref_(&self) -> &str {
        OWNER_REF
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let refuse =
            |reason: &str| GraphRestoreError::new(format!("not restorable: {}: {reason}", ctx.id));
        let config = ctx
            .config
            .ok_or_else(|| refuse("its recipe has no config"))?;
        let dep_ids: Vec<&str> = config
            .get("deps")
            .and_then(Value::as_array)
            .and_then(|deps| deps.iter().map(Value::as_str).collect())
            .ok_or_else(|| refuse("its recipe has no deps"))?;
        let rounds = config
            .get("rounds")
            .and_then(Value::as_u64)
            .filter(|r| *r >= 1)
            .ok_or_else(|| refuse("its recipe has no positive rounds"))?;
        let retry = config
            .get("retry")
            .map_or(Some(RestartRetry::default()), RestartRetry::from_json)
            .ok_or_else(|| refuse("its recipe's retry policy is refused"))?;
        let n = dep_ids.len();
        // Then its inner and its restart state, as building it gives them (R-checkpoint@4):
        // the inner a computed node, which each restart replaces, and the restart state a
        // plain state (R-restart@3); a restore builds both first.
        let (inner_id, restart_id) = (format!("{}/inner", ctx.id), format!("{}/restart", ctx.id));
        let is_state = |id: &str| ctx.graph.find(id).is_some_and(|n| n.core().is_state());
        if ctx.deps.len() != n + 2
            || ctx.deps[..n].iter().zip(&dep_ids).any(|(a, b)| a != b)
            || ctx.deps[n] != inner_id
            || ctx.deps[n + 1] != restart_id
            || is_state(&inner_id)
            || !is_state(&restart_id)
        {
            return Err(crate::checkpoint::unbuilt_dependencies(ctx.id));
        }
        let core = |id: &str| {
            ctx.graph
                .find(id)
                .map(|found| found.core())
                .ok_or_else(|| refuse(&format!("missing dep '{id}'")))
        };
        let deps = dep_ids
            .iter()
            .map(|id| core(id))
            .collect::<GraphRestoreResult<Vec<_>>>()?;
        let inner = core(&ctx.deps[n])?;
        if retry.waits() && !has_driver(ctx.graph) {
            return Err(refuse(
                "a retry that waits needs the graph's environment driver",
            ));
        }
        register_encoders();
        let (function, setup) = owner(Rc::new(OwnerConfig {
            deps,
            inner,
            rounds,
            retry,
        }));
        let mut opts = restored_opts(ctx.checkpoint)?;
        opts.node.setup = Some(setup);
        Ok(RestoreNodeDefinition {
            factory: "restartable".to_owned(),
            kind: RestoreNodeKind::NodeJson(function),
            opts,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use super::*;
    use crate::async_driver::LocalAsyncDriver;
    use crate::checkpoint::{
        restore_graph, GraphCheckpoint, GraphRestoreEntry, GraphRestoreRegistry,
        RestoreGraphOptions, StateRestoreDescriptor,
    };
    use crate::environment::EnvironmentDrivers;
    use crate::graph::{graph, graph_opts, GraphOptions};
    use crate::modules::test_support::Trace;
    use crate::protocol::AnyValue;

    fn ok() -> Result<(), ()> {
        Ok(())
    }

    // ---- a manual clock ----------------------------------------------------------

    type Timer = (u64, u64, Box<dyn FnOnce()>);

    #[derive(Default)]
    struct ClockInner {
        now: Cell<u64>,
        next: Cell<u64>,
        timers: RefCell<Vec<Timer>>,
        /// Each cancel handle given out holds one more reference to this.
        handles: Rc<()>,
    }

    #[derive(Clone, Default)]
    struct Clock(Rc<ClockInner>);

    impl Clock {
        fn advance(&self, ms: u64) {
            let target = self.0.now.get() + ms;
            loop {
                let due = {
                    let timers = self.0.timers.borrow();
                    timers
                        .iter()
                        .filter(|t| t.1 <= target)
                        .min_by_key(|t| (t.1, t.0))
                        .map(|t| t.0)
                };
                let Some(id) = due else { break };
                let timer = {
                    let mut timers = self.0.timers.borrow_mut();
                    let at = timers.iter().position(|t| t.0 == id).unwrap();
                    timers.remove(at)
                };
                self.0.now.set(timer.1);
                (timer.2)();
            }
            self.0.now.set(target);
        }

        fn running(&self) -> usize {
            self.0.timers.borrow().len()
        }

        /// The cancel handles given out and not yet called or dropped.
        fn held(&self) -> usize {
            Rc::strong_count(&self.0.handles) - 1
        }
    }

    impl LocalAsyncDriver for Clock {
        fn sleep(&self, duration: Duration, callback: Box<dyn FnOnce()>) -> DriverCancel {
            let id = self.0.next.get();
            self.0.next.set(id + 1);
            let due = self.0.now.get() + u64::try_from(duration.as_millis()).unwrap();
            self.0.timers.borrow_mut().push((id, due, callback));
            let weak = Rc::downgrade(&self.0);
            let handle = self.0.handles.clone();
            Box::new(move || {
                let _handle = handle;
                if let Some(inner) = weak.upgrade() {
                    inner.timers.borrow_mut().retain(|t| t.0 != id);
                }
            })
        }

        fn interval(&self, _period: Duration, _callback: Rc<dyn Fn()>) -> DriverCancel {
            unimplemented!("the test clock has no intervals")
        }

        fn spawn_local(
            &self,
            _fut: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'static>>,
        ) -> DriverCancel {
            unimplemented!("the test clock runs no jobs")
        }
    }

    fn clocked() -> (Graph, Clock) {
        let clock = Clock::default();
        let g = graph_opts(GraphOptions {
            environment: EnvironmentDrivers::new().with_local_async(Rc::new(clock.clone())),
            ..GraphOptions::default()
        });
        (g, clock)
    }

    // ---- helpers -------------------------------------------------------------------

    /// An inner that plays `items` one later wave at a time after it starts, then
    /// completes; a fresh instance plays them again.
    fn play(items: Vec<i32>) -> impl Fn(&Ctx) + 'static {
        move |ctx: &Ctx| {
            if ctx.state_get::<bool>().is_some() {
                return;
            }
            ctx.state_set(true);
            let later = ctx.defer();
            for v in &items {
                later.down(vec![Message::Data(Rc::new(*v) as AnyValue)]);
            }
            later.down(vec![Message::Complete]);
        }
    }

    fn ended<T: 'static>(node: &Node<T>) -> Option<DepTerminal> {
        ended_of(&node.erased())
    }

    fn error(e: &str) -> Option<DepTerminal> {
        Some(DepTerminal::Error(e.into()))
    }

    fn named(mut opts: RestartableOpts) -> RestartableOpts {
        opts.name = Some("r".into());
        opts
    }

    fn retry(max_attempts: u32, initial_ms: f64) -> RestartRetry {
        RestartRetry {
            max_attempts,
            initial_ms,
            ..RestartRetry::default()
        }
    }

    /// The owner's private state as JSON.
    fn facts<T: 'static>(node: &Node<T>) -> Value {
        let state = node.erased().checkpoint_runtime().private_state.unwrap();
        if let Some(st) = state.downcast_ref::<Shared>() {
            return st.borrow().json();
        }
        state.downcast_ref::<Value>().unwrap().clone()
    }

    /// The inner that forwards its source's values and fails on "bad".
    fn fwd(ctx: &Ctx) {
        for v in ctx.dep(0).values::<Value>() {
            if *v == "bad" {
                ctx.down(vec![Message::error("bad")]);
            } else {
                ctx.down(vec![Message::Data(v as AnyValue)]);
            }
        }
    }

    struct FwdDescriptor;

    impl GraphRestoreDescriptor for FwdDescriptor {
        fn ref_(&self) -> &str {
            "fwd"
        }

        fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
            Ok(RestoreNodeDefinition {
                factory: "fwd".to_owned(),
                kind: RestoreNodeKind::NodeJson(Rc::new(fwd)),
                opts: restored_opts(ctx.checkpoint)?,
            })
        }
    }

    fn registry() -> GraphRestoreRegistry {
        GraphRestoreRegistry::new([
            GraphRestoreEntry::descriptor(StateRestoreDescriptor),
            GraphRestoreEntry::descriptor(OwnerRestoreDescriptor),
            GraphRestoreEntry::descriptor(FwdDescriptor),
        ])
    }

    fn restore_with(cp: GraphCheckpoint, clock: &Clock) -> Graph {
        let mut options = RestoreGraphOptions::new(registry());
        options.graph.environment =
            EnvironmentDrivers::new().with_local_async(Rc::new(clock.clone()));
        restore_graph(cp, options).unwrap()
    }

    fn fwd_owner(g: &Graph, a: &State<Value>, policy: RestartRetry) -> Restartable<Value> {
        let mut opts = named(RestartableOpts::new(vec![a.erased()], fwd));
        opts.recipe = Some(json!({ "ref": "fwd" }));
        opts.retry = policy;
        restartable(g, opts)
    }

    fn state(g: &Graph, id: &str, v: Value) -> State<Value> {
        g.state_opts(v, GraphNodeOpts::named(id))
    }

    fn found_state(g: &Graph, id: &str) -> State<Value> {
        g.find(id).unwrap().as_state::<Value>().unwrap()
    }

    // ---- restart.test.mjs ----------------------------------------------------------

    #[test]
    fn rounds_play_a_fresh_inner_rounds_times_then_complete_once() {
        let g = graph();
        let mut opts = named(RestartableOpts::new(vec![], play(vec![1, 2])));
        opts.rounds = 3;
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        assert_eq!(t.data("s"), ["1", "2", "1", "2", "1", "2"]);
        let completes = t.all().iter().filter(|l| l.contains("COMPLETE")).count();
        assert_eq!(completes, 1);
        assert_eq!(ended(&r.node), Some(DepTerminal::Complete));
    }

    #[test]
    fn one_round_plays_the_inner_exactly_once() {
        let g = graph();
        let r = restartable::<i32>(&g, named(RestartableOpts::new(vec![], play(vec![7]))));
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        assert_eq!(t.data("s"), ["7"]);
        assert_eq!(ended(&r.node), Some(DepTerminal::Complete));
    }

    #[test]
    fn an_inner_error_with_no_retries_left_ends_the_owner_and_a_panicking_inner_is_one() {
        let g = graph();
        let a = g.state(1i32);
        let r = restartable::<i32>(
            &g,
            named(RestartableOpts::new(vec![a.erased()], |_| {
                panic!("inner boom")
            })),
        );
        let _s = r.node.subscribe(|_| {});
        assert_eq!(ended(&r.node), error("inner boom"));
    }

    #[test]
    fn retry_an_error_is_retried_under_the_policy_until_no_attempt_is_left() {
        for (max_attempts, expected_end, expected_values) in [
            (3, Some(DepTerminal::Complete), vec!["\"ok\""]),
            (2, error("fail 2"), vec![]),
        ] {
            let (g, clock) = clocked();
            let attempt = Rc::new(Cell::new(0));
            let f = {
                let attempt = attempt.clone();
                move |ctx: &Ctx| {
                    if ctx.state_get::<bool>().is_some() {
                        return;
                    }
                    attempt.set(attempt.get() + 1);
                    if attempt.get() <= 2 {
                        panic!("fail {}", attempt.get());
                    }
                    ctx.state_set(true);
                    let later = ctx.defer();
                    later.down(vec![Message::Data(Rc::new("ok".to_owned()) as AnyValue)]);
                    later.down(vec![Message::Complete]);
                }
            };
            let mut opts = named(RestartableOpts::new(vec![], f));
            opts.retry = retry(max_attempts, 2.0);
            let r = restartable::<String>(&g, opts);
            let t = Trace::new();
            let _s = t.sub("s", "r", &r.node);
            clock.advance(100);
            assert_eq!(ended(&r.node), expected_end, "max_attempts {max_attempts}");
            assert_eq!(t.data("s"), expected_values);
            assert_eq!(attempt.get(), max_attempts.min(3));
        }
    }

    #[test]
    fn each_round_gets_the_policys_attempts_again() {
        let g = graph();
        let attempt = Rc::new(Cell::new(0));
        let f = {
            let attempt = attempt.clone();
            move |ctx: &Ctx| {
                if ctx.state_get::<bool>().is_some() {
                    return;
                }
                attempt.set(attempt.get() + 1);
                if attempt.get() % 2 == 1 {
                    panic!("once");
                }
                play(vec![attempt.get()])(ctx);
            }
        };
        let mut opts = named(RestartableOpts::new(vec![], f));
        opts.rounds = 2;
        opts.retry = retry(2, 0.0);
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        assert_eq!(ended(&r.node), Some(DepTerminal::Complete));
        assert_eq!(t.data("s"), ["2", "4"]);
    }

    #[test]
    fn observation_goes_on_across_attempts() {
        let g = graph();
        let mut opts = named(RestartableOpts::new(vec![], play(vec![1])));
        opts.rounds = 2;
        let r = restartable::<i32>(&g, opts);
        let before = g.describe();
        let t = Trace::new();
        // Both subscriptions are requests: in one batch they run in order after it, so
        // the inner's sink is there before the inner plays (the reference's microtask).
        let mut subs = Vec::new();
        g.batch(|| {
            subs.push(t.sub("s", "r", &r.node));
            subs.push(t.sub("o", "r/inner", &r.inner));
            ok()
        })
        .unwrap();
        assert_eq!(g.describe(), before);
        let inner: Vec<String> = t
            .all()
            .into_iter()
            .filter(|l| l.starts_with("o <-"))
            .collect();
        assert_eq!(
            inner,
            [
                "o <- r/inner: [START]",
                "o <- r/inner: [PENDING, DATA(1)]",
                "o <- r/inner: [PENDING, COMPLETE]",
                "o <- r/inner: [START]",
                "o <- r/inner: [PENDING, DATA(1)]",
                "o <- r/inner: [PENDING, COMPLETE]",
            ]
        );
    }

    #[test]
    fn an_outside_restart_restarts_a_live_inner_keeps_a_shared_upstream_and_drops_late_output() {
        let g = graph();
        let a = g.state(1i32);
        let log = Rc::new(RefCell::new(Vec::<&str>::new()));
        let up = {
            let log = log.clone();
            g.node_opts::<i32, _>(
                vec![a.erased()],
                |ctx| {
                    if let Some(v) = ctx.dep(0).value::<i32>() {
                        ctx.down(vec![Message::Data(v as AnyValue)]);
                    }
                },
                GraphNodeOpts::named("up").with_node(NodeOpts::default().with_setup(move |_| {
                    let log = log.clone();
                    cleanup(move |_| log.borrow_mut().push("up closed"))
                })),
            )
        };
        let lates = Rc::new(RefCell::new(Vec::<crate::ctx::DeferredCtx>::new()));
        let f = {
            let lates = lates.clone();
            move |ctx: &Ctx| {
                if ctx.state_get::<bool>().is_none() {
                    ctx.state_set(true);
                    lates.borrow_mut().push(ctx.defer());
                }
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![Message::Data(Rc::new(*v * 10) as AnyValue)]);
                }
            }
        };
        let r = restartable::<i32>(&g, named(RestartableOpts::new(vec![up.erased()], f)));
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        a.set(2);
        r.restart();
        assert!(
            lates.borrow()[0].signal().is_aborted(),
            "the inner restarted"
        );
        assert!(log.borrow().is_empty(), "up was never released");
        lates.borrow()[0].down(vec![Message::Data(Rc::new(-1) as AnyValue)]);
        a.set(3);
        assert_eq!(t.data("s"), ["10", "20", "20", "30"]);
        assert_eq!(ended(&r.node), None);
    }

    #[test]
    fn a_delayed_retry_is_dropped_once_the_owners_lifetime_has_closed() {
        let (g, clock) = clocked();
        let attempts = Rc::new(Cell::new(0));
        let f = {
            let attempts = attempts.clone();
            move |_: &Ctx| {
                attempts.set(attempts.get() + 1);
                panic!("boom");
            }
        };
        let mut opts = named(RestartableOpts::new(vec![], f));
        opts.retry = retry(2, 60.0);
        let r = restartable::<i32>(&g, opts);
        let s = r.node.subscribe(|_| {});
        clock.advance(30);
        s();
        let _s = r.node.subscribe(|_| {});
        clock.advance(45);
        assert_eq!(attempts.get(), 2, "the closed lifetime's retry has not run");
        clock.advance(100);
        assert_eq!(attempts.get(), 3);
        assert_eq!(ended(&r.node), error("boom"));
    }

    #[test]
    fn no_restart_once_an_upstream_of_the_inner_has_ended() {
        let g = graph();
        let a = g.state(1i32);
        let f = |ctx: &Ctx| {
            if ctx.dep(0).raw_waves().iter().any(|w| !w.is_empty()) {
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![Message::Data(v as AnyValue)]);
                }
            }
        };
        let mut opts = named(RestartableOpts::new(vec![a.erased()], f));
        opts.rounds = 5;
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        a.complete();
        assert_eq!(ended(&r.node), Some(DepTerminal::Complete));
        assert_eq!(t.data("s"), ["1"]);
    }

    fn counting(starts: &Rc<Cell<i32>>) -> impl Fn(&Ctx) + 'static {
        let starts = starts.clone();
        move |ctx: &Ctx| {
            if ctx.state_get::<bool>().is_none() {
                ctx.state_set(true);
                starts.set(starts.get() + 1);
            }
            ctx.down(vec![Message::Data(Rc::new(starts.get()) as AnyValue)]);
        }
    }

    #[test]
    fn a_request_is_served_once() {
        let g = graph();
        let starts = Rc::new(Cell::new(0));
        let r = restartable::<i32>(&g, named(RestartableOpts::new(vec![], counting(&starts))));
        let s = r.node.subscribe(|_| {});
        r.restart();
        assert_eq!(starts.get(), 2);
        s();
        let s = r.node.subscribe(|_| {});
        assert_eq!(starts.get(), 3, "one fresh inner for the new activation");
        s();
        r.restart();
        let _s = r.node.subscribe(|_| {});
        assert_eq!(starts.get(), 4);
        r.restart();
        assert_eq!(starts.get(), 5);
    }

    #[test]
    fn a_pending_retry_is_dropped_once_another_attempt_has_started() {
        let (g, clock) = clocked();
        let attempts = Rc::new(Cell::new(0));
        let f = {
            let attempts = attempts.clone();
            move |ctx: &Ctx| {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    panic!("boom");
                }
                ctx.down(vec![Message::Data(Rc::new(attempts.get()) as AnyValue)]);
            }
        };
        let mut opts = named(RestartableOpts::new(vec![], f));
        opts.retry = retry(3, 20.0);
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        r.restart();
        assert_eq!(attempts.get(), 2);
        clock.advance(50);
        assert_eq!(
            attempts.get(),
            2,
            "the retry of attempt 1 did not replace attempt 2"
        );
        assert_eq!(t.data("s"), ["2"]);
    }

    #[test]
    fn a_replaced_retry_is_cancelled_so_one_timer_waits_whatever_the_requests() {
        let (g, clock) = clocked();
        let attempts = Rc::new(Cell::new(0));
        let f = {
            let attempts = attempts.clone();
            move |_: &Ctx| {
                attempts.set(attempts.get() + 1);
                panic!("boom");
            }
        };
        let mut opts = named(RestartableOpts::new(vec![], f));
        opts.retry = retry(1_000, 20.0);
        let r = restartable::<i32>(&g, opts);
        let _s = r.node.subscribe(|_| {});
        assert_eq!((attempts.get(), clock.running()), (1, 1));
        for request in 1..=14 {
            r.restart();
            assert_eq!(
                (attempts.get(), clock.running(), clock.held()),
                (1 + request, 1, 1),
                "after request {request}"
            );
        }
        clock.advance(20);
        assert_eq!(attempts.get(), 16, "exactly one attempt started");
        assert_eq!((clock.running(), clock.held()), (1, 1));
        assert_eq!(ended(&r.node), None);
    }

    #[test]
    fn a_retry_that_has_fired_leaves_no_handle_behind() {
        let (g, clock) = clocked();
        let attempts = Rc::new(Cell::new(0));
        let f = {
            let attempts = attempts.clone();
            move |ctx: &Ctx| {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    panic!("boom");
                }
                ctx.down(vec![Message::Data(Rc::new(attempts.get()) as AnyValue)]);
            }
        };
        let mut opts = named(RestartableOpts::new(vec![], f));
        opts.retry = retry(3, 20.0);
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        assert_eq!((clock.running(), clock.held()), (1, 1));
        clock.advance(20);
        assert_eq!(t.data("s"), ["2"]);
        assert_eq!((clock.running(), clock.held()), (0, 0));
    }

    #[test]
    fn no_restart_over_an_upstream_that_ended_while_a_retry_waits() {
        let (g, clock) = clocked();
        let a = g.state(1i32);
        let attempts = Rc::new(Cell::new(0));
        let f = {
            let attempts = attempts.clone();
            move |ctx: &Ctx| {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    panic!("boom");
                }
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![Message::Data(v as AnyValue)]);
                }
            }
        };
        let mut opts = named(RestartableOpts::new(vec![a.erased()], f));
        opts.retry = retry(3, 20.0);
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        a.complete();
        clock.advance(20);
        assert_eq!(attempts.get(), 1);
        assert_eq!(ended(&r.node), error("boom"));
        assert!(t.data("s").is_empty());
    }

    #[test]
    fn one_ended_dependency_among_open_ones_does_not_stop_a_retry_an_error_does() {
        let g = graph();
        let cfg = g.state(1i32);
        let clock_state = g.state(0i32);
        cfg.complete();
        let attempts = Rc::new(Cell::new(0));
        let f = {
            let attempts = attempts.clone();
            move |ctx: &Ctx| {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    panic!("boom");
                }
                ctx.down(vec![Message::Data(Rc::new(attempts.get()) as AnyValue)]);
            }
        };
        let mut opts = named(RestartableOpts::new(
            vec![cfg.erased(), clock_state.erased()],
            f,
        ));
        opts.retry = retry(3, 0.0);
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        assert_eq!(attempts.get(), 2);
        assert_eq!((ended(&r.node), t.data("s")), (None, vec!["2".to_owned()]));

        let h = graph();
        let a = h.state(1i32);
        let b = h.state(2i32);
        b.error("down");
        let n = Rc::new(Cell::new(0));
        let f = {
            let n = n.clone();
            move |_: &Ctx| {
                n.set(n.get() + 1);
                panic!("boom");
            }
        };
        let mut opts = named(RestartableOpts::new(vec![a.erased(), b.erased()], f));
        opts.retry = retry(3, 0.0);
        let r = restartable::<i32>(&h, opts);
        let t = Trace::new();
        let _o = t.sub("o", "r/inner", &r.inner);
        let _s = t.sub("s", "r", &r.node);
        assert_eq!(n.get(), 0);
        let starts = t
            .all()
            .iter()
            .filter(|l| l.starts_with("o <-") && l.contains("START"))
            .count();
        assert_eq!(starts, 1, "the inner is never replaced");
        assert_eq!(ended(&r.node), error("down"));
    }

    #[test]
    fn the_request_number_lives_in_the_restart_state() {
        let g = graph();
        let a = g.state(1i32);
        let starts = Rc::new(Cell::new(0));
        let r = restartable::<i32>(
            &g,
            named(RestartableOpts::new(vec![a.erased()], counting(&starts))),
        );
        r.restart_state.set(json!(1));
        let _s = r.node.subscribe(|_| {});
        assert_eq!(starts.get(), 1);
        r.restart();
        assert_eq!(starts.get(), 2);
        assert_eq!(r.restart_state.cache(), Some(json!(2)));
    }

    // C5a.
    #[test]
    fn upstream_stays_active_across_attempts() {
        let g = graph();
        let a = g.state(1i32);
        let log = Rc::new(RefCell::new(Vec::<&str>::new()));
        let up = {
            let log = log.clone();
            g.node_opts::<i32, _>(
                vec![a.erased()],
                |ctx| {
                    if let Some(v) = ctx.dep(0).value::<i32>() {
                        ctx.down(vec![Message::Data(v as AnyValue)]);
                    }
                },
                GraphNodeOpts::named("U").with_node(NodeOpts::default().with_setup(move |_| {
                    log.borrow_mut().push("open");
                    let log = log.clone();
                    cleanup(move |_| log.borrow_mut().push("close"))
                })),
            )
        };
        let f = |ctx: &Ctx| {
            if !ctx.dep(0).raw_waves().is_empty() {
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![Message::Data(v as AnyValue), Message::Complete]);
                }
            }
        };
        let mut opts = named(RestartableOpts::new(vec![up.erased()], f));
        opts.rounds = 3;
        let r = restartable::<i32>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r.node);
        assert_eq!(t.data("s"), ["1", "1", "1"]);
        assert_eq!(ended(&r.node), Some(DepTerminal::Complete));
        assert_eq!(*log.borrow(), ["open", "close"]);
    }

    #[test]
    fn a_fresh_inner_is_the_inners_own_definition_and_its_setup_runs_again() {
        let g = graph();
        let a = g.state(1i32);
        let r = restartable::<i32>(
            &g,
            named(RestartableOpts::new(vec![a.erased()], |ctx: &Ctx| {
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![Message::Data(v as AnyValue)]);
                }
            })),
        );
        let setups = Rc::new(Cell::new(0));
        let definition = r.inner.definition();
        let function = definition.function.unwrap();
        let counter = setups.clone();
        r.inner.replace(
            vec![a.erased()],
            move |ctx: &Ctx| function(ctx),
            crate::node::ReplaceOpts {
                setup: Some(Setup::new(move |_| {
                    counter.set(counter.get() + 1);
                    None
                })),
                recipe: None,
            },
        );
        let _s = r.node.subscribe(|_| {});
        r.restart();
        assert_eq!(setups.get(), 2);
    }

    #[test]
    fn a_failure_in_the_wave_that_ends_every_upstream_is_not_retried_and_arms_no_timer() {
        let (g, clock) = clocked();
        let a = state(&g, "a", json!(1));
        let r = fwd_owner(&g, &a, retry(3, 1_000.0));
        let _s = r.node.subscribe(|_| {});
        g.batch(|| {
            a.set(json!("bad"));
            a.complete();
            ok()
        })
        .unwrap();
        assert_eq!((ended(&r.node), clock.running()), (error("bad"), 0));
    }

    #[test]
    fn a_new_attempt_keeps_the_inners_own_dependencies() {
        let g = graph();
        let a = state(&g, "a", json!(1));
        let b = state(&g, "b", json!(100));
        let mut opts = named(RestartableOpts::new(vec![a.erased()], fwd));
        opts.rounds = 3;
        let r = restartable::<Value>(&g, opts);
        let _k = r.node.subscribe(|_| {});
        r.restart();
        let ids = |deps: Vec<Core>| deps.iter().map(Core::graph_id).collect::<Vec<_>>();
        assert_eq!(ids(r.inner.definition().deps), ["a"]);
        assert_eq!(ids(r.node.definition().deps), ["a", "r/inner", "r/restart"]);
        assert!(!b.status().lifecycle.eq(&crate::node::Lifecycle::Active));
    }

    // graphrefly:D830 (3).
    #[test]
    fn an_invalidate_of_the_restart_state_is_no_request_and_retracts_nothing() {
        let g = graph();
        let starts = Rc::new(Cell::new(0));
        let r = restartable::<i32>(&g, named(RestartableOpts::new(vec![], counting(&starts))));
        let t = Trace::new();
        let s = t.sub("s", "r", &r.node);
        r.restart();
        assert_eq!(starts.get(), 2);
        let out = t.during(|| r.restart_state.invalidate());
        assert_eq!(starts.get(), 2, "no attempt");
        assert_eq!(out, ["s <- r: [PENDING, RESOLVED]"]);
        assert_eq!(r.node.cache(), Some(2));
        r.restart();
        assert_eq!(starts.get(), 3);
        r.restart();
        assert_eq!(starts.get(), 4);
        s();
        r.restart_state.invalidate();
        let _s = r.node.subscribe(|_| {});
        assert_eq!(starts.get(), 5);
        r.restart();
        assert_eq!(starts.get(), 6);
    }

    // graphrefly:D830 (2).
    #[test]
    fn an_upstream_error_while_a_retry_waits_ends_the_owner_with_the_inners_error_after_the_delay()
    {
        let (g, clock) = clocked();
        let a = g.state(1i32);
        let attempts = Rc::new(Cell::new(0));
        let f = {
            let attempts = attempts.clone();
            move |ctx: &Ctx| {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    panic!("boom");
                }
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![Message::Data(v as AnyValue)]);
                }
            }
        };
        let mut opts = named(RestartableOpts::new(vec![a.erased()], f));
        opts.retry = retry(3, 20.0);
        let r = restartable::<i32>(&g, opts);
        let _s = r.node.subscribe(|_| {});
        a.error("upstream");
        assert_eq!(
            ended(&r.node),
            None,
            "not in the wave of the upstream's ERROR"
        );
        clock.advance(20);
        assert_eq!(attempts.get(), 1);
        assert_eq!(ended(&r.node), error("boom"));
    }

    #[test]
    fn an_invalidate_of_the_restart_state_and_then_a_request_in_one_wave_is_served() {
        for served in [1, 2] {
            let g = graph();
            let starts = Rc::new(Cell::new(0));
            let r = restartable::<i32>(&g, named(RestartableOpts::new(vec![], counting(&starts))));
            let _s = r.node.subscribe(|_| {});
            for _ in 0..served {
                r.restart();
            }
            assert_eq!(starts.get(), served + 1);
            g.batch(|| {
                r.restart_state.invalidate();
                r.restart();
                ok()
            })
            .unwrap();
            assert_eq!(starts.get(), served + 2);
            r.restart();
            assert_eq!(starts.get(), served + 3);
        }
    }

    // ---- recover.test.mjs ------------------------------------------------------------

    #[test]
    fn the_owner_carries_its_recipe_and_the_inner_its_own() {
        let g = graph();
        let s = state(&g, "s", json!(1));
        let mut opts = RestartableOpts::new(vec![s.erased()], fwd);
        opts.name = Some("p".into());
        opts.recipe = Some(json!({ "ref": "fwd" }));
        opts.rounds = 2;
        let p = restartable::<Value>(&g, opts);
        assert_eq!(
            p.node.definition().recipe,
            Some(json!({ "ref": "restart.owner", "config": {
                "deps": ["s"], "rounds": 2,
                "retry": { "maxAttempts": 1, "initialMs": 0, "factor": 1 } } }))
        );
        assert_eq!(p.inner.definition().recipe, Some(json!({ "ref": "fwd" })));
        let refused = catch_unwind(AssertUnwindSafe(|| {
            let g = graph();
            let s = state(&g, "s", json!(1));
            let r = restartable::<Value>(&g, named(RestartableOpts::new(vec![s.erased()], fwd)));
            assert_eq!(r.node.definition().recipe, None);
            let _k = r.node.subscribe(|_| {});
            g.checkpoint().map(|_| ())
        }));
        assert!(refused
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("not restorable"));
    }

    #[test]
    fn rounds_and_a_policy_that_are_refused_leave_no_node_behind() {
        let refuses = |opts: RestartableOpts, message: &str| {
            let g = graph();
            let s = state(&g, "s", json!(1));
            let mut opts = opts;
            opts.deps = vec![s.erased()];
            let refused = catch_unwind(AssertUnwindSafe(|| restartable::<Value>(&g, opts)));
            let text = refused
                .err()
                .and_then(|p| p.downcast::<String>().ok())
                .unwrap();
            assert!(text.contains(message), "{text}");
            let ids: Vec<String> = g.describe().into_iter().map(|n| n.id).collect();
            assert_eq!(ids, ["s"]);
        };
        let mut zero = named(RestartableOpts::new(vec![], fwd));
        zero.rounds = 0;
        refuses(zero, "rounds is a positive integer");
        for policy in [
            RestartRetry {
                max_attempts: 0,
                ..RestartRetry::default()
            },
            RestartRetry {
                initial_ms: -1.0,
                ..RestartRetry::default()
            },
            RestartRetry {
                initial_ms: f64::INFINITY,
                ..RestartRetry::default()
            },
            RestartRetry {
                factor: 0.5,
                ..RestartRetry::default()
            },
            RestartRetry {
                factor: f64::NAN,
                ..RestartRetry::default()
            },
            RestartRetry {
                max_ms: Some(-1.0),
                ..RestartRetry::default()
            },
        ] {
            let mut opts = named(RestartableOpts::new(vec![], fwd));
            opts.retry = policy;
            refuses(opts, "retryPolicy: ");
        }
        // graphrefly-rs:D17 (7): a retry that waits needs the graph's driver.
        let mut waits = named(RestartableOpts::new(vec![], fwd));
        waits.retry = retry(2, 10.0);
        refuses(waits, "needs the graph's environment driver");
    }

    #[test]
    fn the_retry_delays_are_the_references() {
        let p = |max_attempts, initial_ms, factor, max_ms| RestartRetry {
            max_attempts,
            initial_ms,
            factor,
            max_ms,
        };
        let delays = |policy: RestartRetry| (0..=6).map(|n| policy.delay_ms(n)).collect::<Vec<_>>();
        assert_eq!(delays(RestartRetry::default()), [None; 7]);
        assert_eq!(
            delays(p(4, 0.0, 1.0, None)),
            [None, Some(0.0), Some(0.0), Some(0.0), None, None, None]
        );
        assert_eq!(
            delays(p(5, 100.0, 2.0, None)),
            [
                None,
                Some(100.0),
                Some(200.0),
                Some(400.0),
                Some(800.0),
                None,
                None
            ]
        );
        assert_eq!(
            delays(p(6, 10.0, 1.5, Some(30.0))),
            [
                None,
                Some(10.0),
                Some(15.0),
                Some(22.5),
                Some(30.0),
                Some(30.0),
                None
            ]
        );
        assert_eq!(
            delays(p(3, 0.0, 3.0, Some(0.0))),
            [None, Some(0.0), Some(0.0), None, None, None, None]
        );
    }

    #[test]
    fn a_capture_holds_an_owners_round_failures_and_waiting_retry_as_json() {
        let (g, _clock) = clocked();
        let s = state(&g, "s", json!(1));
        let mut opts = RestartableOpts::new(vec![s.erased()], fwd);
        opts.name = Some("p".into());
        opts.recipe = Some(json!({ "ref": "fwd" }));
        opts.rounds = 3;
        opts.retry = retry(2, 100.0);
        let p = restartable::<Value>(&g, opts);
        let _k = p.node.subscribe(|_| {});
        s.set(json!("bad"));
        let cp = g.checkpoint().unwrap();
        let saved = cp.nodes.iter().find(|n| n.id == "p").unwrap();
        assert_eq!(
            saved.private_state,
            Some(json!({ "round": 1, "failures": 1, "attempt": 1, "waiting": true, "seen": 0 }))
        );
    }

    #[test]
    fn a_waiting_retrys_timer_goes_with_its_lifetime() {
        for unsubscribe in [true, false] {
            let (g, clock) = clocked();
            let s = state(&g, "s", json!(1));
            let r = fwd_owner(&g, &s, retry(3, 100.0));
            let t = Trace::new();
            let k = t.sub("k", "r", &r.node);
            assert_eq!(clock.running(), 0);
            s.set(json!("bad"));
            assert_eq!(clock.running(), 1);
            if unsubscribe {
                k();
            } else {
                s.error("gone");
            }
            let seen = t.all().len();
            clock.advance(1000);
            if unsubscribe {
                assert_eq!(t.all().len(), seen);
            }
            assert_eq!(clock.running(), 0, "unsubscribe {unsubscribe}");
        }
    }

    #[test]
    fn the_restartables_outside_request_and_its_handle_after_a_restore() {
        let g = graph();
        let s = state(&g, "s", json!(1));
        let mut opts = RestartableOpts::new(vec![s.erased()], fwd);
        opts.name = Some("m".into());
        opts.recipe = Some(json!({ "ref": "fwd" }));
        opts.rounds = 2;
        let handle = restartable::<Value>(&g, opts);
        let t = Trace::new();
        let _k = t.sub("k", "m", &handle.node);
        handle.restart();
        assert_eq!(t.data("k"), ["1", "1"]);
        handle.restart_state.invalidate();
        assert_eq!(
            (t.data("k"), handle.node.cache()),
            (vec!["1".to_owned(), "1".to_owned()], Some(json!(1)))
        );
        restartable_of::<Value>(&g, "m").restart();
        assert_eq!(t.data("k"), ["1", "1", "1"]);
    }

    // ---- checkpoint.test.mjs (F6, D812) ---------------------------------------------

    #[test]
    fn a_restart_owner_is_restored_with_its_round_request_number_and_live_inner() {
        let (g, clock) = clocked();
        let a = state(&g, "a", json!(1));
        let mut opts = named(RestartableOpts::new(vec![a.erased()], fwd));
        opts.recipe = Some(json!({ "ref": "fwd" }));
        opts.rounds = 2;
        let r0 = restartable::<Value>(&g, opts);
        let t = Trace::new();
        let _s = t.sub("s", "r", &r0.node);
        a.set(json!(2));
        r0.restart();
        a.set(json!(3));
        let r = restore_with(g.checkpoint().unwrap(), &clock);
        let r1 = restartable_of::<Value>(&r, "r");
        let rt = Trace::new();
        let _rs = rt.sub("s", "r", &r1.node);
        assert_eq!(r1.node.cache(), Some(json!(3)));
        assert_eq!(rt.during(|| r1.restart()), t.during(|| r0.restart()));
        assert_eq!(r1.restart_state.cache(), Some(json!(2)));
        let ra = found_state(&r, "a");
        assert_eq!(rt.during(|| ra.set(json!(4))), t.during(|| a.set(json!(4))));
    }

    #[test]
    fn a_restart_requested_at_a_restored_owner_before_its_first_subscription_starts_nothing() {
        let (g, clock) = clocked();
        let a = state(&g, "a", json!(1));
        let r0 = fwd_owner(&g, &a, RestartRetry::default());
        let _s = r0.node.subscribe(|_| {});
        a.set(json!(2));
        let attempts = facts(&r0.node)["attempt"].clone();
        let r = restore_with(g.checkpoint().unwrap(), &clock);
        let r1 = restartable_of::<Value>(&r, "r");
        r1.restart();
        let rt = Trace::new();
        let mut rs = None;
        assert_eq!(
            rt.during(|| rs = Some(rt.sub("s", "r", &r1.node))),
            ["s <- r: [START, DATA(2)]"]
        );
        assert_eq!(facts(&r1.node)["attempt"], attempts);
        assert_eq!(facts(&r1.node)["seen"], json!(1));
        found_state(&r, "a").set(json!(3));
        assert_eq!(r1.node.cache(), Some(json!(3)));
    }

    /// An owner whose inner failed with a retry waiting a minute, captured.
    fn waiting_owner() -> GraphCheckpoint {
        let (g, _clock) = clocked();
        let a = state(&g, "a", json!(1));
        let r = fwd_owner(&g, &a, retry(3, 60_000.0));
        let s = r.node.subscribe(|_| {});
        a.set(json!("bad"));
        assert_eq!(ended(&r.inner), error("bad"));
        let cp = g.checkpoint().unwrap();
        s();
        cp
    }

    #[test]
    fn an_owner_restored_while_a_retry_waited_waits_its_delay_again_in_full() {
        let clock = Clock::default();
        let r = restore_with(waiting_owner(), &clock);
        let rr = restartable_of::<Value>(&r, "r");
        found_state(&r, "a").set(json!(5));
        let _s = rr.node.subscribe(|_| {});
        assert_eq!(
            (rr.node.cache(), ended(&rr.node), ended(&rr.inner)),
            (Some(json!(1)), None, error("bad"))
        );
        clock.advance(59_999);
        assert_eq!(ended(&rr.inner), error("bad"));
        clock.advance(1);
        assert_eq!(
            (rr.node.cache(), ended(&rr.node), ended(&rr.inner)),
            (Some(json!(5)), None, None)
        );
        assert_eq!(facts(&rr.node)["failures"], json!(1));
        assert_eq!(facts(&rr.node)["attempt"], json!(1));
    }

    #[test]
    fn the_restored_retry_makes_no_hopeless_attempt_is_dropped_by_another_and_is_cleared() {
        let cp = waiting_owner();
        // An upstream that ended meanwhile: no inner is started over it.
        let clock = Clock::default();
        let ended_graph = restore_with(cp.clone(), &clock);
        found_state(&ended_graph, "a").complete();
        let r = restartable_of::<Value>(&ended_graph, "r");
        let _s = r.node.subscribe(|_| {});
        let t = Trace::new();
        let _o = t.sub("t", "r/inner", &r.inner);
        clock.advance(60_000);
        assert_eq!(
            (ended(&r.node), ended(&r.inner)),
            (error("bad"), error("bad"))
        );
        assert_eq!(t.all().iter().filter(|l| l.contains("START")).count(), 1);
        // Closing the lifetime clears the timer.
        let clock = Clock::default();
        let closed = restore_with(cp, &clock);
        found_state(&closed, "a").set(json!(7));
        let r = restartable_of::<Value>(&closed, "r");
        let s = r.node.subscribe(|_| {});
        assert_eq!(clock.running(), 1);
        s();
        assert_eq!(clock.running(), 0);
        clock.advance(60_000);
        let _s = r.node.subscribe(|_| {});
        assert_eq!((r.node.cache(), ended(&r.inner)), (Some(json!(7)), None));
    }

    #[test]
    fn an_owner_restored_with_a_live_inner_whose_input_fails_goes_on_as_the_original() {
        for max_attempts in [2, 3] {
            let (g, clock) = clocked();
            let a = state(&g, "a", json!(1));
            let r0 = fwd_owner(&g, &a, retry(max_attempts, 60_000.0));
            let _s = r0.node.subscribe(|_| {});
            assert_eq!(facts(&r0.node)["waiting"], json!(false));
            let r = restore_with(g.checkpoint().unwrap(), &clock);
            let r1 = restartable_of::<Value>(&r, "r");
            let ra = found_state(&r, "a");
            ra.set(json!("bad"));
            let _rs = r1.node.subscribe(|_| {});
            a.set(json!("bad"));
            let state_of = |r: &Restartable<Value>| {
                (
                    r.node.cache(),
                    ended(&r.node),
                    ended(&r.inner),
                    facts(&r.node),
                )
            };
            let waiting =
                json!({ "round": 1, "failures": 1, "attempt": 1, "waiting": true, "seen": 0 });
            assert_eq!(
                state_of(&r1),
                (Some(json!(1)), None, error("bad"), waiting.clone())
            );
            assert_eq!(state_of(&r1), state_of(&r0));
            ra.set(json!(5));
            a.set(json!(5));
            clock.advance(59_999);
            assert_eq!(state_of(&r1), (Some(json!(1)), None, error("bad"), waiting));
            clock.advance(1);
            let done =
                json!({ "round": 1, "failures": 1, "attempt": 1, "waiting": false, "seen": 0 });
            assert_eq!(state_of(&r1), (Some(json!(5)), None, None, done));
            assert_eq!(state_of(&r1), state_of(&r0));
        }
    }

    #[test]
    fn a_restored_waiting_retry_starts_the_delay_of_the_failure_it_follows() {
        let (g, clock) = clocked();
        let a = state(&g, "a", json!(1));
        let policy = RestartRetry {
            max_attempts: 4,
            initial_ms: 1_000.0,
            factor: 3.0,
            max_ms: None,
        };
        let r0 = fwd_owner(&g, &a, policy);
        let s = r0.node.subscribe(|_| {});
        a.set(json!("bad"));
        clock.advance(1_000);
        assert_eq!(
            (
                facts(&r0.node)["failures"].clone(),
                facts(&r0.node)["attempt"].clone()
            ),
            (json!(2), json!(2))
        );
        let cp = g.checkpoint().unwrap();
        s();
        let later = Clock::default();
        let r = restore_with(cp, &later);
        let r1 = restartable_of::<Value>(&r, "r");
        found_state(&r, "a").set(json!(5));
        let s = r1.node.subscribe(|_| {});
        later.advance(2_999);
        assert_eq!(
            (r1.node.cache(), ended(&r1.inner)),
            (Some(json!(1)), error("bad"))
        );
        later.advance(1);
        assert_eq!((r1.node.cache(), ended(&r1.inner)), (Some(json!(5)), None));
        assert_eq!(facts(&r1.node)["waiting"], json!(false));
        // Captured now, nothing waits; an inner that fails later is retried once.
        let again = restore_with(r.checkpoint().unwrap(), &Clock::default());
        s();
        let r2 = restartable_of::<Value>(&again, "r");
        let _s = r2.node.subscribe(|_| {});
        found_state(&again, "a").set(json!("bad"));
        assert_eq!(
            facts(&r2.node),
            json!({ "round": 1, "failures": 3, "attempt": 3, "waiting": true, "seen": 0 })
        );
    }

    #[test]
    fn the_restored_delay_follows_the_failure_count_not_the_attempt_number() {
        let (g, _clock) = clocked();
        let a = state(&g, "a", json!(1));
        let policy = RestartRetry {
            max_attempts: 4,
            initial_ms: 1_000.0,
            factor: 3.0,
            max_ms: None,
        };
        let r0 = fwd_owner(&g, &a, policy);
        let s = r0.node.subscribe(|_| {});
        r0.restart();
        a.set(json!("bad"));
        assert_eq!(
            (
                facts(&r0.node)["failures"].clone(),
                facts(&r0.node)["attempt"].clone()
            ),
            (json!(1), json!(2))
        );
        let cp = g.checkpoint().unwrap();
        s();
        let clock = Clock::default();
        let r = restore_with(cp, &clock);
        let r1 = restartable_of::<Value>(&r, "r");
        found_state(&r, "a").set(json!(5));
        let _s = r1.node.subscribe(|_| {});
        clock.advance(999);
        assert_eq!(
            (r1.node.cache(), ended(&r1.inner)),
            (Some(json!(1)), error("bad"))
        );
        clock.advance(1);
        assert_eq!((r1.node.cache(), ended(&r1.inner)), (Some(json!(5)), None));
    }

    #[test]
    fn a_waiting_owner_captured_again_before_its_first_activation_still_waits_in_full() {
        let first = restore_with(waiting_owner(), &Clock::default());
        let again = first.checkpoint().unwrap();
        let saved = again.nodes.iter().find(|n| n.id == "r").unwrap();
        assert_eq!(
            saved.private_state.as_ref().unwrap()["waiting"],
            json!(true)
        );
        let clock = Clock::default();
        let r = restore_with(again, &clock);
        let r1 = restartable_of::<Value>(&r, "r");
        found_state(&r, "a").set(json!(5));
        let _s = r1.node.subscribe(|_| {});
        clock.advance(59_999);
        assert_eq!(
            (r1.node.cache(), ended(&r1.inner)),
            (Some(json!(1)), error("bad"))
        );
        clock.advance(1);
        assert_eq!((r1.node.cache(), ended(&r1.inner)), (Some(json!(5)), None));
        assert_eq!(facts(&r1.node)["failures"], json!(1));
    }

    #[test]
    fn a_waiting_retrys_timer_is_cleared_when_the_lifetime_closes_restored_or_not() {
        let (g, clock) = clocked();
        let a = state(&g, "a", json!(1));
        let r0 = fwd_owner(&g, &a, retry(3, 60_000.0));
        let s = r0.node.subscribe(|_| {});
        a.set(json!("bad"));
        assert_eq!(clock.running(), 1);
        let cp = g.checkpoint().unwrap();
        s();
        assert_eq!(clock.running(), 0);
        let later = Clock::default();
        let r = restore_with(cp, &later);
        let r1 = restartable_of::<Value>(&r, "r");
        let s = r1.node.subscribe(|_| {});
        assert_eq!(later.running(), 1);
        s();
        assert_eq!(later.running(), 0);
    }

    #[test]
    fn a_superseded_retrys_timer_does_not_clear_the_record_of_the_retry_that_waits_now() {
        let (g, clock) = clocked();
        let a = state(&g, "a", json!(1));
        let r0 = fwd_owner(&g, &a, retry(4, 100.0));
        let s = r0.node.subscribe(|_| {});
        a.set(json!("bad"));
        clock.advance(60);
        a.set(json!(2));
        r0.restart();
        assert_eq!(
            (r0.node.cache(), facts(&r0.node)["waiting"].clone()),
            (Some(json!(2)), json!(false))
        );
        a.set(json!("bad"));
        assert_eq!(facts(&r0.node)["waiting"], json!(true));
        clock.advance(40);
        assert_eq!(
            (facts(&r0.node)["waiting"].clone(), ended(&r0.inner)),
            (json!(true), error("bad"))
        );
        let cp = g.checkpoint().unwrap();
        s();
        let later = Clock::default();
        let r = restore_with(cp, &later);
        let r1 = restartable_of::<Value>(&r, "r");
        found_state(&r, "a").set(json!(7));
        let _s = r1.node.subscribe(|_| {});
        later.advance(100);
        assert_eq!((r1.node.cache(), ended(&r1.inner)), (Some(json!(7)), None));
    }

    // checkpoint.test.mjs (D812): a requiring graph refuses a builder without a recipe.
    #[test]
    fn a_requiring_graph_refuses_a_restartable_without_a_recipe_and_keeps_what_it_made() {
        let g = graph_opts(GraphOptions {
            require_recipe: true,
            ..GraphOptions::default()
        });
        let a = state(&g, "a", json!(1));
        let refused = catch_unwind(AssertUnwindSafe(|| {
            restartable::<Value>(&g, named(RestartableOpts::new(vec![a.erased()], fwd)))
        }));
        assert!(refused.is_err());
        let mut opts = RestartableOpts::new(vec![a.erased()], fwd);
        opts.name = Some("r2".into());
        opts.recipe = Some(json!({ "ref": "fwd" }));
        restartable::<Value>(&g, opts);
        let ids: Vec<String> = g.describe().into_iter().map(|n| n.id).collect();
        assert_eq!(ids, ["a", "r/restart", "r2/restart", "r2/inner", "r2"]);
    }
    // A policy whose delays are all 0 never waits, whatever its first delay says.
    #[test]
    fn a_retry_capped_at_zero_does_not_wait() {
        let retry = RestartRetry {
            max_attempts: 3,
            initial_ms: 100.0,
            factor: 2.0,
            max_ms: Some(0.0),
        };
        assert!(!retry.waits());
    }
}
