//! The recover operators catchError, retry and repeat, the gate operator pause and the
//! async operator latestAsync, written from their contracts (root
//! `operators/contracts.jsonl`: O-catchError@1, O-retry@1, O-repeat@1, O-pause@1 and
//! O-latestAsync@1, read with O-common@2) and the root reference's
//! `reference/operators/recover.mjs`, `gate.mjs` and `async.mjs`. Their Rust shapes are
//! graphrefly-rs:D19 (1), (3) and (4).
//!
//! - [`catch_error`] is one node that follows its source and, at the source's ERROR, the
//!   Node its handler returns. The switch is one [`Ctx::rewire`], asked for in the run
//!   and made after the wave, so what the replacement holds arrives as a wave of its
//!   own. Its private state is the JSON `{ "switched": bool }`, and a checkpoint keeps
//!   its lifetime's dependencies by graph id, so a restored catchError follows its
//!   replacement without calling the handler again.
//! - [`retry`] and [`repeat`] are graph-first functions returning a [`Restartable`]: the
//!   restart owner and its inner (R-restart@3), built by the restart module. The inner
//!   is the operator `of` over `deps` at `<id>/inner`, which the owner renews with a new
//!   instance of its own definition for each attempt and round.
//! - [`pause`] is the pausable's own function (R-pause@2) as an operator over the
//!   source and a lock state the caller gives; [`pausable`](crate::pausable) builds one
//!   with its lock state and its writes.
//! - [`latest_async`] runs `f(value, signal)` for the latest input as a job on the
//!   graph driver's [`LocalAsyncDriver::spawn_local`](crate::LocalAsyncDriver) and
//!   sends the job's one result as a later wave (graphrefly:D832). Only the job started
//!   last may publish; the input a job is pending for is JSON private state, so a
//!   restored operator calls `f` again for it.
//!
//! The callbacks of catchError and latestAsync are restored as every operator callback
//! is: the caller gives the recipe in the node options and registers a restore
//! descriptor (graphrefly-rs:D19 (5)). Timers and the job runner come only from the
//! graph's environment.

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::rc::{Rc, Weak};
use std::sync::Once;

use serde_json::{json, Value};

use crate::async_driver::DriverCancel;
use crate::checkpoint::{register_checkpoint_json_encoder, value_json};
use crate::ctx::{Ctx, DepTerminal};
use crate::graph::{Graph, GraphNodeOpts, RestoreFactoryMeta};
use crate::lifetime::{cleanup, AbortSignal, Setup};
use crate::modules::restart::owned;
use crate::modules::{data_of, RestartRetry, Restartable};
use crate::node::{Core, Node, NodeOpts, Policy};
use crate::operators::Operator;
use crate::protocol::{AnyValue, ErrorPayload, Message};

/// The policies of catchError and latestAsync: every terminal and INVALIDATE of the
/// input is the function's to handle.
fn manual_opts() -> NodeOpts {
    NodeOpts {
        complete: Policy::Manual,
        error: Policy::Manual,
        invalidate: Policy::Manual,
        ..NodeOpts::default()
    }
}

/// Sends each array of `dep`'s DATA as it came.
fn send_arrays(ctx: &Ctx, waves: &[Vec<AnyValue>]) {
    for array in waves {
        if !array.is_empty() {
            ctx.down(data_of(array));
        }
    }
}

// ---------------------------------------------------------------------------
// catchError
// ---------------------------------------------------------------------------

/// Whether a catchError of this lifetime has switched: its own state, or the JSON a
/// restore brought back.
fn switched(ctx: &Ctx) -> bool {
    ctx.state_get::<Value>()
        .and_then(|st| st.get("switched").and_then(Value::as_bool))
        .unwrap_or(false)
}

/// catchError (O-catchError@1): follows its source; at the source's ERROR it calls
/// `handler(error)` once and follows the Node the handler returns, which gives its
/// snapshot, its values and its terminal. The DATA that came before the ERROR, in the
/// same array included, stays sent; a normal COMPLETE passes without the handler. It
/// switches at most once: a second fallback is a second catchError. There is no rescue.
///
/// A panic of the handler, or the replacement's ERROR, ends it with that new ERROR; a
/// panic drops what that run had sent, the DATA and the retraction of the ERROR's wave
/// included (R-failure). An INVALIDATE of the branch it follows retracts the output and
/// changes no selection: the source's ERROR can still switch once after it, and on the
/// replacement the selection stays; an INVALIDATE never calls the handler. A catchError
/// that deactivated has forgotten that it switched, and calls the handler again at its
/// next activation (O-common@2). A restored catchError that had switched follows its
/// replacement, and the handler is not called again: the switch is the lifetime's
/// dependencies, which a checkpoint keeps by graph id, so the replacement is a node of
/// the graph.
///
/// `handler` gets the ERROR's [`ErrorPayload`]. It is a callback: give the node a recipe in its
/// options and register a restore descriptor to capture it (graphrefly-rs:D19 (5)).
///
/// # Panics
///
/// The node panics when its run asks to follow a node of another graph, the node
/// itself or a node that depends on it; the panic is the node's ERROR (R-failure).
///
/// A result that is no node, which O-common calls an error, cannot be written
/// (graphrefly-rs:D21): the handler's type returns a Node.
///
/// ```compile_fail,E0308
/// use graphrefly::{catch_error, ErrorPayload, Node};
/// let g = graphrefly::graph();
/// let inner: Node<i32> = g.state(1i32).node().clone();
/// let _ = catch_error(move |e: &ErrorPayload| if e.as_str() == Some("x") {} else { inner.clone() });
/// ```
pub fn catch_error<T: 'static>(
    handler: impl Fn(&ErrorPayload) -> Node<T> + 'static,
) -> Operator<T> {
    Operator::fixed("catchError", 1, manual_opts(), move |ctx: &Ctx| {
        let switched = switched(ctx);
        ctx.state_set(json!({ "switched": switched }));
        let followed = ctx.dep(0);
        if followed.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        let end = followed.terminal();
        if switched {
            // The replacement is followed as any input is: its ERROR ends the branch
            // without that wave's DATA (O-common@2).
            if let Some(DepTerminal::Error(e)) = end {
                ctx.down(vec![Message::Error(e.clone())]);
                return;
            }
            send_arrays(ctx, followed.raw_waves());
            if end.is_some() {
                ctx.down(vec![Message::Complete]);
            }
            return;
        }
        // The source's DATA of its ERROR's wave is sent first (O-catchError@1).
        send_arrays(ctx, followed.raw_waves());
        let error = match end {
            None => return,
            Some(DepTerminal::Complete) => {
                ctx.down(vec![Message::Complete]);
                return;
            }
            Some(DepTerminal::Error(e)) => e.clone(),
        };
        let next = handler(&error);
        ctx.state_set(json!({ "switched": true }));
        ctx.rewire(vec![next.erased()]);
    })
}

// ---------------------------------------------------------------------------
// retry and repeat
// ---------------------------------------------------------------------------

/// The options of [`retry`] (O-retry@1, graphrefly-rs:D19 (1)): the inner `of` over
/// `deps`, the retry policy, and the owner's `name` and the inner's `recipe`.
pub struct RetryOpts<T> {
    /// The inner: an operator built at `<id>/inner` over `deps`, and renewed for each
    /// attempt.
    pub of: Operator<T>,
    /// The inner's dependencies, which the owner holds too; one at least.
    pub deps: Vec<Core>,
    /// Every attempt, the first included; at least 1. 1 retries nothing.
    pub max_attempts: u32,
    /// The delay after the first failure, in milliseconds; finite and at least 0.
    pub initial_ms: f64,
    /// The factor each further delay grows by; finite and at least 1.
    pub factor: f64,
    /// The longest delay, in milliseconds; none means no cap.
    pub max_ms: Option<f64>,
    /// The inner's recipe when its operator carries none; with a recipe on the inner
    /// the owner carries `restart.owner`, and a checkpoint can save both.
    pub recipe: Option<RestoreFactoryMeta>,
    /// The owner's id; by default a free `retry`, `retry1`, ...
    pub name: Option<String>,
}

impl<T> RetryOpts<T> {
    /// Options for the inner `of` over `deps`: one attempt, no delay, no cap.
    pub fn new(of: Operator<T>, deps: Vec<Core>) -> Self {
        let policy = RestartRetry::default();
        Self {
            of,
            deps,
            max_attempts: policy.max_attempts,
            initial_ms: policy.initial_ms,
            factor: policy.factor,
            max_ms: policy.max_ms,
            recipe: None,
            name: None,
        }
    }
}

/// The options of [`repeat`] (O-repeat@1, graphrefly-rs:D19 (1)): the inner `of` over
/// `deps`, the rounds, an optional retry policy, and the owner's `name` and the inner's
/// `recipe`.
pub struct RepeatOpts<T> {
    /// The inner: an operator built at `<id>/inner` over `deps`, and renewed for each
    /// round and attempt.
    pub of: Operator<T>,
    /// The inner's dependencies, which the owner holds too; one at least.
    pub deps: Vec<Core>,
    /// How many times the inner may complete in all, the first round included; a
    /// positive integer.
    pub rounds: usize,
    /// Within a round an ERROR is retried as [`retry`] does, each round with a fresh
    /// attempt budget; none retries nothing.
    pub retry: Option<RestartRetry>,
    /// The inner's recipe when its operator carries none.
    pub recipe: Option<RestoreFactoryMeta>,
    /// The owner's id; by default a free `repeat`, `repeat1`, ...
    pub name: Option<String>,
}

impl<T> RepeatOpts<T> {
    /// Options for the inner `of` over `deps`, played `rounds` times, with no retry.
    pub fn new(of: Operator<T>, deps: Vec<Core>, rounds: usize) -> Self {
        Self {
            of,
            deps,
            rounds,
            retry: None,
            recipe: None,
            name: None,
        }
    }
}

/// The owner of retry and repeat, over the inner operator `of`.
#[allow(clippy::too_many_arguments)] // the two option structs, spread
fn owned_operator<T: 'static>(
    g: &Graph,
    factory: &str,
    of: Operator<T>,
    deps: Vec<Core>,
    rounds: usize,
    retry: RestartRetry,
    recipe: Option<RestoreFactoryMeta>,
    name: Option<String>,
) -> Restartable<T> {
    let label = name.as_deref().unwrap_or(factory);
    assert!(
        !deps.is_empty(),
        "{factory} {label}: its inner has one dependency at least"
    );
    for (i, a) in deps.iter().enumerate() {
        assert!(
            !deps[..i].iter().any(|b| b.ptr_eq(a)),
            "{factory} {label}: its inputs are distinct nodes"
        );
    }
    owned(g, factory, name, deps, rounds, retry, move |g, id, deps| {
        let mut opts = GraphNodeOpts::named(id);
        opts.restore = recipe;
        g.init_node(of, deps, opts)
    })
}

/// retry (O-retry@1): starts its inner again when it ends with an ERROR, after the
/// policy's delay, while attempts are left. `max_attempts` counts every attempt, the
/// first included; after attempt n failed the next waits
/// `min(initial_ms * factor^(n-1), max_ms)` milliseconds on the graph's environment
/// driver. DATA already sent stays sent; a value sent gives no attempt back. It is the
/// restart owner and inner (R-restart@3): the inner is `opts.of` over `opts.deps` at
/// `<id>/inner`, each attempt a new instance of it, which runs on what its dependencies
/// hold then. No attempt is made once every dependency has ended, or one has ended with
/// ERROR.
///
/// An effective INVALIDATE of the active inner retracts the output and keeps the attempt
/// and the budget; while a retry waits, an INVALIDATE of a dependency retracts it and
/// keeps the pending attempt, its deadline and the budget. Only an ERROR schedules a
/// retry. A checkpoint keeps the attempts used; a restored retry that was waiting waits
/// its delay again in full, for the same attempt.
///
/// # Panics
///
/// Panics when `opts.deps` is empty or names a node twice, when the policy is invalid,
/// or when a retry that waits is built in a graph without an environment driver
/// (graphrefly-rs:D17 (7)); these come before any node is made. Then as
/// [`Graph::init_node`] does for the inner (a dependency count the operator does not
/// take, a graph that requires a recipe).
pub fn retry<T: 'static>(g: &Graph, opts: RetryOpts<T>) -> Restartable<T> {
    let policy = RestartRetry {
        max_attempts: opts.max_attempts,
        initial_ms: opts.initial_ms,
        factor: opts.factor,
        max_ms: opts.max_ms,
    };
    owned_operator(
        g,
        "retry",
        opts.of,
        opts.deps,
        1,
        policy,
        opts.recipe,
        opts.name,
    )
}

/// repeat (O-repeat@1): starts its inner again when it completes normally, until the
/// rounds are used. `rounds` is a positive integer and counts every round, the first
/// included. With a retry policy an ERROR is retried as [`retry`] does, each round with a
/// fresh attempt budget, counted apart from the rounds. DATA already sent stays sent. It
/// is the restart owner and inner (R-restart@3): each round is a new instance of
/// `opts.of`, which runs on what its dependencies hold then.
///
/// An effective INVALIDATE of the active inner retracts the output and keeps the round;
/// only a normal COMPLETE advances it. A checkpoint keeps the rounds completed and the
/// attempts used in the current round.
///
/// # Panics
///
/// As [`retry`] does, and when `opts.rounds` is 0 ("rounds is a positive integer").
pub fn repeat<T: 'static>(g: &Graph, opts: RepeatOpts<T>) -> Restartable<T> {
    owned_operator(
        g,
        "repeat",
        opts.of,
        opts.deps,
        opts.rounds,
        opts.retry.unwrap_or_default(),
        opts.recipe,
        opts.name,
    )
}

// ---------------------------------------------------------------------------
// pause
// ---------------------------------------------------------------------------

/// pause (O-pause@1): holds the source's arrays while the lock state holds a non-empty
/// list, and sends them, each as it arrived, when the last lock is released (R-pause@2).
/// It is an operator over `[source, lock state]`; the lock state is any state node whose
/// value is the JSON list of the locks held, and [`pause_locks`](crate::pause_locks)
/// builds one with its writes.
///
/// The lock state's list after the wave decides for that wave's source arrays and for
/// its terminal. A source INVALIDATE retracts the output, also while paused, and
/// discards what was held before it; an INVALIDATE of the lock state leaves it without a
/// list, which holds no lock: what was held is released, and it retracts nothing, also
/// in the wave of an ERROR. The source's terminal passes at once: unpaused in the last
/// array of that run, after its DATA, paused alone, what was held dropped. The lock
/// state's COMPLETE alone does not end it; its ERROR does. What was held is private
/// state a checkpoint saves; a restored pause whose source no longer holds a value
/// discards it. It carries the recipe `pause`, which the default restore registry holds;
/// a checkpoint saved when it carried a [`pausable`](crate::pausable())'s, `pause.pausable`,
/// is restored as one, over a lock state that is a state.
#[must_use]
pub fn pause<T: 'static>() -> Operator<T> {
    crate::modules::pause::register_encoders();
    let mut op = Operator::fixed(
        "pause",
        2,
        crate::modules::pause::pausable_policies(),
        |_: &Ctx| {},
    );
    // The pausables' own function, not one that calls it, so `pausable_of` knows the node.
    op.body = crate::modules::pause::pausable_fn();
    op.over_distinct(2).with_recipe("pause", None)
}

// ---------------------------------------------------------------------------
// latestAsync
// ---------------------------------------------------------------------------

/// The job that may publish.
struct Job {
    serial: u64,
    signal: AbortSignal,
    cancel: Option<DriverCancel>,
}

/// latestAsync's private state: the input the job is pending for, whether the source
/// completed (both saved as JSON), and the job that may publish (not saved).
#[derive(Default)]
struct Pending {
    pending: Option<AnyValue>,
    source_done: bool,
    job: Option<Job>,
    serial: u64,
}

type SharedPending = RefCell<Pending>;

fn register_pending_encoder() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        register_checkpoint_json_encoder::<SharedPending>(|st, path| {
            let st = st.borrow();
            let pending = match &st.pending {
                Some(v) => vec![value_json(v.as_ref(), &format!("{path}.pending[0]"))?],
                None => Vec::new(),
            };
            Ok(json!({ "pending": pending, "sourceDone": st.source_done }))
        });
    });
}

/// The private state of this lifetime, made from what a restore brought back (with the
/// pending input as JSON) or fresh.
fn pending_state(ctx: &Ctx) -> Rc<SharedPending> {
    if let Some(st) = ctx.state_get::<SharedPending>() {
        return st;
    }
    let st = ctx
        .state_get::<Value>()
        .map(|saved| Pending {
            pending: saved
                .get("pending")
                .and_then(Value::as_array)
                .and_then(|p| p.first())
                .map(|v| Rc::new(v.clone()) as AnyValue),
            source_done: saved
                .get("sourceDone")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            ..Pending::default()
        })
        .unwrap_or_default();
    ctx.state_set(RefCell::new(st));
    ctx.state_get::<SharedPending>()
        .expect("the state was just set in an open lifetime")
}

/// Takes the right to publish from the job that holds it, aborts its signal and drops
/// its work.
fn revoke(st: &SharedPending) {
    let job = st.borrow_mut().job.take();
    if let Some(job) = job {
        job.signal.abort();
        if let Some(cancel) = job.cancel {
            cancel();
        }
    }
}

type AsyncJobFn<S, T, E> =
    Rc<dyn Fn(&S, AbortSignal) -> std::pin::Pin<Box<dyn Future<Output = Result<T, E>>>>>;

/// Starts the job for `value`: the job before it loses its right to publish first.
fn start<S: 'static, T: 'static, E: Into<ErrorPayload> + 'static>(
    ctx: &Ctx,
    st: &Rc<SharedPending>,
    f: &AsyncJobFn<S, T, E>,
    value: Rc<S>,
) {
    revoke(st);
    let signal = AbortSignal::new();
    let serial = {
        let mut s = st.borrow_mut();
        s.serial += 1;
        s.pending = Some(value.clone() as AnyValue);
        s.serial
    };
    // The driver first: f starts no work that would never run.
    let driver = ctx
        .local_async_driver()
        .expect("latest_async: its jobs run on the graph's environment driver, and it has none");
    // A panic of f is a panic of the function (R-failure).
    let work = f(&value, signal.clone());
    st.borrow_mut().job = Some(Job {
        serial,
        signal,
        cancel: None,
    });
    let weak: Weak<SharedPending> = Rc::downgrade(st);
    let later = ctx.defer();
    let cancel = driver.spawn_local(Box::pin(async move {
        let result = work.await;
        let Some(st) = weak.upgrade() else {
            return;
        };
        let done = {
            let mut s = st.borrow_mut();
            if s.job.as_ref().map(|j| j.serial) != Some(serial) {
                return; // stale: it lost its right to publish
            }
            // A job that has published is done: it is not aborted afterwards.
            s.job = None;
            s.pending = None;
            s.source_done
        };
        match result {
            Ok(v) => {
                later.down(vec![Message::Data(Rc::new(v) as AnyValue)]);
                if done {
                    later.down(vec![Message::Complete]);
                }
            }
            Err(e) => later.down(vec![Message::Error(e.into().thrown())]),
        }
    }));
    let mut s = st.borrow_mut();
    // A job that settled while it was spawned has nothing left to cancel.
    if let Some(job) = s.job.as_mut().filter(|job| job.serial == serial) {
        job.cancel = Some(cancel);
    }
}

/// Whether the source still holds the input a restored operator's job was pending for:
/// asked of the values, as JSON (O-latestAsync@1).
fn holds_pending<S: 'static>(source: Option<Rc<S>>, pending: &AnyValue) -> bool {
    let Some(source) = source else {
        return false;
    };
    let saved = value_json(pending.as_ref(), "pending");
    let now = value_json(source.as_ref() as &dyn Any, "source");
    matches!((saved, now), (Ok(a), Ok(b)) if a == b)
}

/// latestAsync (O-latestAsync@1): starts `f(value, signal)` for the latest input and
/// sends its one result as a later wave. Only the newest job may publish: a newer input
/// aborts the job before it, and a stale job's success or failure is ignored. Only the
/// last input value of a wave starts a job; a value equal to the one a job is pending
/// for is a newer input. `f` is called in the run, so a panic of `f` is the function's
/// (R-failure), and it gives its result later as a future, which runs on the graph
/// environment's [`LocalAsyncDriver::spawn_local`](crate::LocalAsyncDriver)
/// (graphrefly-rs:D19 (4), graphrefly:D832). A job that loses its right to publish has
/// its signal aborted and its future dropped; one that has published is done, and its
/// signal is not aborted afterwards.
///
/// After the source's COMPLETE it waits for the current job, sends its result and then
/// completes in an array of its own; with no current job it completes at once. The
/// current job's `Err` ends it with an ERROR carrying the error as an [`ErrorPayload`]
/// (R-failure); the source's ERROR ends it at once and aborts the job. A source
/// INVALIDATE retracts the output, takes the current job's right to publish and aborts
/// its signal; DATA after the last INVALIDATE of a wave starts one job, and the operator
/// stays active. PENDING or RESOLVED alone revokes no job. A deactivation aborts the job
/// and forgets its input (O-common@2).
///
/// The input a job is pending for is private state, saved as JSON: at a restored
/// operator's first activation it calls `f` again for that input, with a new signal,
/// when its source still holds an equal value; whether that is fresh work or the same
/// job found again is `f`'s. A restored operator whose source no longer holds a value
/// starts no job for it. `f` is a callback: give the node a recipe in its options and
/// register a restore descriptor to capture it (graphrefly-rs:D19 (5)).
///
/// # Panics
///
/// The node panics, which is its ERROR, when a job must start and the graph has no
/// environment driver ([`EnvironmentDrivers::with_local_async`](crate::environment::EnvironmentDrivers::with_local_async)).
pub fn latest_async<S, T, E, Fut>(f: impl Fn(&S, AbortSignal) -> Fut + 'static) -> Operator<T>
where
    S: 'static,
    T: 'static,
    E: Into<ErrorPayload> + 'static,
    Fut: Future<Output = Result<T, E>> + 'static,
{
    register_pending_encoder();
    let f: AsyncJobFn<S, T, E> = Rc::new(move |value: &S, signal: AbortSignal| {
        Box::pin(f(value, signal)) as std::pin::Pin<Box<dyn Future<Output = Result<T, E>>>>
    });
    let run_f = f.clone();
    let body = move |ctx: &Ctx| {
        let source = ctx.dep(0);
        let st = pending_state(ctx);
        // A restored operator's first run whose source no longer holds a value: it was
        // invalidated while the graph was saved, and the pending input is dropped.
        if source.invalidated() || (ctx.seed.is_some() && !source.has()) {
            revoke(&st);
            st.borrow_mut().pending = None;
        }
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        match source.terminal() {
            Some(DepTerminal::Error(e)) => {
                revoke(&st);
                st.borrow_mut().pending = None;
                ctx.down(vec![Message::Error(e.clone())]);
                return;
            }
            Some(DepTerminal::Complete) => st.borrow_mut().source_done = true,
            None => {}
        }
        if let Some(last) = source.values::<S>().pop() {
            start(ctx, &st, &run_f, last);
            return;
        }
        let (done, pending) = {
            let s = st.borrow();
            (s.source_done, s.pending.is_some())
        };
        if done && !pending {
            ctx.down(vec![Message::Complete]);
        }
    };
    // At each activation: a restored operator that holds a pending input calls f again
    // for it while its source still holds an equal value and has not ended with ERROR
    // (when the source changed, the run starts the new value's job alone). The
    // lifetime's close aborts the job that may publish.
    let setup = Setup::new(move |ctx: &Ctx| {
        let st = pending_state(ctx);
        let source = ctx.dep(0);
        let pending = st.borrow().pending.clone();
        let errored = matches!(source.terminal(), Some(DepTerminal::Error(_)));
        if let Some(pending) = pending {
            let value = source.value::<S>();
            if !errored && holds_pending(value.clone(), &pending) {
                start(ctx, &st, &f, value.expect("held"));
            }
        }
        cleanup(|closing| {
            if let Some(st) = closing.state_get::<SharedPending>() {
                revoke(&st);
            }
        })
    });
    let mut opts = manual_opts();
    opts.setup = Some(setup);
    Operator::fixed("latestAsync", 1, opts, body)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use super::*;
    use crate::async_driver::LocalAsyncDriver;
    use crate::checkpoint::{default_restore_registry, restore_graph, RestoreGraphOptions};
    use crate::environment::EnvironmentDrivers;
    use crate::graph::{graph, graph_opts, GraphOptions};
    use crate::modules::test_support::Trace;
    use crate::node::State;
    use crate::operators::map;

    type Spawned = Pin<Box<dyn Future<Output = ()>>>;

    /// A driver whose spawned work runs only when the test asks.
    #[derive(Clone, Default)]
    struct Jobs(
        Rc<RefCell<Vec<(u64, Spawned)>>>,
        Rc<Cell<u64>>,
        Rc<Cell<usize>>,
    );

    impl Jobs {
        fn run(&self) {
            loop {
                let Some((id, mut fut)) = self.0.borrow_mut().pop() else {
                    return;
                };
                let mut cx = Context::from_waker(Waker::noop());
                if fut.as_mut().poll(&mut cx).is_pending() {
                    self.0.borrow_mut().insert(0, (id, fut));
                    return;
                }
            }
        }

        fn spawned(&self) -> usize {
            self.0.borrow().len()
        }

        fn cancelled(&self) -> usize {
            self.2.get()
        }
    }

    impl LocalAsyncDriver for Jobs {
        fn sleep(&self, _: Duration, _: Box<dyn FnOnce()>) -> DriverCancel {
            unimplemented!("no timers here")
        }

        fn interval(&self, _: Duration, _: Rc<dyn Fn()>) -> DriverCancel {
            unimplemented!("no timers here")
        }

        fn spawn_local(&self, fut: Spawned) -> DriverCancel {
            let id = self.1.get();
            self.1.set(id + 1);
            self.0.borrow_mut().push((id, fut));
            let (jobs, cancelled) = (self.0.clone(), self.2.clone());
            Box::new(move || {
                jobs.borrow_mut().retain(|(j, _)| *j != id);
                cancelled.set(cancelled.get() + 1);
            })
        }
    }

    fn with_jobs() -> (Graph, Jobs) {
        let jobs = Jobs::default();
        let g = graph_opts(GraphOptions {
            environment: EnvironmentDrivers::new().with_local_async(Rc::new(jobs.clone())),
            ..GraphOptions::default()
        });
        (g, jobs)
    }

    /// A future that is ready once `slot` holds a result.
    fn settled_by(
        slot: Rc<RefCell<Option<Result<i32, String>>>>,
    ) -> impl Future<Output = Result<i32, String>> {
        std::future::poll_fn(move |_| match slot.borrow_mut().take() {
            Some(r) => Poll::Ready(r),
            None => Poll::Pending,
        })
    }

    /// Options naming a node `id` with a recipe, so that a checkpoint can capture it.
    fn recipe_named(id: &str) -> GraphNodeOpts {
        let mut opts = GraphNodeOpts::named(id);
        opts.restore = Some(RestoreFactoryMeta::registry_ref("test"));
        opts
    }

    fn refusal(f: impl FnOnce()) -> String {
        let p = catch_unwind(AssertUnwindSafe(f)).expect_err("refused");
        p.downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default()
    }

    // ---- latestAsync -------------------------------------------------------------

    #[test]
    fn latest_async_runs_its_job_on_the_graph_driver_and_sends_the_result_later() {
        let (g, jobs) = with_jobs();
        let s = g.state_empty_opts::<i32>(GraphNodeOpts::named("s"));
        let slot = Rc::new(RefCell::new(None));
        let given = slot.clone();
        let x = g.init_node(
            latest_async(move |v: &i32, _signal: AbortSignal| {
                assert_eq!(*v, 1);
                settled_by(given.clone())
            }),
            vec![s.erased()],
            GraphNodeOpts::named("x"),
        );
        let t = Trace::new();
        let _k = t.sub("k", "x", &x);
        assert_eq!(t.during(|| s.set(1)), ["k <- x: [PENDING, RESOLVED]"]);
        assert_eq!(jobs.spawned(), 1);
        assert!(t.during(|| jobs.run()).is_empty(), "nothing until settled");
        *slot.borrow_mut() = Some(Ok(10));
        assert_eq!(t.during(|| jobs.run()), ["k <- x: [PENDING, DATA(10)]"]);
    }

    #[test]
    fn a_newer_input_aborts_the_signal_and_drops_the_work_of_the_job_before_it() {
        let (g, jobs) = with_jobs();
        let s = g.state_empty::<i32>();
        let signals = Rc::new(RefCell::new(Vec::<AbortSignal>::new()));
        let seen = signals.clone();
        let x = g.init_node(
            latest_async(move |_: &i32, signal: AbortSignal| {
                seen.borrow_mut().push(signal);
                std::future::pending::<Result<i32, String>>()
            }),
            vec![s.erased()],
            GraphNodeOpts::default(),
        );
        let _k = x.subscribe(|_| {});
        s.set(1);
        s.set(2);
        let aborted: Vec<bool> = signals
            .borrow()
            .iter()
            .map(AbortSignal::is_aborted)
            .collect();
        assert_eq!(aborted, [true, false]);
        assert_eq!((jobs.spawned(), jobs.cancelled()), (1, 1));
    }

    #[test]
    fn a_failed_job_ends_latest_async_with_its_error_shown() {
        let (g, jobs) = with_jobs();
        let s = g.state(1i32);
        let x = g.init_node(
            latest_async(|_: &i32, _: AbortSignal| async { Err::<i32, _>("bad") }),
            vec![s.erased()],
            GraphNodeOpts::named("x"),
        );
        let t = Trace::new();
        let _k = t.sub("k", "x", &x);
        assert_eq!(
            t.during(|| jobs.run()),
            ["k <- x: [PENDING, ERROR(\"bad\")]"]
        );
    }

    // A job's Err is the job's throw: a boolean is no payload and gives "" (R-failure@5,
    // graphrefly:D814 (3)); the node still ends, not stranded by a refused array.
    #[test]
    fn a_job_failing_with_a_boolean_ends_latest_async_with_the_empty_string() {
        let (g, jobs) = with_jobs();
        let s = g.state(1i32);
        let x = g.init_node(
            latest_async(|_: &i32, _: AbortSignal| async {
                Err::<i32, _>(serde_json::json!(true))
            }),
            vec![s.erased()],
            GraphNodeOpts::named("x"),
        );
        let t = Trace::new();
        let _k = t.sub("k", "x", &x);
        assert_eq!(t.during(|| jobs.run()), ["k <- x: [PENDING, ERROR(\"\")]"]);
    }

    #[test]
    fn without_a_driver_a_job_cannot_start_and_latest_async_ends_with_error() {
        let g = graph();
        let s = g.state(1i32);
        let x = g.init_node(
            latest_async(|v: &i32, _: AbortSignal| std::future::ready(Ok::<i32, String>(*v))),
            vec![s.erased()],
            GraphNodeOpts::named("x"),
        );
        let t = Trace::new();
        let mut sub = None;
        let out = t.during(|| sub = Some(t.sub("k", "x", &x)));
        assert_eq!(out.len(), 1);
        assert!(out[0].starts_with("k <- x: [START, ERROR("), "{out:?}");
        assert!(out[0].contains("environment driver"), "{out:?}");
    }

    #[test]
    fn the_pending_input_is_json_private_state() {
        let (g, _jobs) = with_jobs();
        let s = g.state_opts(json!({"q": 1}), GraphNodeOpts::named("s"));
        let x = g.init_node(
            latest_async(|_: &Value, _: AbortSignal| std::future::pending::<Result<i32, String>>()),
            vec![s.erased()],
            recipe_named("x"),
        );
        let _k = x.subscribe(|_| {});
        let saved = g
            .checkpoint()
            .unwrap()
            .nodes
            .into_iter()
            .find(|n| n.id == "x")
            .and_then(|n| n.private_state);
        assert_eq!(
            saved,
            Some(json!({ "pending": [{"q": 1}], "sourceDone": false }))
        );
    }

    // ---- catchError ----------------------------------------------------------------

    #[test]
    fn catch_error_gives_the_handler_the_payload_and_its_state_is_json() {
        let g = graph();
        let s = g.state_empty_opts::<i32>(GraphNodeOpts::named("s"));
        let r = g.state_opts(7i32, GraphNodeOpts::named("r"));
        let got = Rc::new(RefCell::new(Vec::<ErrorPayload>::new()));
        let seen = got.clone();
        let fallback = r.node().clone();
        let x = g.init_node(
            catch_error(move |e: &ErrorPayload| {
                seen.borrow_mut().push(e.clone());
                fallback.clone()
            }),
            vec![s.erased()],
            recipe_named("x"),
        );
        let t = Trace::new();
        let _k = t.sub("k", "x", &x);
        let out = t.during(|| s.error("boom"));
        assert_eq!(
            out,
            ["k <- x: [PENDING, RESOLVED]", "k <- x: [PENDING, DATA(7)]"]
        );
        assert_eq!(*got.borrow(), [ErrorPayload::from("boom")]);
        let cp = g.checkpoint().unwrap();
        let x_saved = cp.nodes.iter().find(|n| n.id == "x").unwrap();
        assert_eq!(x_saved.private_state, Some(json!({ "switched": true })));
        assert_eq!(x_saved.lifetime_deps, Some(vec!["r".to_owned()]));
    }

    #[test]
    fn a_replacement_of_another_graph_ends_catch_error_with_an_error() {
        let g = graph();
        let other = graph();
        let s = g.state_empty::<i32>();
        let elsewhere = other.state(1i32).node().clone();
        let x = g.init_node(
            catch_error(move |_: &ErrorPayload| elsewhere.clone()),
            vec![s.erased()],
            GraphNodeOpts::named("x"),
        );
        let t = Trace::new();
        let _k = t.sub("k", "x", &x);
        let out = t.during(|| s.error("boom"));
        assert!(
            out.iter().any(|l| l.contains("ERROR(")),
            "the switch is refused as the node's ERROR: {out:?}"
        );
    }

    // ---- retry and repeat ----------------------------------------------------------

    #[test]
    fn retry_and_repeat_refuse_what_the_contract_refuses_before_any_node_is_made() {
        let g = graph();
        let a = g.state_opts(1i32, GraphNodeOpts::named("a"));
        let double = || map(|v: &i32| v * 2);
        let none = refusal(|| {
            retry(&g, RetryOpts::new(double(), vec![]));
        });
        assert!(none.contains("one dependency at least"), "{none}");
        let twice = refusal(|| {
            retry(&g, RetryOpts::new(double(), vec![a.erased(), a.erased()]));
        });
        assert!(twice.contains("distinct"), "{twice}");
        let zero = refusal(|| {
            repeat(&g, RepeatOpts::new(double(), vec![a.erased()], 0));
        });
        assert!(
            zero.contains("repeat repeat: rounds is a positive integer"),
            "{zero}"
        );
        let mut bad = RetryOpts::new(double(), vec![a.erased()]);
        bad.max_attempts = 0;
        let bad = refusal(|| {
            retry(&g, bad);
        });
        assert!(bad.contains("maxAttempts"), "{bad}");
        let mut waits = RetryOpts::new(double(), vec![a.erased()]);
        waits.max_attempts = 2;
        waits.initial_ms = 10.0;
        let waits = refusal(|| {
            retry(&g, waits);
        });
        assert!(waits.contains("environment driver"), "{waits}");
        let ids: Vec<String> = g.describe().into_iter().map(|n| n.id).collect();
        assert_eq!(ids, ["a"], "no node is left behind");
    }

    #[test]
    fn retry_builds_its_inner_at_id_inner_and_carries_the_owner_recipe_with_the_inners() {
        let g = graph();
        let a = g.state_opts(1i32, GraphNodeOpts::named("a"));
        let mut opts = RetryOpts::new(crate::operators::take::<i32>(5), vec![a.erased()]);
        opts.max_attempts = 3;
        let r = retry(&g, opts);
        let ids: Vec<String> = g.describe().into_iter().map(|n| n.id).collect();
        assert_eq!(ids, ["a", "retry/restart", "retry/inner", "retry"]);
        assert_eq!(
            r.node.definition().recipe,
            Some(json!({ "ref": "restart.owner", "config": {
                "deps": ["a"], "rounds": 1,
                "retry": { "maxAttempts": 3, "initialMs": 0, "factor": 1 } } }))
        );
        let t = Trace::new();
        let _k = t.sub("k", "retry", &r.node);
        let cp = g.checkpoint().unwrap();
        let restored = restore_graph(cp, RestoreGraphOptions::new(default_restore_registry()));
        assert!(restored.is_ok(), "take's recipe and the owner's restore");
    }

    #[test]
    fn repeat_plays_its_inner_rounds_times_on_what_its_dependency_holds() {
        let g = graph();
        let a: State<i32> = g.state_opts(4, GraphNodeOpts::named("a"));
        let r = repeat(
            &g,
            RepeatOpts::new(crate::operators::take::<i32>(1), vec![a.erased()], 3),
        );
        let t = Trace::new();
        let _k = t.sub("k", "repeat", &r.node);
        assert_eq!(t.data("k"), ["4", "4", "4"]);
        assert!(r.node.status().is_terminal());
    }

    // ---- pause ---------------------------------------------------------------------

    #[test]
    fn the_pause_operator_holds_while_locked_and_is_restored_from_the_default_registry() {
        let g = graph();
        let s = g.state_opts(json!(1), GraphNodeOpts::named("s"));
        let locks = g.state_opts(json!(["L"]), GraphNodeOpts::named("locks"));
        let p = g.init_node(
            pause::<Value>(),
            vec![s.erased(), locks.erased()],
            GraphNodeOpts::named("p"),
        );
        let t = Trace::new();
        let _k = t.sub("k", "p", &p);
        s.set(json!(2));
        assert_eq!(p.definition().recipe, Some(json!({ "ref": "pause" })));
        let cp = g.checkpoint().unwrap();
        let r = restore_graph(cp, RestoreGraphOptions::new(default_restore_registry())).unwrap();
        let rp = r.find("p").unwrap().as_node::<Value>();
        let rt = Trace::new();
        let _rk = rt.sub("k", "p", &rp);
        let rl = r.find("locks").unwrap().as_state::<Value>().unwrap();
        assert_eq!(
            rt.during(|| rl.set(json!([]))),
            ["k <- p: [PENDING, DATA(1)]", "k <- p: [PENDING, DATA(2)]"]
        );
    }

    #[test]
    fn the_pause_operator_takes_two_inputs() {
        let g = graph();
        let s = g.state(1i32);
        let one = refusal(|| {
            g.init_node(pause::<i32>(), vec![s.erased()], GraphNodeOpts::default());
        });
        assert!(one.contains("expected 2 dependencies"), "{one}");
        let twice = refusal(|| {
            g.init_node(
                pause::<i32>(),
                vec![s.erased(), s.erased()],
                GraphNodeOpts::default(),
            );
        });
        assert!(
            twice.contains("pause: its inputs are distinct nodes"),
            "{twice}"
        );
        assert_eq!(g.describe().len(), 1, "no node is left behind");
    }
}
