//! The time operators debounce, throttle, auditTime, delay, bufferTime and timeout,
//! written from their contracts (root `operators/contracts.jsonl`: O-debounce,
//! O-throttle, O-auditTime, O-delay, O-bufferTime, O-timeout, with O-common@2) and the
//! root reference's `reference/operators/time.mjs`.
//!
//! Each is one node over its source with a positive `ms`, refused when the operator is
//! built otherwise. Its timers come only from its graph's environment driver
//! (graphrefly:D832, graphrefly-rs:D19): it starts a timer and cancels it, and never
//! reads the time. A graph without a driver ends the operator with ERROR when it needs a
//! timer. A timer's firing sends through a [`crate::DeferredCtx`] of the lifetime that
//! started it, so each firing is a wave of its own (O-common), and the lifetime's
//! cleanup cancels what is still running (R-lifetime).
//!
//! What is pending is private state, as JSON a checkpoint carries (graphrefly-rs:D19
//! (3)); a running timer is not, and the setup starts it again in full at a restored
//! operator's first activation (R-checkpoint):
//!
//! - debounce `{ candidate }`: the latest DATA, sent once `ms` passed without another;
//! - auditTime `{ candidate }`: the latest DATA, sent when the window an input opened ends;
//! - delay `{ queue }`: one item per source wave, `{ invalidate, arrays, complete }`;
//! - bufferTime `{ items }`: the payloads of the window that is open;
//! - throttle and timeout keep nothing (`{}`): a deadline is not kept.
//!
//! Policies: manual INVALIDATE (debounce and auditTime drop their candidate at it, delay
//! sends it on later, the others retract at once), manual COMPLETE (delay sends it
//! later, the others end in the function) and manual ERROR (the source's ERROR ends the
//! operator at once and drops what is pending). A restored debounce or auditTime whose
//! source no longer holds a value had its source invalidated while the graph was saved,
//! and drops its candidate. Each has a recipe `{ ref: <name>, config: { ms } }` that the
//! default restore registry rebuilds.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::{Rc, Weak};
use std::sync::Once;
use std::time::Duration;

use serde_json::{json, Value};

use crate::async_driver::{DriverCancel, LocalAsyncDriver};
use crate::checkpoint::{register_checkpoint_json_encoder, value_json, GraphRestoreResult};
use crate::ctx::{Ctx, DeferredCtx, DepTerminal, DepView};
use crate::lifetime::{cleanup, Cleanup};
use crate::node::{NodeOpts, Policy};
use crate::operators::Operator;
use crate::protocol::{AnyValue, ErrorPayload, Message, Wave};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Debounce,
    Throttle,
    AuditTime,
    Delay,
    BufferTime,
    Timeout,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Debounce => "debounce",
            Kind::Throttle => "throttle",
            Kind::AuditTime => "auditTime",
            Kind::Delay => "delay",
            Kind::BufferTime => "bufferTime",
            Kind::Timeout => "timeout",
        }
    }
}

// ---------------------------------------------------------------------------
// The timers of one lifetime
// ---------------------------------------------------------------------------

#[derive(Default)]
struct TimerSet {
    next: u64,
    running: Vec<(u64, DriverCancel)>,
}

/// The timers one lifetime runs: its setup makes them, its cleanup cancels them.
#[derive(Clone, Default)]
struct Timers(Rc<RefCell<TimerSet>>);

impl Timers {
    fn running(&self) -> usize {
        self.0.borrow().running.len()
    }

    fn stop_all(&self) {
        let cancels: Vec<_> = self.0.borrow_mut().running.drain(..).collect();
        for (_, cancel) in cancels {
            cancel();
        }
    }

    fn id(&self) -> u64 {
        let mut set = self.0.borrow_mut();
        set.next += 1;
        set.next
    }

    /// Starts a timer that fires `f` once after `ms`, unless it is stopped first.
    fn start(&self, driver: &Rc<dyn LocalAsyncDriver>, ms: u64, f: impl FnOnce() + 'static) {
        let id = self.id();
        let weak: Weak<RefCell<TimerSet>> = Rc::downgrade(&self.0);
        let cancel = driver.sleep(
            Duration::from_millis(ms),
            Box::new(move || {
                let Some(set) = weak.upgrade() else { return };
                let removed = {
                    let mut set = set.borrow_mut();
                    let at = set.running.iter().position(|(i, _)| *i == id);
                    at.map(|at| set.running.remove(at))
                };
                // A stopped timer whose driver fires it anyway does nothing.
                if removed.is_some() {
                    f();
                }
            }),
        );
        self.0.borrow_mut().running.push((id, cancel));
    }

    /// Starts a timer that fires `f` every `ms` until it is stopped.
    fn every(&self, driver: &Rc<dyn LocalAsyncDriver>, ms: u64, f: Rc<dyn Fn()>) {
        let id = self.id();
        let cancel = driver.interval(Duration::from_millis(ms), f);
        self.0.borrow_mut().running.push((id, cancel));
    }
}

/// The graph's driver; without one the operator ends with ERROR (a panic of its run).
fn driver(ctx: &Ctx, kind: Kind) -> Rc<dyn LocalAsyncDriver> {
    ctx.local_async_driver().unwrap_or_else(|| {
        panic!(
            "{}: the graph has no local async driver for its timers",
            kind.name()
        )
    })
}

// ---------------------------------------------------------------------------
// Private state
// ---------------------------------------------------------------------------

/// One source wave that delay holds.
#[derive(Clone, Default)]
struct DelayItem {
    invalidate: bool,
    arrays: Vec<Vec<AnyValue>>,
    complete: bool,
}

/// A time operator's private state: what is pending, and the lifetime's timers, which
/// a checkpoint does not carry.
#[derive(Clone)]
struct TimeState {
    kind: Kind,
    /// debounce and auditTime: the candidate (none or one value); bufferTime: the
    /// payloads collected in the open window.
    values: Vec<AnyValue>,
    /// delay: the queue.
    queue: VecDeque<DelayItem>,
    timers: Timers,
}

impl TimeState {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            values: Vec::new(),
            queue: VecDeque::new(),
            timers: Timers::default(),
        }
    }

    fn json(&self, path: &str) -> GraphRestoreResult<Value> {
        let list = |values: &[AnyValue], at: &str| {
            values
                .iter()
                .enumerate()
                .map(|(i, v)| value_json(v.as_ref(), &format!("{at}[{i}]")))
                .collect::<GraphRestoreResult<Vec<_>>>()
        };
        Ok(match self.kind {
            Kind::Debounce | Kind::AuditTime => {
                json!({ "candidate": list(&self.values, &format!("{path}.candidate"))? })
            }
            Kind::BufferTime => json!({ "items": list(&self.values, &format!("{path}.items"))? }),
            Kind::Delay => {
                let queue = self
                    .queue
                    .iter()
                    .enumerate()
                    .map(|(i, item)| {
                        let arrays = item
                            .arrays
                            .iter()
                            .enumerate()
                            .map(|(j, a)| list(a, &format!("{path}.queue[{i}].arrays[{j}]")))
                            .collect::<GraphRestoreResult<Vec<_>>>()?;
                        Ok(json!({
                            "invalidate": item.invalidate,
                            "arrays": arrays,
                            "complete": item.complete,
                        }))
                    })
                    .collect::<GraphRestoreResult<Vec<_>>>()?;
                json!({ "queue": queue })
            }
            Kind::Throttle | Kind::Timeout => json!({}),
        })
    }

    /// The state a restore brought back as JSON; its values are `serde_json::Value`.
    fn from_json(kind: Kind, saved: &Value) -> Self {
        let values = |v: &Value| -> Vec<AnyValue> {
            v.as_array()
                .map(|l| l.iter().map(|v| Rc::new(v.clone()) as AnyValue).collect())
                .unwrap_or_default()
        };
        let mut st = Self::new(kind);
        match kind {
            Kind::Debounce | Kind::AuditTime => st.values = values(&saved["candidate"]),
            Kind::BufferTime => st.values = values(&saved["items"]),
            Kind::Delay => {
                st.queue = saved["queue"]
                    .as_array()
                    .map(|items| {
                        items
                            .iter()
                            .map(|item| DelayItem {
                                invalidate: item["invalidate"].as_bool().unwrap_or(false),
                                arrays: item["arrays"]
                                    .as_array()
                                    .map(|a| a.iter().map(values).collect())
                                    .unwrap_or_default(),
                                complete: item["complete"].as_bool().unwrap_or(false),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
            }
            Kind::Throttle | Kind::Timeout => {}
        }
        st
    }

    /// The lifetime's state: its own, or the JSON a restore brought back.
    fn load(ctx: &Ctx, kind: Kind) -> Self {
        if let Some(st) = ctx.state_get::<TimeState>() {
            return (*st).clone();
        }
        ctx.state_get::<Value>()
            .map(|saved| Self::from_json(kind, &saved))
            .unwrap_or_else(|| Self::new(kind))
    }
}

fn register_encoder() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        register_checkpoint_json_encoder::<TimeState>(|st, path| st.json(path));
    });
}

// ---------------------------------------------------------------------------
// Shared pieces
// ---------------------------------------------------------------------------

fn data(values: &[AnyValue]) -> Wave<AnyValue> {
    values.iter().cloned().map(Message::Data).collect()
}

fn occurrences(source: &DepView<'_>) -> Vec<AnyValue> {
    source.raw_waves().iter().flatten().cloned().collect()
}

fn errored(source: &DepView<'_>) -> Option<ErrorPayload> {
    match source.terminal() {
        Some(DepTerminal::Error(e)) => Some(e.clone()),
        _ => None,
    }
}

fn completed(source: &DepView<'_>) -> bool {
    matches!(source.terminal(), Some(DepTerminal::Complete))
}

/// A restored operator's first run (its seed), whose source no longer holds a value.
fn lost_its_value(ctx: &Ctx, source: &DepView<'_>) -> bool {
    ctx.seed.is_some() && !source.has()
}

/// Sends the candidate, if there is one, and forgets it: a debounce's quiet interval or
/// an auditTime's window has ended.
fn send_candidate(out: &DeferredCtx) {
    let Some(st) = out.state_get::<TimeState>() else {
        return;
    };
    if st.values.is_empty() {
        return;
    }
    let mut st = (*st).clone();
    let candidate = std::mem::take(&mut st.values);
    out.state_set(st);
    out.down(data(&candidate));
}

/// debounce's quiet interval, started again in full.
fn wait(ctx: &Ctx, st: &TimeState, ms: u64) {
    st.timers.stop_all();
    let out = ctx.defer();
    st.timers.start(&driver(ctx, Kind::Debounce), ms, move || {
        send_candidate(&out)
    });
}

/// auditTime's window.
fn open_window(ctx: &Ctx, st: &TimeState, ms: u64) {
    let out = ctx.defer();
    st.timers.start(&driver(ctx, Kind::AuditTime), ms, move || {
        send_candidate(&out)
    });
}

/// delay's timer for one queued item: its firing sends the head of the queue, whichever
/// timer it is, so source order does not rest on which of two timers due together
/// fires first. The item's INVALIDATE goes first, then its arrays as they came, then
/// its COMPLETE as an array of its own, each a wave.
fn later(ctx: &Ctx, st: &TimeState, ms: u64) {
    let out = ctx.defer();
    st.timers.start(&driver(ctx, Kind::Delay), ms, move || {
        let Some(st) = out.state_get::<TimeState>() else {
            return;
        };
        let mut st = (*st).clone();
        let Some(item) = st.queue.pop_front() else {
            return;
        };
        out.state_set(st);
        if item.invalidate {
            out.down(vec![Message::Invalidate]);
        }
        for values in &item.arrays {
            out.down(data(values));
        }
        if item.complete {
            out.down(vec![Message::Complete]);
        }
    });
}

/// bufferTime's windows, one after another from the activation: the end of one sends
/// the payloads collected in it, if any, as one DATA.
fn windows<S: Clone + 'static>(ctx: &Ctx, st: &TimeState, ms: u64) {
    let out = ctx.defer();
    st.timers.every(
        &driver(ctx, Kind::BufferTime),
        ms,
        Rc::new(move || {
            let Some(st) = out.state_get::<TimeState>() else {
                return;
            };
            if st.values.is_empty() {
                return;
            }
            let mut st = (*st).clone();
            let items = std::mem::take(&mut st.values);
            out.state_set(st);
            out.down(vec![Message::Data(Rc::new(typed::<S>(&items)))]);
        }),
    );
}

/// timeout's deadline, started again in full.
fn watch(ctx: &Ctx, st: &TimeState, ms: u64) {
    st.timers.stop_all();
    let out = ctx.defer();
    st.timers.start(&driver(ctx, Kind::Timeout), ms, move || {
        out.down(vec![Message::error("timeout")]);
    });
}

/// The collected payloads as the window's list. A payload that is not an `S` is one a
/// restore brought back as JSON for an operator over another type, and is left out.
fn typed<S: Clone + 'static>(items: &[AnyValue]) -> Vec<S> {
    items
        .iter()
        .filter_map(|v| v.as_ref().downcast_ref::<S>().cloned())
        .collect()
}

/// The setup of each lifetime: its timers, the state a restore brought back made the
/// lifetime's own, and the timers a restored operator starts again in full.
fn setup<S: Clone + 'static>(kind: Kind, ms: u64) -> impl Fn(&Ctx) -> Option<Cleanup> {
    move |ctx| {
        let mut st = TimeState::load(ctx, kind);
        st.timers = Timers::default();
        ctx.state_set(st.clone());
        match kind {
            Kind::Debounce if !st.values.is_empty() => wait(ctx, &st, ms),
            Kind::AuditTime if !st.values.is_empty() => open_window(ctx, &st, ms),
            Kind::Delay => {
                for _ in &st.queue {
                    later(ctx, &st, ms);
                }
            }
            Kind::BufferTime => windows::<S>(ctx, &st, ms),
            Kind::Timeout => watch(ctx, &st, ms),
            _ => {}
        }
        let timers = st.timers;
        cleanup(move |_| timers.stop_all())
    }
}

fn time_operator<S: Clone + 'static, T: 'static>(
    kind: Kind,
    ms: u64,
    body: impl Fn(&Ctx, TimeState) + 'static,
) -> Operator<T> {
    assert!(ms > 0, "{}: ms is a positive integer", kind.name());
    register_encoder();
    Operator::fixed(
        kind.name(),
        1,
        NodeOpts {
            complete: Policy::Manual,
            error: Policy::Manual,
            invalidate: Policy::Manual,
            ..NodeOpts::default()
        }
        .with_setup(setup::<S>(kind, ms)),
        move |ctx| body(ctx, TimeState::load(ctx, kind)),
    )
    .with_recipe(kind.name(), Some(json!({ "ms": ms })))
}

// ---------------------------------------------------------------------------
// The operators
// ---------------------------------------------------------------------------

/// debounce (contract O-debounce@1): sends the latest DATA once a full quiet interval of
/// `ms` has passed since the last occurrence. The source's COMPLETE sends a pending
/// candidate at once, in the terminal's array; its ERROR discards it; its INVALIDATE
/// retracts the output and drops the candidate and its timer.
///
/// # Panics
///
/// Panics when `ms` is 0: it is a positive integer.
#[must_use]
pub fn debounce<S: Clone + 'static>(ms: u64) -> Operator<S> {
    time_operator::<S, S>(Kind::Debounce, ms, move |ctx, mut st| {
        let source = ctx.dep(0);
        if source.invalidated() || lost_its_value(ctx, &source) {
            st.values.clear();
            st.timers.stop_all();
        }
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(e) = errored(&source) {
            st.values.clear();
            ctx.state_set(st);
            ctx.down(vec![Message::Error(e)]);
            return;
        }
        let values = occurrences(&source);
        if let Some(last) = values.last() {
            st.values = vec![last.clone()];
        }
        if completed(&source) {
            let mut out = data(&std::mem::take(&mut st.values));
            out.push(Message::Complete);
            ctx.state_set(st);
            ctx.down(out);
            return;
        }
        ctx.state_set(st.clone());
        if !values.is_empty() {
            wait(ctx, &st, ms);
        }
    })
}

/// throttle (contract O-throttle@1): sends a DATA and then drops DATA for `ms`; there is
/// no trailing emission. A source INVALIDATE retracts the output and keeps the running
/// suppression; nothing is pending, so a restored throttle admits the next occurrence.
///
/// # Panics
///
/// Panics when `ms` is 0: it is a positive integer.
#[must_use]
pub fn throttle<S: Clone + 'static>(ms: u64) -> Operator<S> {
    time_operator::<S, S>(Kind::Throttle, ms, move |ctx, st| {
        let source = ctx.dep(0);
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(e) = errored(&source) {
            ctx.down(vec![Message::Error(e)]);
            return;
        }
        let values = occurrences(&source);
        if let Some(first) = values.first() {
            if st.timers.running() == 0 {
                let driver = driver(ctx, Kind::Throttle);
                ctx.down(vec![Message::Data(first.clone())]);
                st.timers.start(&driver, ms, || {});
            }
        }
        if completed(&source) {
            ctx.down(vec![Message::Complete]);
        }
    })
}

/// auditTime (contract O-auditTime@1): an input opens a fixed window of `ms`, and the
/// latest candidate is sent at that window's deadline; later inputs in the window do
/// not move it. The source's COMPLETE sends a pending candidate at once, in the
/// terminal's array; its ERROR discards it; its INVALIDATE retracts the output, drops
/// the candidate and keeps the window's end. There is no generic audit.
///
/// # Panics
///
/// Panics when `ms` is 0: it is a positive integer.
#[must_use]
pub fn audit_time<S: Clone + 'static>(ms: u64) -> Operator<S> {
    time_operator::<S, S>(Kind::AuditTime, ms, move |ctx, mut st| {
        let source = ctx.dep(0);
        if source.invalidated() || lost_its_value(ctx, &source) {
            st.values.clear();
        }
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(e) = errored(&source) {
            st.values.clear();
            ctx.state_set(st);
            ctx.down(vec![Message::Error(e)]);
            return;
        }
        let values = occurrences(&source);
        if let Some(last) = values.last() {
            st.values = vec![last.clone()];
        }
        if completed(&source) {
            let mut out = data(&std::mem::take(&mut st.values));
            out.push(Message::Complete);
            ctx.state_set(st);
            ctx.down(out);
            return;
        }
        ctx.state_set(st.clone());
        if !values.is_empty() && st.timers.running() == 0 {
            open_window(ctx, &st, ms);
        }
    })
}

/// delay (contract O-delay@1): sends its source's DATA, in the arrays they came in, and
/// its INVALIDATE and normal COMPLETE `ms` later, in source order. A source ERROR ends
/// delay at once and what is queued is not sent.
///
/// # Panics
///
/// Panics when `ms` is 0: it is a positive integer.
#[must_use]
pub fn delay<S: Clone + 'static>(ms: u64) -> Operator<S> {
    time_operator::<S, S>(Kind::Delay, ms, move |ctx, mut st| {
        let source = ctx.dep(0);
        if let Some(e) = errored(&source) {
            st.timers.stop_all();
            st.queue.clear();
            ctx.state_set(st);
            ctx.down(vec![Message::Error(e)]);
            return;
        }
        let item = DelayItem {
            invalidate: source.invalidated(),
            arrays: source
                .raw_waves()
                .iter()
                .filter(|values| !values.is_empty())
                .cloned()
                .collect(),
            complete: completed(&source),
        };
        if !item.invalidate && item.arrays.is_empty() && !item.complete {
            return;
        }
        st.queue.push_back(item);
        ctx.state_set(st.clone());
        later(ctx, &st, ms);
    })
}

/// bufferTime (contract O-bufferTime@1): collects the source's DATA payloads in fixed
/// windows of `ms` that start at activation and sends each window's payloads as one
/// DATA; an empty window sends nothing. The source's COMPLETE sends a nonempty tail in
/// the terminal's array; its INVALIDATE retracts the output and keeps the collected
/// payloads and the window's end.
///
/// # Panics
///
/// Panics when `ms` is 0: it is a positive integer.
#[must_use]
pub fn buffer_time<S: Clone + 'static>(ms: u64) -> Operator<Vec<S>> {
    buffer_time_as::<S, Vec<S>>(ms)
}

/// bufferTime over JSON values, as the default restore registry rebuilds it: an
/// operator of `serde_json::Value`s whose windows are `Vec<serde_json::Value>`.
pub(crate) fn buffer_time_restored(ms: u64) -> Operator<Value> {
    buffer_time_as::<Value, Value>(ms)
}

fn buffer_time_as<S: Clone + 'static, T: 'static>(ms: u64) -> Operator<T> {
    time_operator::<S, T>(Kind::BufferTime, ms, move |ctx, mut st| {
        let source = ctx.dep(0);
        st.values.extend(occurrences(&source));
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(e) = errored(&source) {
            st.values.clear();
            ctx.state_set(st);
            ctx.down(vec![Message::Error(e)]);
            return;
        }
        if completed(&source) {
            let items = std::mem::take(&mut st.values);
            ctx.state_set(st);
            let mut out = Vec::new();
            if !items.is_empty() {
                out.push(Message::Data(Rc::new(typed::<S>(&items)) as AnyValue));
            }
            out.push(Message::Complete);
            ctx.down(out);
            return;
        }
        ctx.state_set(st);
    })
}

/// timeout (contract O-timeout@1): sends its source's arrays as they came and ends with
/// an ERROR whose payload is "timeout" when the source stays silent for `ms`, measured
/// from activation and from each DATA, an activation snapshot included. Only DATA
/// resets it; a source INVALIDATE retracts the output and keeps the running deadline.
/// Recovery from the ERROR is catchError's or retry's.
///
/// # Panics
///
/// Panics when `ms` is 0: it is a positive integer.
#[must_use]
pub fn timeout<S: Clone + 'static>(ms: u64) -> Operator<S> {
    time_operator::<S, S>(Kind::Timeout, ms, move |ctx, st| {
        let source = ctx.dep(0);
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(e) = errored(&source) {
            ctx.down(vec![Message::Error(e)]);
            return;
        }
        let mut any = false;
        for values in source.raw_waves() {
            if !values.is_empty() {
                any = true;
                ctx.down(data(values));
            }
        }
        if any {
            watch(ctx, &st, ms);
        }
        if completed(&source) {
            ctx.down(vec![Message::Complete]);
        }
    })
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;
    use std::time::Duration;

    use serde_json::{json, Value};

    use super::{audit_time, buffer_time, debounce, delay, throttle, timeout};
    use crate::async_driver::{DriverCancel, LocalAsyncDriver};
    use crate::checkpoint::{default_restore_registry, restore_graph, RestoreGraphOptions};
    use crate::environment::EnvironmentDrivers;
    use crate::graph::{Graph, GraphNodeOpts, GraphOptions};
    use crate::protocol::{AnyValue, Message};

    type Sleeper = (Rc<Cell<bool>>, Option<Box<dyn FnOnce()>>);

    /// A driver whose one-shot timers fire only when the test says so.
    #[derive(Default)]
    struct Timers {
        sleepers: RefCell<Vec<Sleeper>>,
    }

    impl Timers {
        fn fire(&self) {
            let sleepers = std::mem::take(&mut *self.sleepers.borrow_mut());
            for (active, f) in sleepers {
                if active.get() {
                    if let Some(f) = f {
                        f();
                    }
                }
            }
        }
    }

    impl LocalAsyncDriver for Timers {
        fn sleep(&self, _: Duration, callback: Box<dyn FnOnce()>) -> DriverCancel {
            let active = Rc::new(Cell::new(true));
            self.sleepers
                .borrow_mut()
                .push((active.clone(), Some(callback)));
            Box::new(move || active.set(false))
        }

        fn interval(&self, _: Duration, _: Rc<dyn Fn()>) -> DriverCancel {
            Box::new(|| {})
        }

        fn spawn_local(
            &self,
            _: std::pin::Pin<Box<dyn std::future::Future<Output = ()>>>,
        ) -> DriverCancel {
            Box::new(|| {})
        }
    }

    fn graph_on(timers: &Rc<Timers>) -> Graph {
        Graph::new(GraphOptions {
            environment: EnvironmentDrivers::new().with_local_async(timers.clone()),
            ..GraphOptions::default()
        })
    }

    fn data_of(seen: &Rc<RefCell<Vec<Value>>>) -> impl Fn(&[Message<AnyValue>]) {
        let seen = seen.clone();
        move |msgs| {
            for m in msgs {
                if let Message::Data(v) = m {
                    if let Some(v) = v.downcast_ref::<Value>() {
                        seen.borrow_mut().push(v.clone());
                    }
                }
            }
        }
    }

    #[test]
    fn ms_is_a_positive_integer_and_zero_is_refused_when_built() {
        // O-debounce .. O-timeout: ms is a positive integer.
        let refused = |f: &dyn Fn()| catch_unwind(AssertUnwindSafe(f)).is_err();
        assert!(refused(&|| drop(debounce::<i32>(0))));
        assert!(refused(&|| drop(throttle::<i32>(0))));
        assert!(refused(&|| drop(audit_time::<i32>(0))));
        assert!(refused(&|| drop(delay::<i32>(0))));
        assert!(refused(&|| drop(buffer_time::<i32>(0))));
        assert!(refused(&|| drop(timeout::<i32>(0))));
        assert!(!refused(&|| drop(debounce::<i32>(1))));
    }

    #[test]
    fn a_debounce_candidate_is_json_private_state_and_restores_from_the_default_registry() {
        // O-debounce recovery, graphrefly-rs:D19 (3): the candidate is JSON private
        // state; the built-in recipe { ms } restores it with a full quiet interval.
        let timers = Rc::new(Timers::default());
        let g = graph_on(&timers);
        let s = g.state_empty_opts::<Value>(GraphNodeOpts::named("s"));
        let d = g.init_node(
            debounce::<Value>(10),
            vec![s.erased()],
            GraphNodeOpts::named("d"),
        );
        let _sub = d.subscribe(|_| {});
        s.set(json!(1));
        let checkpoint = g.checkpoint().expect("capture");
        let saved = checkpoint
            .nodes
            .iter()
            .find(|n| n.id == "d")
            .expect("d is saved");
        assert_eq!(saved.private_state, Some(json!({ "candidate": [1] })));

        let restored_timers = Rc::new(Timers::default());
        let mut options = RestoreGraphOptions::new(default_restore_registry());
        options.graph.environment =
            EnvironmentDrivers::new().with_local_async(restored_timers.clone());
        let restored = restore_graph(checkpoint, options).expect("restore");
        let seen = Rc::new(RefCell::new(Vec::new()));
        let _sub = restored
            .find("d")
            .expect("d")
            .as_node::<Value>()
            .subscribe(data_of(&seen));
        assert!(
            seen.borrow().is_empty(),
            "the candidate waits a full interval"
        );
        restored_timers.fire();
        assert_eq!(*seen.borrow(), vec![json!(1)]);
    }

    #[test]
    fn a_delay_queue_keeps_its_arrays_invalidate_and_complete_as_json() {
        // O-delay recovery: the queue, with its INVALIDATE and COMPLETE, is private state.
        let timers = Rc::new(Timers::default());
        let g = graph_on(&timers);
        let s = g.state_opts::<Value>(json!(0), GraphNodeOpts::named("s"));
        let d = g.init_node(
            delay::<Value>(5),
            vec![s.erased()],
            GraphNodeOpts::named("d"),
        );
        let _sub = d.subscribe(|_| {});
        s.invalidate();
        s.set(json!(2));
        s.complete();
        let checkpoint = g.checkpoint().expect("capture");
        let saved = checkpoint.nodes.iter().find(|n| n.id == "d").expect("d");
        assert_eq!(
            saved.private_state,
            Some(json!({ "queue": [
                { "invalidate": false, "arrays": [[0]], "complete": false },
                { "invalidate": true, "arrays": [], "complete": false },
                { "invalidate": false, "arrays": [[2]], "complete": false },
                { "invalidate": false, "arrays": [], "complete": true },
            ] }))
        );
    }
}
