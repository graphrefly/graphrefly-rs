//! Runs the root's canonical operator traces on this package and keeps the
//! package's report of them (graphrefly:D813, graphrefly-rs:D13).
//!
//! Written from the root `operators/README.md`, section "Running the traces in a
//! package", alone. The traces are read from the sibling root checkout at the
//! pinned commit through `git show`, so the checkout's own branch does not matter;
//! without it the test fails (it fails closed). Set `GRAPHREFLY_ROOT` to use another
//! checkout.
//!
//! ```sh
//! # compare the results with the committed report
//! cargo test -p graphrefly-rs --test operator_traces
//! # write the report again
//! GRAPHREFLY_RS_TRACE_REPORT=write cargo test -p graphrefly-rs --test operator_traces
//! ```
//!
//! Every value of a trace is a `serde_json::Value`. The runner owns the clock: a
//! [`ManualClock`] given to each graph as its local async driver, moved only by an
//! `advance` step. A restore gives the restored graph a new clock at the same time,
//! so the captured graph's timers never fire again.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::Command;
use std::rc::{Rc, Weak};
use std::time::Duration;

use graphrefly::checkpoint::{
    restore_graph, restore_registry, restored_opts, GraphRestoreDescriptor, GraphRestoreEntry,
    GraphRestoreError, RestoreDefineCtx, RestoreGraphOptions, RestoreNodeDefinition,
    RestoreNodeKind, StateRestoreDescriptor,
};
use graphrefly::combinators::{
    buffer, buffer_count, concat, concat_of, race, sample, take_until, with_latest_from, zip,
};
use graphrefly::environment::EnvironmentDrivers;
use graphrefly::higher_order::{
    concat_map, exhaust_map, merge_map, merge_map_with_options, switch_map, MergeMapOptions,
};
use graphrefly::modules::restart::OwnerRestoreDescriptor;
use graphrefly::time::{audit_time, buffer_time, debounce, delay, throttle, timeout};
use graphrefly::{
    catch_error, latest_async, pause, repeat, retry, AbortSignal, RepeatOpts, RestartRetry,
    RetryOpts,
};
use graphrefly::{
    distinct_until_changed, filter, first, graph_opts, last, map, merge, pairwise, reduce, scan,
    skip, take, take_while, tap, valve, AnyValue, Core, DriverCancel, ErrorPayload, Graph,
    GraphNodeOpts, GraphOptions, LocalAsyncDriver, Message, Node, Operator, ReplaceOpts,
    RestoreFactoryMeta, Values,
};
use serde_json::{json, Value};

/// The root commit whose traces this report reads (graphrefly-rs:D13).
const ROOT_PIN: &str = "74a0239ed1cb936fbfd22c9f55e0667e287f0606";
const REPORT_PATH: &str = "qualification/operator-traces/report.json";
const REPORT_FORMAT: &str = "graphrefly-rs/operator-trace-report@1";

/// The contracts' operators this package ships in the contract's shape: the runner
/// builds a trace's node of one of these from its `op` and `args`.
const SHIPPED: &[&str] = &[
    "derived",
    "map",
    "filter",
    "tap",
    "scan",
    "reduce",
    "distinctUntilChanged",
    "pairwise",
    "take",
    "skip",
    "takeWhile",
    "first",
    "last",
    "merge",
    "withLatestFrom",
    "zip",
    "concat",
    "race",
    "sample",
    "takeUntil",
    "buffer",
    "bufferCount",
    "switchMap",
    "mergeMap",
    "concatMap",
    "exhaustMap",
    "debounce",
    "throttle",
    "auditTime",
    "delay",
    "bufferTime",
    "timeout",
    "valve",
    "pause",
    "catchError",
    "retry",
    "repeat",
    "latestAsync",
];

/// Operators of this package that have a contract's name and are not the
/// contract's.
const NOT_THE_CONTRACTS: &[(&str, &str)] = &[];

/// The helper kinds that shape a trace's input and are not operators.
const HELPERS: &[&str] = &["arrays", "empty", "once"];

// ---------------------------------------------------------------------------
// The runner's clock
// ---------------------------------------------------------------------------

enum TimerFn {
    Once(Option<Box<dyn FnOnce()>>),
    Every(Rc<dyn Fn()>, u64),
}

struct Timer {
    id: u64,
    due: u64,
    f: TimerFn,
}

#[derive(Default)]
struct ClockInner {
    now: Cell<u64>,
    next_id: Cell<u64>,
    timers: RefCell<Vec<Timer>>,
    /// The jobs' spawned work, by id in the order spawned, and the ids cancelled.
    spawned: RefCell<Vec<(u64, SpawnedFuture)>>,
    cancelled: RefCell<Vec<u64>>,
}

/// A clock no time passes on but by [`ManualClock::advance`]. Timers due at the same
/// instant fire in the order they were started.
#[derive(Clone, Default)]
struct ManualClock(Rc<ClockInner>);

impl ManualClock {
    fn at(now: u64) -> Self {
        let clock = Self::default();
        clock.0.now.set(now);
        clock
    }

    fn now(&self) -> u64 {
        self.0.now.get()
    }

    fn start(&self, delay: u64, f: TimerFn) -> DriverCancel {
        let id = self.0.next_id.get();
        self.0.next_id.set(id + 1);
        let due = self.now() + delay;
        self.0.timers.borrow_mut().push(Timer { id, due, f });
        let weak: Weak<ClockInner> = Rc::downgrade(&self.0);
        Box::new(move || {
            if let Some(inner) = weak.upgrade() {
                inner.timers.borrow_mut().retain(|t| t.id != id);
            }
        })
    }

    /// Moves the clock forward by `ms`, firing each timer when the clock reaches its
    /// due time; a periodic timer is due again a period after its firing.
    fn advance(&self, ms: u64) {
        let target = self.now() + ms;
        loop {
            let next = {
                let timers = self.0.timers.borrow();
                timers
                    .iter()
                    .filter(|t| t.due <= target)
                    .min_by_key(|t| (t.due, t.id))
                    .map(|t| t.id)
            };
            let Some(id) = next else { break };
            let timer = {
                let mut timers = self.0.timers.borrow_mut();
                let at = timers.iter().position(|t| t.id == id).expect("timer");
                timers.remove(at)
            };
            self.0.now.set(timer.due);
            match timer.f {
                TimerFn::Once(mut f) => {
                    if let Some(f) = f.take() {
                        f();
                    }
                }
                TimerFn::Every(f, period) => {
                    self.0.timers.borrow_mut().push(Timer {
                        id: timer.id,
                        due: timer.due + period,
                        f: TimerFn::Every(f.clone(), period),
                    });
                    f();
                }
            }
        }
        self.0.now.set(target);
    }
}

impl LocalAsyncDriver for ManualClock {
    fn sleep(&self, duration: Duration, callback: Box<dyn FnOnce()>) -> DriverCancel {
        self.start(duration.as_millis() as u64, TimerFn::Once(Some(callback)))
    }

    fn interval(&self, period: Duration, callback: Rc<dyn Fn()>) -> DriverCancel {
        let period = period.as_millis() as u64;
        self.start(period, TimerFn::Every(callback, period))
    }

    /// A job's work (a latestAsync's future): kept in the order it was spawned and
    /// polled only by [`ManualClock::run_jobs`], after a step's request returned.
    fn spawn_local(&self, fut: SpawnedFuture) -> DriverCancel {
        let id = self.0.next_id.get();
        self.0.next_id.set(id + 1);
        self.0.spawned.borrow_mut().push((id, fut));
        let weak: Weak<ClockInner> = Rc::downgrade(&self.0);
        Box::new(move || {
            if let Some(inner) = weak.upgrade() {
                inner.spawned.borrow_mut().retain(|(j, _)| *j != id);
                inner.cancelled.borrow_mut().push(id);
            }
        })
    }
}

type SpawnedFuture = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'static>>;

impl ManualClock {
    /// Polls the spawned work, in the order it was spawned, until a pass finishes none:
    /// what a settled job gives reaches the graph within the step, as a wave of its
    /// own. Returns whether any finished.
    fn run_jobs(&self) -> bool {
        let mut any = false;
        loop {
            let ids: Vec<u64> = self.0.spawned.borrow().iter().map(|(id, _)| *id).collect();
            let mut finished = false;
            for id in ids {
                let taken = {
                    let mut spawned = self.0.spawned.borrow_mut();
                    let at = spawned.iter().position(|(j, _)| *j == id);
                    at.map(|at| spawned.remove(at))
                };
                let Some((id, mut fut)) = taken else { continue };
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                if std::future::Future::poll(fut.as_mut(), &mut cx).is_ready() {
                    finished = true;
                } else if !self.0.cancelled.borrow().contains(&id) {
                    let mut spawned = self.0.spawned.borrow_mut();
                    let at = spawned.partition_point(|(j, _)| *j < id);
                    spawned.insert(at, (id, fut));
                }
            }
            if !finished {
                return any;
            }
            any = true;
        }
    }
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

fn any_to_json(value: &AnyValue) -> Value {
    if let Some(v) = value.downcast_ref::<Value>() {
        return v.clone();
    }
    if let Some(v) = value.downcast_ref::<Vec<Value>>() {
        return Value::Array(v.clone());
    }
    if let Some((a, b)) = value.downcast_ref::<(Value, Value)>() {
        return json!([a, b]);
    }
    if let Some(v) = value.downcast_ref::<u64>() {
        return json!(v);
    }
    if let Some(v) = value.downcast_ref::<String>() {
        return json!(v);
    }
    json!("<a value the runner cannot read>")
}

fn messages_to_json(msgs: &[Message<AnyValue>]) -> Value {
    Value::Array(
        msgs.iter()
            .map(|m| match m {
                Message::Start => json!(["START"]),
                Message::Pending => json!(["PENDING"]),
                Message::Data(v) => json!(["DATA", any_to_json(v)]),
                Message::Resolved => json!(["RESOLVED"]),
                Message::Invalidate => json!(["INVALIDATE"]),
                Message::Complete => json!(["COMPLETE"]),
                Message::Error(ErrorPayload::Json(e)) => json!(["ERROR", e]),
                Message::Error(ErrorPayload::Bytes(_)) => {
                    panic!("an ERROR of a trace carries JSON, not bytes")
                }
            })
            .collect(),
    )
}

fn number(v: &Value) -> Option<f64> {
    v.as_f64()
}

fn double(v: &Value) -> Value {
    if let Some(i) = v.as_i64() {
        json!(i * 2)
    } else {
        json!(number(v).expect("double: a number") * 2.0)
    }
}

fn add(a: &Value, b: &Value) -> Value {
    match (a.as_i64(), b.as_i64()) {
        (Some(x), Some(y)) => json!(x + y),
        _ => json!(number(a).expect("sum: a number") + number(b).expect("sum: a number")),
    }
}

fn less_or_equal(a: &Value, b: &Value) -> bool {
    number(a).expect("atMost: a number") <= number(b).expect("atMost: a number")
}

// ---------------------------------------------------------------------------
// A run
// ---------------------------------------------------------------------------

/// Why a trace was not passed: the README's three reasons for a trace not run, or a
/// fail of one of the runner's categories.
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Pass,
    NotRun(&'static str, String),
    Fail(&'static str, Option<usize>, String),
}

const NOT_SHIPPED: &str = "the package does not ship an operator of the trace";
const CANNOT_CARRY: &str = "the package's language cannot carry a value of the trace";

/// What a trace's callbacks reach while they run: the current graph, so that a
/// restored graph's callbacks write and follow its own nodes.
struct Env {
    graph: RefCell<Option<Graph>>,
    /// The jobs latestAsync's `job` started, in order (README "Running the traces in a
    /// package": jobs it owns).
    jobs: RefCell<Vec<TraceJob>>,
}

/// A job the runner owns: what node started it for which input, the result a
/// `resolve` or `reject` step gives it, its signal, and the graph it was started in.
struct TraceJob {
    node: String,
    input: Value,
    result: Rc<RefCell<Option<Result<Value, ErrorPayload>>>>,
    settled: bool,
    signal: AbortSignal,
    aborts: Option<String>,
    abort_written: bool,
    graph: Graph,
}

impl Env {
    /// Starts a job of `node` for `input`: its future gives what the job is settled
    /// with.
    fn start_job(
        &self,
        node: &str,
        input: &Value,
        signal: AbortSignal,
        aborts: Option<String>,
    ) -> impl std::future::Future<Output = Result<Value, ErrorPayload>> {
        let result = Rc::new(RefCell::new(None));
        self.jobs.borrow_mut().push(TraceJob {
            node: node.to_owned(),
            input: input.clone(),
            result: result.clone(),
            settled: false,
            signal,
            aborts,
            abort_written: false,
            graph: self.graph(),
        });
        std::future::poll_fn(move |_| match result.borrow_mut().take() {
            Some(r) => std::task::Poll::Ready(r),
            None => std::task::Poll::Pending,
        })
    }

    /// Settles the oldest unsettled job `node` started for `input`.
    fn settle(&self, node: &str, input: &Value, with: Result<Value, ErrorPayload>) -> bool {
        let mut jobs = self.jobs.borrow_mut();
        let Some(job) = jobs
            .iter_mut()
            .find(|j| !j.settled && j.node == node && j.input == *input)
        else {
            return false;
        };
        job.settled = true;
        *job.result.borrow_mut() = Some(with);
        true
    }

    /// Writes each input whose job's signal was aborted to its `aborts` state, in the
    /// graph the job was started in, once.
    fn write_aborts(&self) -> bool {
        let due: Vec<(Graph, String, Value)> = self
            .jobs
            .borrow_mut()
            .iter_mut()
            .filter(|j| !j.abort_written && j.signal.is_aborted())
            .filter_map(|j| {
                j.abort_written = true;
                let id = j.aborts.clone()?;
                Some((j.graph.clone(), id, j.input.clone()))
            })
            .collect();
        for (g, id, input) in &due {
            if let Some(state) = g.find(id).and_then(|n| n.as_state::<Value>()) {
                state.set(input.clone());
            }
        }
        !due.is_empty()
    }

    fn graph(&self) -> Graph {
        self.graph.borrow().clone().expect("a graph")
    }

    fn write(&self, id: &str, value: Value) {
        let node = self
            .graph()
            .find(id)
            .unwrap_or_else(|| panic!("no node {id}"));
        node.as_state::<Value>()
            .unwrap_or_else(|| panic!("{id} is no state"))
            .set(value);
    }

    fn invalidate(&self, id: &str) {
        let node = self
            .graph()
            .find(id)
            .unwrap_or_else(|| panic!("no node {id}"));
        node.as_state::<Value>()
            .unwrap_or_else(|| panic!("{id} is no state"))
            .invalidate();
    }

    fn node(&self, id: &str) -> Node<Value> {
        self.graph()
            .find(id)
            .unwrap_or_else(|| panic!("no node {id}"))
            .as_node::<Value>()
    }
}

/// A callback's options beside its name (README "Named callbacks").
#[derive(Clone, Default)]
struct CallOpts {
    into: Option<String>,
    invalidates: Option<String>,
    returns: Option<Value>,
    throws_on: Option<Value>,
    nothing_on: Option<Value>,
}

impl CallOpts {
    fn from_args(args: &serde_json::Map<String, Value>) -> Self {
        Self {
            into: args.get("into").and_then(Value::as_str).map(str::to_owned),
            invalidates: args
                .get("invalidates")
                .and_then(Value::as_str)
                .map(str::to_owned),
            returns: args.get("returns").cloned(),
            throws_on: args.get("throwsOn").cloned(),
            nothing_on: args.get("nothingOn").cloned(),
        }
    }

    /// The part of a call before its result: a throw, then the records.
    fn enter(&self, env: &Env, given: &Value) {
        if self.throws_on.as_ref() == Some(given) {
            panic!("the trace's callback throws on {given}");
        }
        if let Some(id) = &self.into {
            env.write(id, given.clone());
        }
        if let Some(id) = &self.invalidates {
            env.invalidate(id);
        }
    }

    fn result(&self, computed: Value) -> Value {
        self.returns.clone().unwrap_or(computed)
    }

    fn predicate(&self, computed: bool) -> bool {
        match &self.returns {
            Some(Value::Bool(b)) => *b,
            Some(other) => panic!("the runner gives a predicate no {other}"),
            None => computed,
        }
    }
}

/// A trace's node of an operator, as built: what a restore and a replace build again.
#[derive(Clone)]
struct OpNode {
    /// The node's graph id, which a latestAsync's jobs are kept under.
    id: String,
    op: String,
    args: serde_json::Map<String, Value>,
}

/// One built operator: a registered operator, a derived or a helper.
enum Built {
    Operator(Operator<Value>),
    Pairs(Operator<(Value, Value)>),
    Lists(Operator<Vec<Value>>),
    Derived(Rc<DerivedFn>),
    Helper(Rc<dyn Fn(&graphrefly::Ctx)>),
}

type Sink = Rc<dyn Fn(&[Message<AnyValue>])>;
type DerivedFn = dyn Fn(&Values<'_>) -> Option<Value>;
type Unsubscribes = HashMap<(String, String), Vec<Box<dyn FnOnce()>>>;
type SubscribeFn = Rc<dyn Fn(Sink) -> Box<dyn FnOnce()>>;

fn refuse(what: String) -> Outcome {
    Outcome::Fail("refused", None, what)
}

fn arg_count(args: &serde_json::Map<String, Value>, key: &str) -> Result<usize, Outcome> {
    args.get(key)
        .and_then(Value::as_u64)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| refuse(format!("{key} is not a count")))
}

/// Builds the operator a trace's node names, over `env`. `deps` is the number of its
/// dependencies.
fn build(env: &Rc<Env>, node: &OpNode, deps: usize) -> Result<Built, Outcome> {
    let args = &node.args;
    let call = CallOpts::from_args(args);
    let f_name = |key: &str| args.get(key).and_then(Value::as_str).map(str::to_owned);
    let one = |n: usize| -> Result<(), Outcome> {
        if deps == n {
            Ok(())
        } else {
            Err(refuse(format!(
                "{} takes {n} dependencies here, the trace gives {deps}",
                node.op
            )))
        }
    };
    let predicate = [
        "filter",
        "takeWhile",
        "first",
        "last",
        "distinctUntilChanged",
    ];
    if predicate.contains(&node.op.as_str())
        && call.returns.as_ref().is_some_and(|r| !r.is_boolean())
    {
        return Err(refuse(format!(
            "{}'s Rust callback returns a bool; it cannot return {}",
            node.op,
            call.returns.as_ref().expect("returns")
        )));
    }
    // graphrefly-rs:D19 (6), D21: the trace gives the callback a result that is no
    // value, which O-common calls an error, and a typed Rust callback cannot be
    // written to return one: not run for the README's second reason.
    if call.nothing_on.is_some() && node.op != "derived" {
        return Err(Outcome::NotRun(
            CANNOT_CARRY,
            format!(
                "the trace has {}'s callback return no value, a result O-common calls an \
                 error; a Rust callback's type returns a value, so no such callback can be written",
                node.op
            ),
        ));
    }
    let e = env.clone();
    Ok(match node.op.as_str() {
        "map" => {
            one(1)?;
            match f_name("f").as_deref() {
                Some("double") => Built::Operator(map(move |v: &Value| {
                    call.enter(&e, v);
                    call.result(double(v))
                })),
                other => return Err(refuse(format!("map has no callback {other:?}"))),
            }
        }
        "tap" => {
            one(1)?;
            match f_name("f").as_deref() {
                Some("record") => Built::Operator(tap(move |v: &Value| {
                    call.enter(&e, v);
                })),
                other => return Err(refuse(format!("tap has no callback {other:?}"))),
            }
        }
        "filter" | "takeWhile" | "first" | "last" => {
            one(1)?;
            let p: Option<fn(&Value) -> bool> = match f_name("p").as_deref() {
                Some("even") => Some(|v| v.as_i64().is_some_and(|i| i % 2 == 0)),
                Some("small") => Some(|v| number(v).is_some_and(|n| n < 3.0)),
                None => None,
                Some(other) => return Err(refuse(format!("no predicate {other}"))),
            };
            let pred = p.map(|p| {
                move |v: &Value| {
                    call.enter(&e, v);
                    call.predicate(p(v))
                }
            });
            match (node.op.as_str(), pred) {
                ("filter", Some(p)) => Built::Operator(filter(p)),
                ("takeWhile", Some(p)) => Built::Operator(take_while(p)),
                ("first", Some(p)) => Built::Operator(first(Some(Box::new(p)))),
                ("last", Some(p)) => Built::Operator(last(Some(Box::new(p)))),
                ("first", None) => Built::Operator(first(None)),
                ("last", None) => Built::Operator(last(None)),
                (op, None) => return Err(refuse(format!("{op} needs p"))),
                _ => unreachable!(),
            }
        }
        "distinctUntilChanged" => {
            one(1)?;
            let eq: fn(&Value, &Value) -> bool = match f_name("equal").as_deref() {
                None => |a, b| a == b,
                Some("atMost") => |prev, cur| less_or_equal(cur, prev),
                Some("always") => |_, _| true,
                Some(other) => return Err(refuse(format!("no equality {other}"))),
            };
            let plain = !args.keys().any(|k| k != "equal") && f_name("equal").is_none();
            Built::Operator(distinct_until_changed(if plain {
                None
            } else {
                Some(Box::new(move |prev: &Value, cur: &Value| {
                    call.enter(&e, cur);
                    call.predicate(eq(prev, cur))
                }))
            }))
        }
        "scan" | "reduce" => {
            one(1)?;
            let seed = args
                .get("seed")
                .cloned()
                .ok_or_else(|| refuse(format!("{} needs a seed", node.op)))?;
            let f: fn(&Value, &Value) -> Value = match f_name("f").as_deref() {
                Some("sum") => add,
                Some("append") => |acc, v| {
                    let mut list = acc.as_array().cloned().unwrap_or_default();
                    list.push(v.clone());
                    Value::Array(list)
                },
                other => return Err(refuse(format!("no reducer {other:?}"))),
            };
            let reducer = move |acc: Value, v: &Value| {
                call.enter(&e, v);
                call.result(f(&acc, v))
            };
            if node.op == "scan" {
                Built::Operator(scan(reducer, seed))
            } else {
                Built::Operator(reduce(reducer, seed))
            }
        }
        "derived" => {
            match f_name("f").as_deref() {
                Some("tuple") => {}
                other => return Err(refuse(format!("derived has no callback {other:?}"))),
            }
            Built::Derived(Rc::new(move |values: &Values<'_>| {
                let list: Vec<Value> = (0..values.len())
                    .map(|i| {
                        values
                            .value::<Value>(i)
                            .map(|v| (*v).clone())
                            .unwrap_or(Value::Null)
                    })
                    .collect();
                if let Some(t) = &call.throws_on {
                    if list.contains(t) {
                        panic!("the trace's callback throws on {t}");
                    }
                }
                let last = list.last().cloned().unwrap_or(Value::Null);
                if let Some(id) = &call.into {
                    e.write(id, last.clone());
                }
                if call.nothing_on.as_ref() == Some(&last) {
                    return None;
                }
                Some(call.result(Value::Array(list)))
            }))
        }
        "pairwise" => {
            one(1)?;
            Built::Pairs(pairwise())
        }
        "take" | "skip" => {
            one(1)?;
            let n = arg_count(args, "n")?;
            Built::Operator(if node.op == "take" { take(n) } else { skip(n) })
        }
        "bufferCount" => {
            one(1)?;
            Built::Lists(buffer_count(arg_count(args, "n")?))
        }
        "merge" => Built::Operator(merge()),
        "race" => Built::Operator(race()),
        "zip" => Built::Lists(zip()),
        "concat" => Built::Operator(concat()),
        "withLatestFrom" => {
            if deps < 2 {
                return Err(refuse(format!(
                    "withLatestFrom takes 2 dependencies at least, the trace gives {deps}"
                )));
            }
            Built::Lists(with_latest_from())
        }
        "sample" => {
            one(2)?;
            Built::Operator(sample())
        }
        "takeUntil" => {
            one(2)?;
            Built::Operator(take_until())
        }
        "buffer" => {
            one(2)?;
            Built::Lists(buffer())
        }
        "valve" => {
            one(2)?;
            Built::Operator(valve())
        }
        "pause" => {
            one(2)?;
            Built::Operator(pause())
        }
        "catchError" => {
            one(1)?;
            if f_name("handler").as_deref() != Some("follow") {
                return Err(refuse(format!("no handler {:?}", f_name("handler"))));
            }
            // graphrefly-rs:D21: the trace gives the handler a result that is no node,
            // which O-common calls an error, and a Rust handler cannot be written to
            // return one: not run for the README's second reason.
            if args.contains_key("returnsOn") {
                return Err(Outcome::NotRun(
                    CANNOT_CARRY,
                    "the trace has the handler return what returnsOn gives, no node, a result \
                     O-common calls an error; a Rust handler's type returns a Node, so no such \
                     handler can be written"
                        .to_owned(),
                ));
            }
            let to = f_name("to").ok_or_else(|| refuse("catchError needs to".to_owned()))?;
            Built::Operator(catch_error(move |error: &ErrorPayload| -> Node<Value> {
                // The call is recorded, and then the handler throws (README).
                let ErrorPayload::Json(error) = error.clone() else {
                    panic!("an ERROR of a trace carries JSON, not bytes");
                };
                if let Some(id) = &call.into {
                    e.write(id, error.clone());
                }
                if call.throws_on.as_ref() == Some(&error) {
                    panic!("the trace's handler throws on {error}");
                }
                e.node(&to)
            }))
        }
        "latestAsync" => {
            one(1)?;
            if f_name("f").as_deref() != Some("job") {
                return Err(refuse(format!("latestAsync has no f {:?}", f_name("f"))));
            }
            let aborts = f_name("aborts");
            let job_node = node.id.clone();
            Built::Operator(latest_async(move |v: &Value, signal: AbortSignal| {
                // throwsOn throws in place of starting a job; into records the input.
                call.enter(&e, v);
                e.start_job(&job_node, v, signal, aborts.clone())
            }))
        }
        "switchMap" | "mergeMap" | "concatMap" | "exhaustMap" => {
            one(1)?;
            match f_name("project").as_deref() {
                Some("follow") => {}
                other => return Err(refuse(format!("no project {other:?}"))),
            }
            // graphrefly-rs:D21: the trace gives the project a result that is no node,
            // which O-common calls an error, and a Rust project cannot be written to
            // return one: not run for the README's second reason.
            if args.contains_key("returnsOn") {
                return Err(Outcome::NotRun(
                    CANNOT_CARRY,
                    "the trace has the project return what returnsOn gives, no node, a result \
                     O-common calls an error; a Rust project's type returns a Node, so no such \
                     project can be written"
                        .to_owned(),
                ));
            }
            let project = move |v: &Value| -> Node<Value> {
                call.enter(&e, v);
                let id = v
                    .as_str()
                    .unwrap_or_else(|| panic!("follow: {v} names no node"));
                e.node(id)
            };
            Built::Operator(match node.op.as_str() {
                "switchMap" => switch_map(project),
                "concatMap" => concat_map(project),
                "exhaustMap" => exhaust_map(project),
                _ => match args.get("capacity") {
                    None => merge_map(project),
                    Some(_) => merge_map_with_options(
                        project,
                        MergeMapOptions {
                            capacity: Some(arg_count(args, "capacity")?),
                        },
                    ),
                },
            })
        }
        "debounce" | "throttle" | "auditTime" | "delay" | "timeout" => {
            one(1)?;
            let ms = arg_count(args, "ms")? as u64;
            Built::Operator(match node.op.as_str() {
                "debounce" => debounce(ms),
                "throttle" => throttle(ms),
                "auditTime" => audit_time(ms),
                "timeout" => timeout(ms),
                _ => delay(ms),
            })
        }
        "bufferTime" => {
            one(1)?;
            Built::Lists(buffer_time(arg_count(args, "ms")? as u64))
        }
        "arrays" => {
            one(1)?;
            Built::Helper(Rc::new(|ctx: &graphrefly::Ctx| {
                for value in ctx.dep(0).values::<Value>() {
                    for element in value.as_array().cloned().unwrap_or_default() {
                        let array: Vec<Message<AnyValue>> = match &element {
                            Value::Array(items) => items
                                .iter()
                                .map(|v| Message::Data(Rc::new(v.clone()) as AnyValue))
                                .collect(),
                            Value::String(s) if s == "INVALIDATE" => vec![Message::Invalidate],
                            Value::String(s) if s == "COMPLETE" => vec![Message::Complete],
                            Value::Object(o) if o.contains_key("error") => {
                                vec![Message::error(o["error"].clone())]
                            }
                            other => panic!("arrays: no element {other}"),
                        };
                        ctx.down(array);
                    }
                }
            }))
        }
        "empty" => {
            one(0)?;
            Built::Helper(Rc::new(|ctx: &graphrefly::Ctx| {
                ctx.down(vec![Message::Complete]);
            }))
        }
        "once" => {
            one(0)?;
            let value = args
                .get("value")
                .cloned()
                .ok_or_else(|| refuse("once needs a value".to_owned()))?;
            Built::Helper(Rc::new(move |ctx: &graphrefly::Ctx| {
                ctx.down(vec![Message::Data(Rc::new(value.clone()) as AnyValue)]);
            }))
        }
        other => {
            return Err(Outcome::NotRun(
                NOT_SHIPPED,
                format!("{other} is not shipped"),
            ))
        }
    })
}

/// The keys each operator's args may hold (README "What each node takes").
fn allowed_args(op: &str) -> Option<&'static [&'static str]> {
    Some(match op {
        "map" | "tap" | "derived" => &[
            "f",
            "into",
            "invalidates",
            "returns",
            "throwsOn",
            "nothingOn",
        ],
        "filter" | "takeWhile" | "first" | "last" => &[
            "p",
            "into",
            "invalidates",
            "returns",
            "throwsOn",
            "nothingOn",
        ],
        "distinctUntilChanged" => &[
            "equal",
            "into",
            "invalidates",
            "returns",
            "throwsOn",
            "nothingOn",
        ],
        "scan" | "reduce" => &[
            "f",
            "seed",
            "into",
            "invalidates",
            "returns",
            "throwsOn",
            "nothingOn",
        ],
        "take" | "skip" | "bufferCount" => &["n"],
        "switchMap" | "concatMap" | "exhaustMap" => &["project", "into", "throwsOn", "returnsOn"],
        "mergeMap" => &["project", "capacity", "into", "throwsOn", "returnsOn"],
        "debounce" | "throttle" | "auditTime" | "delay" | "bufferTime" | "timeout" => &["ms"],
        "once" => &["value"],
        "catchError" => &["handler", "to", "into", "throwsOn", "returnsOn"],
        "latestAsync" => &["f", "into", "aborts", "throwsOn"],
        "retry" => &["of", "maxAttempts", "initialMs", "factor", "maxMs"],
        "repeat" => &["of", "rounds", "retry"],
        "pairwise" | "sample" | "takeUntil" | "buffer" | "valve" | "pause" | "withLatestFrom"
        | "merge" | "zip" | "concat" | "race" | "arrays" | "empty" => &[],
        _ => return None,
    })
}

/// The retry policy a retry's args, or a repeat's `retry`, give.
fn policy_of(args: &Value) -> Result<RestartRetry, Outcome> {
    let number = |key: &str, default: f64| match args.get(key) {
        None => Ok(default),
        Some(v) => v
            .as_f64()
            .ok_or_else(|| refuse(format!("{key} is not a number"))),
    };
    Ok(RestartRetry {
        max_attempts: match args.get("maxAttempts") {
            None => 1,
            Some(v) => v
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| refuse("maxAttempts is not a count".to_owned()))?,
        },
        initial_ms: number("initialMs", 0.0)?,
        factor: number("factor", 1.0)?,
        max_ms: args
            .get("maxMs")
            .map(|_| number("maxMs", 0.0))
            .transpose()?,
    })
}

/// A retry's or a repeat's `of`, checked as a node is (README): it holds `op` and
/// `args` only, its operator is one of the set that builds one node, and its args are
/// that operator's.
fn check_inner(op: &str, args: &serde_json::Map<String, Value>) -> Result<(), Outcome> {
    let of = args
        .get("of")
        .and_then(Value::as_object)
        .ok_or_else(|| refuse(format!("{op} needs of")))?;
    if let Some(key) = of.keys().find(|k| !["op", "args"].contains(&k.as_str())) {
        return Err(refuse(format!("{op}'s of holds {key}")));
    }
    let inner = of
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| refuse(format!("{op}'s of has no op")))?;
    if HELPERS.contains(&inner) || matches!(inner, "retry" | "repeat") {
        return Err(refuse(format!(
            "{op}'s of is {inner}, which builds no one node"
        )));
    }
    if !SHIPPED.contains(&inner) {
        return Err(Outcome::NotRun(
            NOT_SHIPPED,
            format!("{inner} is not shipped"),
        ));
    }
    let allowed = allowed_args(inner).unwrap_or(&[]);
    let inner_args = of.get("args").and_then(Value::as_object);
    for key in inner_args.into_iter().flat_map(|a| a.keys()) {
        if !allowed.contains(&key.as_str()) {
            return Err(refuse(format!("{inner} takes no option {key}")));
        }
    }
    if let Some(policy) = args.get("retry") {
        let keys = ["maxAttempts", "initialMs", "factor", "maxMs"];
        match policy.as_object() {
            Some(p) if p.keys().all(|k| keys.contains(&k.as_str())) => {}
            _ => return Err(refuse(format!("{op}'s retry is no policy: {policy}"))),
        }
    }
    Ok(())
}

/// The inner operator `of` names. A derived, which the package builds as a node of its
/// own and not as an operator, is the same sugar over the ctx.
fn inner_operator(env: &Rc<Env>, inner: &OpNode, deps: usize) -> Result<Operator<Value>, Outcome> {
    if inner.op == "derived" {
        if inner.args.get("f").and_then(Value::as_str) != Some("tuple") {
            return Err(refuse("derived has no callback but tuple".to_owned()));
        }
        let call = CallOpts::from_args(&inner.args);
        let e = env.clone();
        return Ok(Operator::new("derived", move |ctx: &graphrefly::Ctx| {
            let mut fresh = false;
            let mut list = Vec::new();
            for dep in ctx.deps() {
                let Some(v) = dep.value::<Value>() else {
                    return;
                };
                fresh |= dep.raw_waves().iter().any(|w| !w.is_empty());
                list.push((*v).clone());
            }
            if !fresh {
                return;
            }
            if let Some(t) = &call.throws_on {
                if list.contains(t) {
                    panic!("the trace's callback throws on {t}");
                }
            }
            let last = list.last().cloned().unwrap_or(Value::Null);
            if let Some(id) = &call.into {
                e.write(id, last.clone());
            }
            if call.nothing_on.as_ref() == Some(&last) {
                // As the package's derived does of a callback's `None` (O-common@2).
                panic!("derived: its callback's result is not a value (O-common@2, R-messages)");
            }
            let out = call.result(Value::Array(list));
            ctx.down(vec![Message::Data(Rc::new(out) as AnyValue)]);
        }));
    }
    match build(env, inner, deps)? {
        Built::Operator(op) => Ok(op),
        _ => Err(refuse(format!(
            "{} gives no Operator<Value> for a Rust retry's or repeat's of",
            inner.op
        ))),
    }
}

/// A retry or a repeat (O-retry@1, O-repeat@1): `retry(graph, opts)` or
/// `repeat(graph, opts)` named by the node's id, its inner `of` at `<id>/inner` with
/// the trace's recipe for it.
fn build_owner(env: &Rc<Env>, g: &Graph, node: &OpNode, deps: Vec<Core>) -> Result<(), Outcome> {
    let of = node.args.get("of").cloned().unwrap_or_default();
    let inner = OpNode {
        id: format!("{}/inner", node.id),
        op: of["op"].as_str().unwrap_or_default().to_owned(),
        args: of
            .get("args")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default(),
    };
    let op = inner_operator(env, &inner, deps.len())?;
    let recipe = Some(recipe_of(&inner));
    if node.op == "retry" {
        let policy = policy_of(&Value::Object(node.args.clone()))?;
        let mut opts = RetryOpts::new(op, deps);
        opts.max_attempts = policy.max_attempts;
        opts.initial_ms = policy.initial_ms;
        opts.factor = policy.factor;
        opts.max_ms = policy.max_ms;
        opts.recipe = recipe;
        opts.name = Some(node.id.clone());
        retry(g, opts);
    } else {
        let mut opts = RepeatOpts::new(op, deps, arg_count(&node.args, "rounds")?);
        opts.retry = node.args.get("retry").map(policy_of).transpose()?;
        opts.recipe = recipe;
        opts.name = Some(node.id.clone());
        repeat(g, opts);
    }
    Ok(())
}

struct Run {
    trace: Value,
    env: Rc<Env>,
    clock: RefCell<ManualClock>,
    /// Each node id's subscribe and core on the current graph.
    nodes: RefCell<HashMap<String, (Core, SubscribeFn)>>,
    op_nodes: BTreeMap<String, OpNode>,
    subs: RefCell<Unsubscribes>,
    log: Rc<RefCell<Vec<(String, String, Value)>>>,
}

fn graph_options(clock: &ManualClock) -> GraphOptions {
    let mut opts = GraphOptions {
        // The runner gives the graph its clock as well as its timers (README).
        environment: EnvironmentDrivers::new()
            .with_local_async(Rc::new(clock.clone()))
            .with_clock({
                let clock = clock.clone();
                move || clock.now()
            }),
        ..GraphOptions::default()
    };
    // A failure with no caller and no node to end goes nowhere: it is not a
    // message of the trace.
    opts.report = Some(Rc::new(|_failure: &graphrefly::HostFailure| {}));
    opts
}

fn recipe_of(node: &OpNode) -> RestoreFactoryMeta {
    RestoreFactoryMeta::registry_ref(format!("trace:{}", node.op))
        .with_config(json!({ "args": Value::Object(node.args.clone()) }))
}

/// The registry a restore step uses: each operator of the trace, built again from
/// its name and options.
struct TraceDescriptor {
    ref_: String,
    op: String,
    env: Rc<Env>,
}

impl GraphRestoreDescriptor for TraceDescriptor {
    fn ref_(&self) -> &str {
        &self.ref_
    }

    fn define(
        &self,
        ctx: RestoreDefineCtx<'_>,
    ) -> Result<RestoreNodeDefinition, GraphRestoreError> {
        let args = ctx
            .config
            .and_then(|c| c.get("args"))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let node = OpNode {
            id: ctx.id.to_owned(),
            op: self.op.clone(),
            args,
        };
        let sources = ctx.config.and_then(|c| c.get("sources")).cloned();
        let built = match (self.op.as_str(), sources) {
            ("concat", Some(sources)) => Built::Operator(concat_of(
                serde_json::from_value(sources)
                    .map_err(|e| GraphRestoreError::new(format!("concat sources: {e}")))?,
            )),
            _ => build(&self.env, &node, ctx.deps.len())
                .map_err(|o| GraphRestoreError::new(format!("{o:?}")))?,
        };
        let mut opts = restored_opts(ctx.checkpoint)?;
        let (factory, kind, setup) = match built {
            Built::Operator(op) => (
                op.factory,
                RestoreNodeKind::NodeJson(op.body.clone()),
                op.opts.setup,
            ),
            Built::Pairs(op) => (
                op.factory,
                RestoreNodeKind::NodeJson(op.body.clone()),
                op.opts.setup,
            ),
            Built::Lists(op) => (
                op.factory,
                RestoreNodeKind::NodeJson(op.body.clone()),
                op.opts.setup,
            ),
            Built::Derived(f) => ("derived", RestoreNodeKind::Derived(f), None),
            Built::Helper(f) => ("helper", RestoreNodeKind::NodeJson(f), None),
        };
        opts.node.setup = setup;
        Ok(RestoreNodeDefinition {
            factory: factory.to_owned(),
            kind,
            opts,
        })
    }
}

impl Run {
    fn new(trace: Value) -> Result<Self, Outcome> {
        let clock = ManualClock::default();
        let env = Rc::new(Env {
            graph: RefCell::new(Some(graph_opts(graph_options(&clock)))),
            jobs: RefCell::new(Vec::new()),
        });
        for node in trace["nodes"].as_array().expect("nodes") {
            if let Some(op) = node.get("op").and_then(Value::as_str) {
                if !HELPERS.contains(&op) && !SHIPPED.contains(&op) {
                    return Err(Outcome::NotRun(NOT_SHIPPED, format!("{op} is not shipped")));
                }
            }
        }
        let mut op_nodes = BTreeMap::new();
        for node in trace["nodes"].as_array().expect("nodes") {
            let obj = node.as_object().expect("a node");
            for key in obj.keys() {
                if !["id", "state", "op", "deps", "args"].contains(&key.as_str()) {
                    return Err(refuse(format!("a node has the key {key}")));
                }
            }
            if let Some(op) = obj.get("op").and_then(Value::as_str) {
                let args = obj
                    .get("args")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                let allowed = allowed_args(op).unwrap_or(&[]);
                for key in args.keys() {
                    if !allowed.contains(&key.as_str()) {
                        return Err(refuse(format!("{op} takes no option {key}")));
                    }
                }
                if matches!(op, "retry" | "repeat") {
                    check_inner(op, &args)?;
                }
                op_nodes.insert(
                    obj["id"].as_str().expect("id").to_owned(),
                    OpNode {
                        id: obj["id"].as_str().expect("id").to_owned(),
                        op: op.to_owned(),
                        args,
                    },
                );
            }
        }
        Ok(Self {
            trace,
            env,
            clock: RefCell::new(clock),
            nodes: RefCell::new(HashMap::new()),
            op_nodes,
            subs: RefCell::new(HashMap::new()),
            log: Rc::new(RefCell::new(Vec::new())),
        })
    }

    fn graph(&self) -> Graph {
        self.env.graph()
    }

    fn core(&self, id: &str) -> Result<Core, Outcome> {
        self.nodes
            .borrow()
            .get(id)
            .map(|(c, _)| c.clone())
            .ok_or_else(|| Outcome::Fail("error", None, format!("no node {id}")))
    }

    fn build_nodes(&self) -> Result<(), Outcome> {
        let g = self.graph();
        for node in self.trace["nodes"].as_array().expect("nodes") {
            let id = node["id"].as_str().expect("id").to_owned();
            let opts = GraphNodeOpts::named(id.clone());
            if let Some(state) = node.get("state") {
                let values = state.as_array().expect("state: a list");
                let s = match values.first() {
                    Some(v) => g.state_opts::<Value>(v.clone(), opts),
                    None => g.state_empty_opts::<Value>(opts),
                };
                let _ = s;
                self.register(&id)?;
                continue;
            }
            let op_node = self.op_nodes[&id].clone();
            let deps: Vec<Core> = node["deps"]
                .as_array()
                .expect("deps")
                .iter()
                .map(|d| self.core(d.as_str().expect("a dep id")))
                .collect::<Result<_, _>>()?;
            let mut opts = opts;
            opts.restore = Some(recipe_of(&op_node));
            if op_node.op == "concat" {
                // A restored concat finds its later sources by id (O-concat@1).
                opts.restore = opts.restore.map(|r| {
                    r.with_config(json!({
                        "args": Value::Object(op_node.args.clone()),
                        "sources": node["deps"].clone(),
                    }))
                });
            }
            if matches!(op_node.op.as_str(), "retry" | "repeat") {
                // A graph-first function: the owner `id`, its inner `id/inner` and its
                // restart state, built from `of` (O-retry@1, O-repeat@1).
                build_owner(&self.env, &g, &op_node, deps)?;
                self.register(&id)?;
                self.register(&format!("{id}/inner"))?;
                continue;
            }
            match build(&self.env, &op_node, deps.len()) {
                Ok(Built::Operator(op)) => {
                    g.init_node(op, deps, opts);
                }
                Ok(Built::Pairs(op)) => {
                    g.init_node(op, deps, opts);
                }
                Ok(Built::Lists(op)) => {
                    g.init_node(op, deps, opts);
                }
                Ok(Built::Derived(f)) => {
                    g.derived_opts::<Value, _>(deps, move |v| f(v), opts);
                }
                Ok(Built::Helper(f)) => {
                    g.node_opts::<Value, _>(deps, move |ctx| f(ctx), opts);
                }
                Err(other) => return Err(other),
            }
            self.register(&id)?;
        }
        Ok(())
    }

    fn register(&self, id: &str) -> Result<(), Outcome> {
        let found = self
            .graph()
            .find(id)
            .ok_or_else(|| Outcome::Fail("error", None, format!("no node {id} in the graph")))?;
        let core = found.core();
        let subscribe: SubscribeFn = Rc::new(move |sink: Sink| found.subscribe(move |m| sink(m)));
        self.nodes
            .borrow_mut()
            .insert(id.to_owned(), (core, subscribe));
        Ok(())
    }

    fn state(&self, id: &str) -> Result<graphrefly::State<Value>, String> {
        self.graph()
            .find(id)
            .and_then(|n| n.as_state::<Value>())
            .ok_or_else(|| format!("{id} is no state of the graph"))
    }

    /// Runs one request of a step. `Err` is a fail of the step.
    fn request(&self, req: &Value) -> Result<(), (&'static str, String)> {
        let kind = req[0].as_str().expect("a request");
        let text = |i: usize| req[i].as_str().map(str::to_owned).unwrap_or_default();
        match kind {
            "subscribe" => {
                let (sink, node) = (text(1), text(2));
                let subscribe = self
                    .nodes
                    .borrow()
                    .get(&node)
                    .map(|(_, s)| s.clone())
                    .ok_or(("error", format!("no node {node}")))?;
                let log = self.log.clone();
                let (s, n) = (sink.clone(), node.clone());
                let unsub = subscribe(Rc::new(move |msgs: &[Message<AnyValue>]| {
                    log.borrow_mut()
                        .push((s.clone(), n.clone(), messages_to_json(msgs)));
                }));
                self.subs
                    .borrow_mut()
                    .entry((sink, node))
                    .or_default()
                    .push(unsub);
            }
            "unsubscribe" => {
                let key = (text(1), text(2));
                let unsubs = self
                    .subs
                    .borrow_mut()
                    .remove(&key)
                    .ok_or(("refused", format!("{} did not subscribe {}", key.0, key.1)))?;
                for unsub in unsubs {
                    unsub();
                }
            }
            "set" => self
                .state(&text(1))
                .map_err(|e| ("error", e))?
                .set(req[2].clone()),
            "invalidate" => self.state(&text(1)).map_err(|e| ("error", e))?.invalidate(),
            "complete" => self.state(&text(1)).map_err(|e| ("error", e))?.complete(),
            "error" => self
                .state(&text(1))
                .map_err(|e| ("error", e))?
                .error(req[2].clone()),
            "batch" => {
                let inner = req[1].as_array().expect("a batch").clone();
                self.graph().batch(|| {
                    for r in &inner {
                        self.request(r)?;
                    }
                    Ok::<(), (&'static str, String)>(())
                })?;
            }
            "advance" => {
                let ms = req[1]
                    .as_u64()
                    .ok_or(("refused", "advance: no ms".to_owned()))?;
                let clock = self.clock.borrow().clone();
                clock.advance(ms);
            }
            "restore" => self.restore()?,
            "replace" => self.replace(&text(1), &req[2])?,
            "resolve" | "reject" => {
                let with = if kind == "resolve" {
                    Ok(req[3].clone())
                } else {
                    Err(ErrorPayload::from(req[3].clone()))
                };
                if !self.env.settle(&text(1), &req[2], with) {
                    return Err((
                        "refused",
                        format!(
                            "{kind}: {} started no unsettled job for {}",
                            text(1),
                            req[2]
                        ),
                    ));
                }
            }
            other => return Err(("refused", format!("the runner takes no step {other}"))),
        }
        Ok(())
    }

    fn restore(&self) -> Result<(), (&'static str, String)> {
        let checkpoint = self
            .graph()
            .checkpoint()
            .map_err(|e| ("error", format!("capture: {e}")))?;
        // The captured graph's subscriptions are released; nothing it sends
        // afterwards is compared: what it sends while they are released (a retry's
        // owner renewing its inner as it deactivates) is dropped from the log.
        let logged = self.log.borrow().len();
        let released: Vec<_> = self.subs.borrow_mut().drain().collect();
        for (_, unsubs) in released {
            for unsub in unsubs {
                unsub();
            }
        }
        self.log.borrow_mut().truncate(logged);
        let clock = ManualClock::at(self.clock.borrow().now());
        let mut entries = vec![
            GraphRestoreEntry::descriptor(StateRestoreDescriptor),
            // A retry's or a repeat's owner; its inner is the trace's `of`.
            GraphRestoreEntry::descriptor(OwnerRestoreDescriptor),
        ];
        let mut ops: Vec<&str> = self
            .op_nodes
            .values()
            .map(|n| {
                n.args
                    .get("of")
                    .and_then(|of| of["op"].as_str())
                    .unwrap_or(n.op.as_str())
            })
            .chain(self.op_nodes.values().map(|n| n.op.as_str()))
            .collect();
        ops.sort_unstable();
        ops.dedup();
        for op in ops {
            entries.push(GraphRestoreEntry::descriptor(TraceDescriptor {
                ref_: format!("trace:{op}"),
                op: op.to_owned(),
                env: self.env.clone(),
            }));
        }
        let mut options = RestoreGraphOptions::new(restore_registry(entries));
        options.graph = graph_options(&clock);
        let restored =
            restore_graph(checkpoint, options).map_err(|e| ("error", format!("restore: {e}")))?;
        *self.env.graph.borrow_mut() = Some(restored);
        *self.clock.borrow_mut() = clock;
        self.nodes.borrow_mut().clear();
        for node in self.trace["nodes"].as_array().expect("nodes") {
            let id = node["id"].as_str().expect("id");
            if self.graph().find(id).is_some() {
                self.register(id).map_err(|o| ("error", format!("{o:?}")))?;
            }
            // A retry's or a repeat's inner, which a sink may subscribe.
            let inner = format!("{id}/inner");
            if self.graph().find(&inner).is_some() {
                self.register(&inner)
                    .map_err(|o| ("error", format!("{o:?}")))?;
            }
        }
        Ok(())
    }

    fn replace(&self, id: &str, deps: &Value) -> Result<(), (&'static str, String)> {
        let op_node = self.op_nodes.get(id).cloned().ok_or((
            "refused",
            format!("{id} is not an operator node of the trace"),
        ))?;
        let deps: Vec<Core> = deps
            .as_array()
            .ok_or(("refused", "replace: no deps".to_owned()))?
            .iter()
            .map(|d| self.core(d.as_str().unwrap_or_default()))
            .collect::<Result<_, _>>()
            .map_err(|o| ("error", format!("{o:?}")))?;
        let built =
            build(&self.env, &op_node, deps.len()).map_err(|o| ("refused", format!("{o:?}")))?;
        let (body, setup) = match built {
            Built::Operator(op) => (op.body.clone(), op.opts.setup),
            Built::Pairs(op) => (op.body.clone(), op.opts.setup),
            Built::Lists(op) => (op.body.clone(), op.opts.setup),
            _ => {
                return Err((
                    "refused",
                    format!("{} is replaced only through its own node", op_node.op),
                ))
            }
        };
        let node = self.env.node(id);
        node.replace(
            deps,
            move |ctx| body(ctx),
            ReplaceOpts {
                setup,
                recipe: Some(recipe_of(&op_node).to_recipe()),
            },
        );
        Ok(())
    }

    fn check(&self, step: usize, expected: &Value) -> Result<(), Outcome> {
        let actual = std::mem::take(&mut *self.log.borrow_mut());
        let group = |entries: Vec<(String, String, Value)>| {
            let mut map: BTreeMap<(String, String), Vec<Value>> = BTreeMap::new();
            for (s, n, m) in entries {
                map.entry((s, n)).or_default().push(m);
            }
            map
        };
        let want = group(
            expected
                .as_array()
                .expect("an expectation")
                .iter()
                .map(|e| {
                    (
                        e[0].as_str().expect("sink").to_owned(),
                        e[1].as_str().expect("node").to_owned(),
                        e[2].clone(),
                    )
                })
                .collect(),
        );
        let got = group(actual);
        let same = want.len() == got.len()
            && want.iter().all(|(k, arrays)| {
                got.get(k).is_some_and(|g| {
                    g.len() == arrays.len() && g.iter().zip(arrays).all(|(a, w)| arrays_match(a, w))
                })
            });
        if same {
            return Ok(());
        }
        let flat =
            |m: &BTreeMap<(String, String), Vec<Value>>| -> BTreeMap<(String, String), Vec<Value>> {
                m.iter()
                    .map(|(k, arrays)| {
                        (
                            k.clone(),
                            arrays
                                .iter()
                                .flat_map(|a| a.as_array().cloned().unwrap_or_default())
                                .filter(|msg| msg[0] != "PENDING" && msg[0] != "START")
                                .collect(),
                        )
                    })
                    .collect()
            };
        let category = if flat(&want) == flat(&got) {
            "grouping"
        } else {
            "behavior"
        };
        let show = |m: &BTreeMap<(String, String), Vec<Value>>| {
            let text = m
                .iter()
                .map(|((s, n), a)| format!("{s}<-{n}: {}", Value::Array(a.clone())))
                .collect::<Vec<_>>()
                .join("; ");
            text.chars().take(400).collect::<String>()
        };
        Err(Outcome::Fail(
            category,
            Some(step),
            format!("expected {} got {}", show(&want), show(&got)),
        ))
    }

    /// After a step's request: the settled jobs' work runs, each result reaching the
    /// graph as a wave of its own within the step, and the inputs of the jobs whose
    /// signal was aborted are written to their `aborts` states, until neither changes
    /// anything.
    fn after_step(&self) {
        loop {
            let clock = self.clock.borrow().clone();
            let ran = clock.run_jobs();
            let wrote = self.env.write_aborts();
            if !ran && !wrote {
                return;
            }
        }
    }

    fn run(&self) -> Outcome {
        let steps = self.trace["steps"].as_array().expect("steps").clone();
        let expect = self.trace["expect"].as_array().expect("expect").clone();
        for step in &steps {
            if let Some(err) = refused_step(step, &self.op_nodes) {
                return err;
            }
        }
        if let Err(o) = catch(|| self.build_nodes())
            .unwrap_or_else(|p| Err(Outcome::Fail("error", None, format!("build: {p}"))))
        {
            return o;
        }
        for (i, step) in steps.iter().enumerate() {
            match catch(|| self.request(step).map(|()| self.after_step())) {
                Ok(Ok(())) => {}
                Ok(Err((category, text))) => return Outcome::Fail(category, Some(i), text),
                Err(panic) => return Outcome::Fail("error", Some(i), panic),
            }
            if let Err(o) = self.check(i, &expect[i]) {
                return o;
            }
        }
        Outcome::Pass
    }
}

/// One received array against an expected one: the same messages in order, an
/// expected `["ERROR"]` matching any payload.
fn arrays_match(got: &Value, want: &Value) -> bool {
    let (Some(g), Some(w)) = (got.as_array(), want.as_array()) else {
        return false;
    };
    g.len() == w.len()
        && g.iter().zip(w).all(|(g, w)| {
            if w[0] == "ERROR" && g[0] == "ERROR" {
                w.get(1).is_none_or(|p| g.get(1) == Some(p))
            } else {
                g == w
            }
        })
}

/// A step the runner refuses before running anything (README's refusal list).
fn refused_step(step: &Value, op_nodes: &BTreeMap<String, OpNode>) -> Option<Outcome> {
    let kind = step[0].as_str().unwrap_or_default();
    match kind {
        "batch" => {
            for inner in step[1].as_array().cloned().unwrap_or_default() {
                let k = inner[0].as_str().unwrap_or_default();
                if ["advance", "restore", "resolve", "reject"].contains(&k) {
                    return Some(refuse(format!("a batch holds {k}")));
                }
                if let Some(o) = refused_step(&inner, op_nodes) {
                    return Some(o);
                }
            }
            None
        }
        "replace" => {
            let id = step[1].as_str().unwrap_or_default();
            (!op_nodes.contains_key(id) || HELPERS.contains(&op_nodes[id].op.as_str()))
                .then(|| refuse(format!("replace of {id}, not an operator node")))
        }
        _ => None,
    }
}

fn catch<R>(f: impl FnOnce() -> R) -> Result<R, String> {
    catch_unwind(AssertUnwindSafe(f)).map_err(|p| {
        p.downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic".to_owned())
    })
}

fn run_trace(trace: &Value) -> Outcome {
    if trace.get("succeeded_by").is_some() {
        return Outcome::NotRun("succeeded", String::new());
    }
    match catch(|| Run::new(trace.clone()).map(|run| run.run())) {
        Ok(Ok(outcome)) | Ok(Err(outcome)) => outcome,
        Err(panic) => Outcome::Fail("error", None, panic),
    }
}

// ---------------------------------------------------------------------------
// The report
// ---------------------------------------------------------------------------

fn root_dir() -> PathBuf {
    std::env::var_os("GRAPHREFLY_ROOT").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../graphrefly"),
        PathBuf::from,
    )
}

fn git(dir: &std::path::Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8(out.stdout).expect("utf-8"))
}

/// A root file at the pinned commit. Fails closed: without the root checkout or the
/// pinned commit the test fails.
fn pinned(path: &str) -> String {
    let root = root_dir();
    git(&root, &["show", &format!("{ROOT_PIN}:{path}")]).unwrap_or_else(|| {
        panic!(
            "operator traces: cannot read {path} at root commit {ROOT_PIN} in {} \
             (set GRAPHREFLY_ROOT to a graphrefly checkout that holds it)",
            root.display()
        )
    })
}

fn source_revision() -> String {
    if let Ok(rev) = std::env::var("GRAPHREFLY_RS_SOURCE_REVISION") {
        return rev;
    }
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let head = git(&dir, &["rev-parse", "HEAD"]).unwrap_or_default();
    let dirty = git(
        &dir,
        &["status", "--porcelain", "--", ".", ":!qualification"],
    )
    .unwrap_or_default();
    let head = head.trim().to_owned();
    if dirty.trim().is_empty() {
        head
    } else {
        format!("{head}+uncommitted")
    }
}

fn result_json(id: &str, outcome: &Outcome) -> Value {
    match outcome {
        Outcome::Pass => json!({ "trace": id, "result": "pass" }),
        Outcome::NotRun(reason, detail) => {
            json!({ "trace": id, "result": "not run", "reason": reason, "detail": detail })
        }
        Outcome::Fail(category, step, detail) => json!({
            "trace": id, "result": "fail", "category": category, "step": step, "detail": detail
        }),
    }
}

/// What a comparison with the committed report looks at: everything of a result but
/// its detail text.
fn result_key(v: &Value) -> Value {
    json!([
        v["trace"],
        v["result"],
        v["reason"],
        v["category"],
        v["step"]
    ])
}

#[test]
fn operator_traces_report() {
    let traces: Vec<Value> = pinned("operators/traces.jsonl")
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("a trace"))
        .collect();

    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let outcomes: Vec<(String, Outcome)> = traces
        .iter()
        .map(|t| (t["id"].as_str().expect("id").to_owned(), run_trace(t)))
        .collect();
    std::panic::set_hook(previous_hook);

    let mut summary: BTreeMap<String, usize> = BTreeMap::new();
    for (_, o) in &outcomes {
        let key = match o {
            Outcome::Pass => "pass".to_owned(),
            Outcome::NotRun(reason, _) => format!("not run: {reason}"),
            Outcome::Fail(category, _, _) => format!("fail: {category}"),
        };
        *summary.entry(key).or_default() += 1;
    }
    let count = |p: &str| {
        outcomes
            .iter()
            .filter(|(_, o)| match o {
                Outcome::Pass => p == "pass",
                Outcome::NotRun(..) => p == "not run",
                Outcome::Fail(..) => p == "fail",
            })
            .count()
    };
    let results: Vec<Value> = outcomes.iter().map(|(id, o)| result_json(id, o)).collect();
    let report = json!({
        "format": REPORT_FORMAT,
        "root": { "repository": "graphrefly", "commit": ROOT_PIN, "traces": "operators/traces.jsonl" },
        "source_revision": source_revision(),
        "command": "GRAPHREFLY_RS_TRACE_REPORT=write cargo test -p graphrefly-rs --test operator_traces",
        "shipped": SHIPPED,
        "not_the_contracts": NOT_THE_CONTRACTS
            .iter()
            .map(|(op, why)| json!({ "operator": op, "why": why }))
            .collect::<Vec<_>>(),
        "totals": { "traces": outcomes.len(), "pass": count("pass"), "fail": count("fail"), "not_run": count("not run") },
        "by_kind": summary,
        "results": results,
    });
    eprintln!(
        "operator traces at {ROOT_PIN}: {}",
        serde_json::to_string(&report["by_kind"]).expect("json")
    );

    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(REPORT_PATH);
    if std::env::var("GRAPHREFLY_RS_TRACE_REPORT").as_deref() == Ok("write") {
        std::fs::create_dir_all(path.parent().expect("a folder")).expect("report folder");
        let text = serde_json::to_string_pretty(&report).expect("json") + "\n";
        std::fs::write(&path, text).expect("write the report");
        return;
    }
    let committed: Value = serde_json::from_str(
        &std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("no report at {}; write it first", path.display())),
    )
    .expect("the committed report");
    assert_eq!(
        committed["root"]["commit"], ROOT_PIN,
        "the report is of another root commit"
    );
    let old: Vec<Value> = committed["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(result_key)
        .collect();
    let new: Vec<Value> = report["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(result_key)
        .collect();
    let changed: Vec<String> = old
        .iter()
        .zip(&new)
        .filter(|(a, b)| a != b)
        .map(|(a, b)| format!("{a} -> {b}"))
        .collect();
    assert!(
        changed.is_empty() && old.len() == new.len(),
        "operator trace results differ from the committed report ({} changed):\n{}",
        changed.len(),
        changed.join("\n")
    );
}
