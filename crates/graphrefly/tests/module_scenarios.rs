//! Module scenarios written to the CURRENT root conformance texts.
//!
//! Source: `graphrefly/spec/conformance.jsonl` at root commit aa5c296: C-30, C-31, C-32,
//! C-43, C-45 and C-46 whole, and clauses (2), (3) and (4) of C-60, under R-pause@2,
//! R-restart@3, R-demand@1, R-history@1 and R-checkpoint@3.
//!
//! Each test names its scenario and clause, quotes the sentence it checks, and asserts
//! what the expect text says. A scenario whose input has many steps is split by step:
//! each test builds the part of the topology its step needs.
//!
//! Rust readings used throughout:
//! - A sink's array is shown as `sink <- node: [PENDING, DATA(20)]`; a DATA payload is
//!   shown as JSON (an `i32` and the JSON number a restore brings back read the same).
//! - "Sends nothing" while a wave passes is the kernel's settling `[PENDING, RESOLVED]`:
//!   no value goes out (R-wave, R-pause@2's "a PENDING settled by RESOLVED").
//! - That one output is a later wave than another is observed with a dependent that
//!   depends on both: it runs once per wave, so two waves are two runs.
//! - "As a restore brings it back" for a control state is a plain write of that value.
//! - A body that throws in a batch is a body that returns `Err`.
//! - A retry's delay runs on a manual clock the test moves; a restore is given a new
//!   clock, so the captured graph's timers never fire in the restored one.
//! - An inner under a manual terminal policy is an [`Operator`] with those policies
//!   given to `retry`, which is the restart owner over it; `restartable` builds its inner
//!   under the auto policies.

use std::cell::{Cell, RefCell};
use std::rc::{Rc, Weak};
use std::time::Duration;

use graphrefly::environment::EnvironmentDrivers;
use graphrefly::modules::demand::HolderRestoreDescriptor;
use graphrefly::modules::pause::PausableRestoreDescriptor;
use graphrefly::modules::restart::OwnerRestoreDescriptor;
use graphrefly::Policy::Manual;
use graphrefly::{
    cleanup, default_restore_registry, graph, graph_opts, history, is_paused, pausable,
    pausable_of, pause_locks, pullable, pullable_of, restartable, restartable_of, restore_graph,
    restored_opts, AnyValue, Ctx, DeferredCtx, DriverCancel, Graph, GraphCheckpoint,
    GraphCheckpointFactory, GraphCheckpointNodeKind, GraphNodeOpts, GraphOptions,
    GraphRestoreDescriptor, GraphRestoreEntry, GraphRestoreRegistry, GraphRestoreResult,
    HistoryOpts, HostFailure, Lifecycle, LocalAsyncDriver, Message, Node, NodeOpts, Operator,
    OutputStatus, Pausable, PausableOpts, Pullable, PullableOpts, RestartRetry, Restartable,
    RestartableOpts, RestoreDefineCtx, RestoreGraphOptions, RestoreNodeDefinition, RestoreNodeKind,
    RetryOpts, Setup, State, StateRestoreDescriptor, StateWrite,
};
use serde_json::{json, Value};

// ── helpers ─────────────────────────────────────────────────────────────────

type Unsub = Box<dyn FnOnce()>;
type Log = Rc<RefCell<Vec<String>>>;

macro_rules! cl {
    ($($n:ident),*) => { $(let $n = $n.clone();)* };
}

fn show(v: &AnyValue) -> String {
    if let Some(x) = v.downcast_ref::<i32>() {
        return x.to_string();
    }
    if let Some(x) = v.downcast_ref::<String>() {
        return Value::String(x.clone()).to_string();
    }
    if let Some(x) = v.downcast_ref::<Value>() {
        return x.to_string();
    }
    if let Some(x) = v.downcast_ref::<Vec<Vec<Vec<Value>>>>() {
        return serde_json::to_string(x).unwrap();
    }
    "<?>".to_owned()
}

fn show_msg(m: &Message<AnyValue>) -> String {
    match m {
        Message::Start => "START".to_owned(),
        Message::Pending => "PENDING".to_owned(),
        Message::Data(v) => format!("DATA({})", show(v)),
        Message::Resolved => "RESOLVED".to_owned(),
        Message::Invalidate => "INVALIDATE".to_owned(),
        Message::Complete => "COMPLETE".to_owned(),
        Message::Error(e) => format!("ERROR({})", e.as_str().expect("a text payload")),
    }
}

/// Every array the trace's sinks received, in order, with the sink that received it.
/// Each delivery as (sink, rendered messages).
type Deliveries = Rc<RefCell<Vec<(String, Vec<String>)>>>;

#[derive(Clone, Default)]
struct Trace(Deliveries);

impl Trace {
    /// Subscribes a sink called `sink` to `node`, named `id` in the trace.
    fn sub<T: 'static>(&self, sink: &str, id: &str, node: &Node<T>) -> Unsub {
        let log = self.0.clone();
        let who = format!("{sink} <- {id}");
        node.subscribe(move |msgs: &[Message<AnyValue>]| {
            log.borrow_mut()
                .push((who.clone(), msgs.iter().map(show_msg).collect()));
        })
    }

    /// The arrays that arrived while `body` ran.
    fn during(&self, body: impl FnOnce()) -> Vec<String> {
        let start = self.0.borrow().len();
        body();
        self.0.borrow()[start..]
            .iter()
            .map(|(who, msgs)| format!("{who}: [{}]", msgs.join(", ")))
            .collect()
    }

    /// Every message one sink received, flattened, in order.
    fn msgs(&self, who: &str) -> Vec<String> {
        self.0
            .borrow()
            .iter()
            .filter(|(w, _)| w == who)
            .flat_map(|(_, m)| m.clone())
            .collect()
    }

    fn datas(&self, who: &str) -> Vec<String> {
        self.msgs(who)
            .into_iter()
            .filter_map(|m| {
                m.strip_prefix("DATA(")
                    .and_then(|r| r.strip_suffix(')'))
                    .map(str::to_owned)
            })
            .collect()
    }

    fn terminals(&self, who: &str) -> Vec<String> {
        self.msgs(who)
            .into_iter()
            .filter(|m| m == "COMPLETE" || m.starts_with("ERROR("))
            .collect()
    }
}

fn only(lines: Vec<String>, prefix: &str) -> Vec<String> {
    lines
        .into_iter()
        .filter(|l| l.starts_with(prefix))
        .collect()
}

fn named(id: &str) -> GraphNodeOpts {
    GraphNodeOpts::named(id)
}

fn data(v: i32) -> Message<AnyValue> {
    Message::Data(Rc::new(v) as AnyValue)
}

fn sdata(v: &str) -> Message<AnyValue> {
    Message::Data(Rc::new(v.to_owned()) as AnyValue)
}

fn ok() -> Result<(), ()> {
    Ok(())
}

fn found_state(g: &Graph, id: &str) -> State<Value> {
    g.find(id)
        .unwrap_or_else(|| panic!("no node {id}"))
        .as_state::<Value>()
        .unwrap_or_else(|| panic!("{id} is not a JSON state"))
}

/// A node's private state as a capture saves it.
fn private_state(g: &Graph, id: &str) -> Value {
    g.checkpoint()
        .unwrap()
        .nodes
        .into_iter()
        .find(|n| n.id == id)
        .and_then(|n| n.private_state)
        .unwrap_or(Value::Null)
}

fn output<T: 'static>(n: &Node<T>) -> OutputStatus {
    n.status().output
}

fn retry(max_attempts: u32, initial_ms: f64) -> RestartRetry {
    RestartRetry {
        max_attempts,
        initial_ms,
        ..RestartRetry::default()
    }
}

// ── a manual clock ──────────────────────────────────────────────────────────

type Timer = (u64, u64, Box<dyn FnOnce()>);

#[derive(Default)]
struct ClockInner {
    now: Cell<u64>,
    next: Cell<u64>,
    timers: RefCell<Vec<Timer>>,
}

/// A clock no time passes on but by [`Clock::advance`]; timers due at one instant fire
/// in the order they were started.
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
}

impl LocalAsyncDriver for Clock {
    fn sleep(&self, duration: Duration, callback: Box<dyn FnOnce()>) -> DriverCancel {
        let id = self.0.next.get();
        self.0.next.set(id + 1);
        let due = self.0.now.get() + u64::try_from(duration.as_millis()).unwrap();
        self.0.timers.borrow_mut().push((id, due, callback));
        let weak: Weak<ClockInner> = Rc::downgrade(&self.0);
        Box::new(move || {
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

fn clocked(clock: &Clock) -> Graph {
    graph_opts(GraphOptions {
        environment: EnvironmentDrivers::new().with_local_async(Rc::new(clock.clone())),
        ..GraphOptions::default()
    })
}

// ── shared node functions and recipes ───────────────────────────────────────

/// Forwards each array of its first dependency as one array.
fn forward(ctx: &Ctx) {
    for w in ctx.dep(0).waves::<Value>() {
        if !w.is_empty() {
            ctx.down(
                w.into_iter()
                    .map(|v| Message::Data(v as AnyValue))
                    .collect(),
            );
        }
    }
}

/// A restart inner that forwards its input's values and fails on `"bad"`.
fn fwd_inner(ctx: &Ctx) {
    for v in ctx.dep(0).values::<Value>() {
        if *v == "bad" {
            ctx.down(vec![Message::error("bad")]);
            return;
        }
        ctx.down(vec![Message::Data(v as AnyValue)]);
    }
}

/// An inner setup that counts the lifetimes started.
fn counting(starts: &Rc<Cell<u32>>) -> Setup {
    let starts = starts.clone();
    Setup::new(move |_| {
        starts.set(starts.get() + 1);
        None
    })
}

/// An inner setup that numbers each lifetime and keeps its number as private state.
fn numbering(starts: &Rc<Cell<u32>>) -> Setup {
    let starts = starts.clone();
    Setup::new(move |ctx: &Ctx| {
        let n = starts.get() + 1;
        starts.set(n);
        ctx.state_set(n);
        None
    })
}

/// A setup that opens a resource, logging `open`, and closes it, logging `close` with
/// the owner's status at that moment.
fn open_setup(log: Log, owner: Rc<RefCell<Option<Node<Value>>>>) -> Setup {
    Setup::new(move |_| {
        log.borrow_mut().push("open".to_owned());
        cl!(log, owner);
        cleanup(move |_| {
            let r = owner.borrow().as_ref().map_or("-", |r| r.status().label());
            log.borrow_mut().push(format!("close: r {r}"));
        })
    })
}

type Seen = Rc<RefCell<Vec<(Vec<Vec<i64>>, Value)>>>;

fn as_i64(v: &AnyValue) -> Option<i64> {
    v.downcast_ref::<i32>()
        .map(|v| i64::from(*v))
        .or_else(|| v.downcast_ref::<Value>().and_then(Value::as_i64))
}

/// A holder's service: records what it was given and sends `params:values` when it was
/// given values, nothing otherwise.
fn service(seen: Seen) -> impl Fn(&Ctx, &Value) + 'static {
    move |ctx, params| {
        let waves: Vec<Vec<i64>> = ctx
            .dep(0)
            .raw_waves()
            .iter()
            .map(|w| w.iter().filter_map(as_i64).collect())
            .collect();
        let flat: Vec<String> = waves.iter().flatten().map(i64::to_string).collect();
        seen.borrow_mut().push((waves, params.clone()));
        if !flat.is_empty() {
            let p = params
                .as_str()
                .map_or_else(|| params.to_string(), str::to_owned);
            ctx.down(vec![sdata(&format!("{p}:{}", flat.join(",")))]);
        }
    }
}

struct OpenDescriptor(Log);

impl GraphRestoreDescriptor for OpenDescriptor {
    fn ref_(&self) -> &str {
        "open"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let mut opts = restored_opts(ctx.checkpoint)?;
        opts.node.setup = Some(open_setup(self.0.clone(), Rc::new(RefCell::new(None))));
        Ok(RestoreNodeDefinition {
            factory: "open".to_owned(),
            kind: RestoreNodeKind::NodeJson(Rc::new(forward)),
            opts,
        })
    }
}

struct FwdDescriptor(Rc<Cell<u32>>);

impl GraphRestoreDescriptor for FwdDescriptor {
    fn ref_(&self) -> &str {
        "fwd"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let mut opts = restored_opts(ctx.checkpoint)?;
        opts.node.setup = Some(counting(&self.0));
        Ok(RestoreNodeDefinition {
            factory: "fwd".to_owned(),
            kind: RestoreNodeKind::NodeJson(Rc::new(fwd_inner)),
            opts,
        })
    }
}

struct PageDescriptor(Seen);

impl GraphRestoreDescriptor for PageDescriptor {
    fn ref_(&self) -> &str {
        "page"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> GraphRestoreResult<RestoreNodeDefinition> {
        let serve = service(self.0.clone());
        Ok(RestoreNodeDefinition {
            factory: "page".to_owned(),
            kind: RestoreNodeKind::NodeJson(Rc::new(move |ctx: &Ctx| {
                let params = ctx
                    .dep(1)
                    .value::<Value>()
                    .map_or(Value::Null, |p| (*p).clone());
                serve(ctx, &params);
            })),
            opts: restored_opts(ctx.checkpoint)?,
        })
    }
}

/// The modules' recipes and the recipes these tests register.
fn registry(starts: &Rc<Cell<u32>>, opens: &Log, seen: &Seen) -> GraphRestoreRegistry {
    GraphRestoreRegistry::new([
        GraphRestoreEntry::descriptor(StateRestoreDescriptor),
        GraphRestoreEntry::descriptor(PausableRestoreDescriptor),
        GraphRestoreEntry::descriptor(HolderRestoreDescriptor),
        GraphRestoreEntry::descriptor(OwnerRestoreDescriptor),
        GraphRestoreEntry::descriptor(OpenDescriptor(opens.clone())),
        GraphRestoreEntry::descriptor(FwdDescriptor(starts.clone())),
        GraphRestoreEntry::descriptor(PageDescriptor(seen.clone())),
    ])
}

fn restore_with(cp: GraphCheckpoint, clock: &Clock, registry: GraphRestoreRegistry) -> Graph {
    let mut options = RestoreGraphOptions::new(registry);
    options.graph.environment = EnvironmentDrivers::new().with_local_async(Rc::new(clock.clone()));
    restore_graph(cp, options).unwrap()
}

// ── C-30 ────────────────────────────────────────────────────────────────────

/// State a, computed x over a (x = 10a, manual INVALIDATE policy), pausable p after x
/// with a sink s, and a dependent d of p that records what each of its runs received.
struct C30 {
    a: State<i32>,
    x: Node<i32>,
    p: Pausable<i32>,
    t: Trace,
    x_runs: Rc<Cell<u32>>,
    x_hooks: Rc<Cell<u32>>,
    d_runs: Rc<RefCell<Vec<Vec<Vec<i32>>>>>,
    _subs: Vec<Unsub>,
    _g: Graph,
}

fn c30_build() -> C30 {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let x_runs = Rc::new(Cell::new(0));
    let x_hooks = Rc::new(Cell::new(0));
    let x = {
        cl!(x_runs, x_hooks);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx: &Ctx| {
                x_runs.set(x_runs.get() + 1);
                let input = ctx.dep(0);
                if input.invalidated() {
                    x_hooks.set(x_hooks.get() + 1);
                    ctx.down(vec![Message::Invalidate]);
                }
                for w in input.waves::<i32>() {
                    if !w.is_empty() {
                        ctx.down(w.iter().map(|v| data(**v * 10)).collect());
                    }
                }
            },
            named("x").with_node(NodeOpts {
                invalidate: Manual,
                ..NodeOpts::default()
            }),
        )
    };
    let p = pausable(&g, &x, PausableOpts::named("p"));
    let d_runs = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(d_runs);
        g.node_opts::<(), _>(
            vec![p.node.erased()],
            move |ctx: &Ctx| {
                d_runs.borrow_mut().push(
                    ctx.dep(0)
                        .waves::<i32>()
                        .iter()
                        .map(|w| w.iter().map(|v| **v).collect())
                        .collect(),
                );
            },
            named("d"),
        )
    };
    let t = Trace::default();
    let subs = vec![t.sub("s", "p", &p.node), d.subscribe(|_| {})];
    x_runs.set(0);
    d_runs.borrow_mut().clear();
    C30 {
        a,
        x,
        p,
        t,
        x_runs,
        x_hooks,
        d_runs,
        _subs: subs,
        _g: g,
    }
}

/// C-30 — "While paused x keeps computing and p sends nothing; on resume p sends the two
/// held arrays [PENDING, DATA 20] and [PENDING, DATA 30] in one wave, each as it
/// arrived, without rerunning x."
#[test]
fn c30_1_paused_after_x_holds_its_arrays_and_the_resume_sends_them_in_one_wave() {
    let c = c30_build();
    let lock = c.p.pause(None);
    let paused = c.t.during(|| {
        c.a.set(2);
        c.a.set(3);
    });
    assert_eq!(
        paused,
        ["s <- p: [PENDING, RESOLVED]", "s <- p: [PENDING, RESOLVED]"],
        "p sends no value while paused"
    );
    assert_eq!(c.x_runs.get(), 2, "x keeps computing while paused");
    assert_eq!(c.x.cache(), Some(30));
    c.d_runs.borrow_mut().clear();
    let resumed = c.t.during(|| c.p.resume(&lock));
    assert_eq!(
        resumed,
        ["s <- p: [PENDING, DATA(20)]", "s <- p: [PENDING, DATA(30)]"]
    );
    assert_eq!(
        *c.d_runs.borrow(),
        [vec![vec![20], vec![30]]],
        "one wave: p's dependent runs once on both arrays"
    );
    assert_eq!(c.x_runs.get(), 2, "the resume does not rerun x");
}

/// C-30 — "Both re-pauses are sets of the lock state with a function that apply after
/// the resume wave, both locks are held, and the DATA from a = 4 stays held after one of
/// them is resumed."
#[test]
fn c30_2_two_re_pauses_from_the_sink_apply_after_the_resume_wave_and_both_hold() {
    let c = c30_build();
    let armed = Rc::new(Cell::new(false));
    let taken: Log = Rc::default();
    let locks_in_callback: Rc<RefCell<Vec<Option<Value>>>> = Rc::default();
    let _pauser = {
        cl!(armed, taken, locks_in_callback);
        let p = c.p.clone();
        c.p.node.subscribe(move |msgs: &[Message<AnyValue>]| {
            if armed.get() && msgs.iter().any(|m| matches!(m, Message::Data(_))) {
                armed.set(false);
                let first = p.pause(None);
                let second = p.pause(None);
                taken.borrow_mut().extend([first, second]);
                locks_in_callback.borrow_mut().push(p.locks.cache());
            }
        })
    };
    let lock = c.p.pause(None);
    c.a.set(2);
    c.a.set(3);
    armed.set(true);
    let resumed = c.t.during(|| c.p.resume(&lock));
    assert_eq!(
        resumed[..2],
        ["s <- p: [PENDING, DATA(20)]", "s <- p: [PENDING, DATA(30)]"],
        "the re-pauses do not stop the resume wave"
    );
    assert!(
        resumed[2..]
            .iter()
            .all(|l| l == "s <- p: [PENDING, RESOLVED]"),
        "after the resume wave only the re-pause waves: {resumed:?}"
    );
    assert_eq!(
        *locks_in_callback.borrow(),
        [Some(json!([]))],
        "the re-pauses are queued sets, not applied in the callback"
    );
    let taken = taken.borrow().clone();
    assert_eq!(taken.len(), 2);
    assert_ne!(taken[0], taken[1]);
    assert_eq!(c.p.locks.cache(), Some(json!(taken)), "both locks are held");
    assert_eq!(c.t.during(|| c.a.set(4)), ["s <- p: [PENDING, RESOLVED]"]);
    assert_eq!(
        c.t.during(|| c.p.resume(&taken[0])),
        ["s <- p: [PENDING, RESOLVED]"],
        "the DATA from a = 4 stays held after one lock is resumed"
    );
    assert_eq!(
        c.t.during(|| c.p.resume(&taken[1])),
        ["s <- p: [PENDING, DATA(40)]"]
    );
}

/// C-30 — "Resuming a lock nobody holds writes nothing and starts no wave."
#[test]
fn c30_3_resuming_a_lock_nobody_holds_writes_nothing_and_starts_no_wave() {
    let c = c30_build();
    let _l = c.t.sub("l", "p/locks", c.p.locks.node());
    assert!(c.t.during(|| c.p.resume("nobody")).is_empty());
    assert_eq!(c.p.locks.cache(), Some(json!([])));
    let lock = c.p.pause(None);
    assert!(c.t.during(|| c.p.resume("nobody")).is_empty());
    assert_eq!(c.p.locks.cache(), Some(json!([lock])));
}

/// C-30 — "The handle releases the lock that was only in the lock state: the lock state
/// is the only copy."
#[test]
fn c30_4_the_handle_releases_a_lock_that_was_only_in_the_lock_state() {
    let c = c30_build();
    c.p.locks.set(json!(["restored#1"]));
    c.a.set(2);
    let out = c.t.during(|| c.p.resume("restored#1"));
    assert_eq!(c.p.locks.cache(), Some(json!([])));
    assert_eq!(out, ["s <- p: [PENDING, DATA(20)]"]);
}

/// C-30 — "The INVALIDATE passes at once and discards what was held before it; x, built
/// with the manual INVALIDATE policy, sees it once and the resume does not hand it to x
/// again."
#[test]
fn c30_5_an_invalidate_passes_at_once_discards_what_was_held_and_x_sees_it_once() {
    let c = c30_build();
    let lock = c.p.pause(None);
    c.a.set(2);
    assert_eq!(
        c.t.during(|| c.a.invalidate()),
        ["s <- p: [PENDING, INVALIDATE]"]
    );
    assert_eq!(c.x_hooks.get(), 1);
    c.a.set(5);
    assert_eq!(
        c.t.during(|| c.p.resume(&lock)),
        ["s <- p: [PENDING, DATA(50)]"],
        "the DATA 20 held before the INVALIDATE is discarded"
    );
    assert_eq!(c.x_hooks.get(), 1, "the resume does not hand it to x again");
}

/// C-30 — "src's function runs at activation to read the lock and starts no work; its
/// sink gets [START], and after the resume src's work starts."
#[test]
fn c30_6_a_source_paused_before_its_first_activation_starts_no_work_until_resume() {
    let g = graph();
    let control = pause_locks(&g, "src");
    let runs = Rc::new(Cell::new(0));
    let work = Rc::new(Cell::new(0));
    let src = {
        cl!(runs, work);
        g.node_opts::<String, _>(
            vec![control.locks.erased()],
            move |ctx: &Ctx| {
                runs.set(runs.get() + 1);
                if is_paused(&ctx.dep(0)) {
                    return;
                }
                work.set(work.get() + 1);
                ctx.down(vec![sdata("first")]);
            },
            named("src"),
        )
    };
    let lock = control.pause(None);
    let t = Trace::default();
    let mut s = None;
    assert_eq!(
        t.during(|| s = Some(t.sub("s", "src", &src))),
        ["s <- src: [START]"]
    );
    assert_eq!(runs.get(), 1, "the function runs at activation");
    assert_eq!(work.get(), 0, "and starts no work");
    assert_eq!(
        t.during(|| control.resume(&lock)),
        ["s <- src: [PENDING, DATA(\"first\")]"]
    );
    assert_eq!(work.get(), 1, "after the resume src's work starts");
}

/// C-30 — "Work started before the pause may still publish while paused."
#[test]
fn c30_7_work_started_before_the_pause_may_still_publish_while_paused() {
    let g = graph();
    let control = pause_locks(&g, "src");
    let pending: Rc<RefCell<Option<DeferredCtx>>> = Rc::default();
    let src = {
        cl!(pending);
        g.node_opts::<String, _>(
            vec![control.locks.erased()],
            move |ctx: &Ctx| {
                if is_paused(&ctx.dep(0)) || pending.borrow().is_some() {
                    return;
                }
                *pending.borrow_mut() = Some(ctx.defer());
            },
            named("src"),
        )
    };
    let t = Trace::default();
    let _s = t.sub("s", "src", &src);
    let _lock = control.pause(None);
    let later = pending.borrow().clone().expect("src started its work");
    assert_eq!(
        t.during(|| later.down(vec![sdata("late")])),
        ["s <- src: [PENDING, DATA(\"late\")]"]
    );
}

/// C-30 — "Unpaused, the pausable after a sends [PENDING, DATA, COMPLETE] and [PENDING,
/// DATA, ERROR], the terminal in the array of the value written with it; paused, only
/// the terminal goes out, and what was held is discarded."
#[test]
fn c30_8_a_value_and_a_terminal_in_one_batch_unpaused_and_paused() {
    for (error, shown) in [(false, "COMPLETE"), (true, "ERROR(boom)")] {
        let end = |a: &State<i32>| {
            if error {
                a.error("boom");
            } else {
                a.complete();
            }
        };
        let g = graph();
        let a = g.state_opts(0i32, named("a"));
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let t = Trace::default();
        let _s = t.sub("s", "p", &p.node);
        let out = t.during(|| {
            g.batch(|| {
                a.set(5);
                end(&a);
                ok()
            })
            .unwrap();
        });
        assert_eq!(out, [format!("s <- p: [PENDING, DATA(5), {shown}]")]);

        let g = graph();
        let a = g.state_opts(0i32, named("a"));
        let p = pausable(&g, &a, PausableOpts::named("p"));
        let t = Trace::default();
        let _s = t.sub("s", "p", &p.node);
        let lock = p.pause(None);
        a.set(4);
        let out = t.during(|| {
            g.batch(|| {
                a.set(5);
                end(&a);
                ok()
            })
            .unwrap();
        });
        assert_eq!(out, [format!("s <- p: [PENDING, {shown}]")]);
        assert!(
            t.during(|| p.resume(&lock)).is_empty(),
            "what was held is discarded"
        );
        assert_eq!(p.node.cache(), Some(0));
        assert_ne!(output(&p.node), OutputStatus::Open);
    }
}

// ── C-31 ────────────────────────────────────────────────────────────────────

/// C-31 — "The state keeps its value across close, and the write queued behind the close
/// still applies."
#[test]
fn c31_1_a_state_keeps_its_value_across_close_and_a_write_queued_behind_it_applies() {
    let g = graph();
    let s = g.state_opts(20i32, named("s"));
    let trig = g.state_opts(0i32, named("trig"));
    let t = Trace::default();
    let o: Rc<RefCell<Option<Unsub>>> = Rc::new(RefCell::new(Some(t.sub("o", "s", &s))));
    let seen: Rc<RefCell<Vec<Option<i32>>>> = Rc::default();
    let _ot = {
        cl!(o, s, seen);
        trig.subscribe(move |msgs: &[Message<AnyValue>]| {
            if !matches!(msgs.first(), Some(Message::Pending)) {
                return;
            }
            if let Some(unsub) = o.borrow_mut().take() {
                unsub();
            }
            let seen = seen.clone();
            s.set(StateWrite::from_fn(move |v: Option<&i32>| {
                seen.borrow_mut().push(v.copied());
                Some(30)
            }));
        })
    };
    let out = t.during(|| trig.set(1));
    assert!(out.is_empty(), "the close came first: {out:?}");
    assert_eq!(
        *seen.borrow(),
        [Some(20)],
        "the queued write sees the value kept across the close"
    );
    assert_eq!(
        s.cache(),
        Some(30),
        "the write queued behind the close applies"
    );
    let mut again = None;
    assert_eq!(
        t.during(|| again = Some(t.sub("o", "s", &s))),
        ["o <- s: [START, DATA(30)]"]
    );
}

/// C-31 — "After COMPLETE the state is sealed: the queued write is dropped before it
/// changes anything and reported to the host reporter, and a new subscriber receives
/// [START, DATA, COMPLETE] with the sealed value."
#[test]
fn c31_2_a_terminal_seals_the_state_and_a_write_queued_behind_it_is_dropped_and_reported() {
    let reports: Rc<RefCell<Vec<HostFailure>>> = Rc::default();
    let g = {
        cl!(reports);
        graph_opts(
            GraphOptions::default()
                .with_report(move |f: &HostFailure| reports.borrow_mut().push(f.clone())),
        )
    };
    let s = g.state_opts(20i32, named("s"));
    let trig = g.state_opts(0i32, named("trig"));
    let t = Trace::default();
    let _o = t.sub("o", "s", &s);
    let _ot = {
        cl!(s);
        trig.subscribe(move |msgs: &[Message<AnyValue>]| {
            if !matches!(msgs.first(), Some(Message::Pending)) {
                return;
            }
            s.complete();
            s.set(40);
        })
    };
    let out = t.during(|| trig.set(1));
    assert!(
        out.iter().all(|l| !l.contains("DATA(40)")),
        "the queued write changes nothing: {out:?}"
    );
    assert_eq!(s.cache(), Some(20));
    assert_eq!(output(&s), OutputStatus::Completed);
    assert_eq!(
        reports.borrow().len(),
        1,
        "the dropped write is reported: {:?}",
        reports
            .borrow()
            .iter()
            .map(|f| format!("{}: {}", f.source, f.error))
            .collect::<Vec<_>>()
    );
    let mut late = None;
    assert_eq!(
        t.during(|| late = Some(t.sub("o2", "s", &s))),
        ["o2 <- s: [START, DATA(20), COMPLETE]"]
    );
}

/// C-31 — "p's lock stays in its lock state after o leaves, so o's new subscription
/// receives [START] only, and the resume sends [PENDING, DATA 30]."
#[test]
fn c31_3_a_pause_lock_outlives_the_pausables_close() {
    let g = graph();
    let s = g.state_opts(20i32, named("s"));
    let p = pausable(&g, &s, PausableOpts::named("p"));
    let t = Trace::default();
    let o = t.sub("o", "p", &p.node);
    let lock = p.pause(None);
    s.set(30);
    o();
    assert_eq!(p.locks.cache(), Some(json!([lock])), "the lock stays");
    let mut again = None;
    assert_eq!(
        t.during(|| again = Some(t.sub("o", "p", &p.node))),
        ["o <- p: [START]"]
    );
    assert_eq!(
        t.during(|| p.resume(&lock)),
        ["o <- p: [PENDING, DATA(30)]"]
    );
}

/// C-31 — "q passes the COMPLETE at once and discards the DATA 30 held with it; the
/// resume sends nothing, and q's retained value stays the one it had before the pause."
#[test]
fn c31_4_a_terminal_passes_a_paused_pausable_and_discards_the_data_held_with_it() {
    let g = graph();
    let slot: Rc<RefCell<Option<DeferredCtx>>> = Rc::default();
    let src = {
        cl!(slot);
        g.producer_opts::<i32, _>(
            move |ctx: &Ctx| {
                *slot.borrow_mut() = Some(ctx.defer());
                ctx.down(vec![data(20)]);
            },
            named("src"),
        )
    };
    let q = pausable(&g, &src, PausableOpts::named("q"));
    let t = Trace::default();
    let _o = t.sub("o", "q", &q.node);
    assert_eq!(q.node.cache(), Some(20));
    let lock = q.pause(None);
    let later = slot.borrow().clone().unwrap();
    assert_eq!(
        t.during(|| later.down(vec![data(30), Message::Complete])),
        ["o <- q: [PENDING, COMPLETE]"]
    );
    assert!(
        t.during(|| q.resume(&lock)).is_empty(),
        "the resume sends nothing"
    );
    assert_eq!(q.node.cache(), Some(20));
    assert_eq!(output(&q.node), OutputStatus::Completed);
}

// ── C-32 ────────────────────────────────────────────────────────────────────

type Joins = Rc<RefCell<Vec<Vec<bool>>>>;

/// State a (0), holder h after a with a sink s and the service, and a dependent j of
/// [a, h's demand state, h] that records which of them gave it input in each run.
struct C32 {
    g: Graph,
    a: State<i32>,
    h: Pullable<String>,
    seen: Seen,
    t: Trace,
    joins: Joins,
    subs: Vec<Unsub>,
}

fn c32_build() -> C32 {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let seen: Seen = Rc::default();
    let h = pullable::<i32, String>(&g, &a, service(seen.clone()), PullableOpts::named("h"));
    let t = Trace::default();
    let s = t.sub("s", "h", &h.node);
    let joins: Joins = Rc::default();
    let j = {
        cl!(joins);
        g.node_opts::<(), _>(
            vec![a.erased(), h.demand.erased(), h.node.erased()],
            move |ctx: &Ctx| {
                joins.borrow_mut().push(
                    ctx.deps()
                        .map(|d| {
                            d.invalidated()
                                || d.terminal().is_some()
                                || d.raw_waves().iter().any(|w| !w.is_empty())
                        })
                        .collect(),
                );
            },
            named("j").with_node(NodeOpts {
                invalidate: Manual,
                complete: Manual,
                error: Manual,
                ..NodeOpts::default()
            }),
        )
    };
    let js = j.subscribe(|_| {});
    joins.borrow_mut().clear();
    C32 {
        g,
        a,
        h,
        seen,
        t,
        joins,
        subs: vec![s, js],
    }
}

/// C-32 — "Between pulls h's sink receives nothing, not even PENDING. The pull runs the
/// service once with every array held since the last INVALIDATE and params p1; what it
/// sends is a later wave."
#[test]
fn c32_1_quiet_between_pulls_and_a_pull_serves_once_as_a_later_wave() {
    let c = c32_build();
    let between = c.t.during(|| {
        c.a.set(1);
        c.a.set(2);
    });
    assert!(between.is_empty(), "not even PENDING: {between:?}");
    assert!(c.seen.borrow().is_empty());
    c.joins.borrow_mut().clear();
    let out = c.t.during(|| c.h.pull(json!("p1")));
    assert_eq!(out, ["s <- h: [PENDING, DATA(\"p1:0,1,2\")]"]);
    assert_eq!(
        *c.seen.borrow(),
        [(vec![vec![0], vec![1], vec![2]], json!("p1"))]
    );
    assert_eq!(
        *c.joins.borrow(),
        [vec![false, true, false], vec![false, false, true]],
        "the service's output is a later wave than the pull"
    );
}

/// C-32 — "A pull with nothing new still runs the service, and if it sends nothing
/// nothing goes out."
#[test]
fn c32_2_a_pull_with_nothing_new_runs_the_service_and_a_silent_service_sends_nothing() {
    let c = c32_build();
    c.h.pull(json!("p1"));
    assert_eq!(c.seen.borrow().len(), 1);
    let out = c.t.during(|| c.h.pull(json!("again")));
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        c.seen.borrow().last().cloned(),
        Some((vec![], json!("again"))),
        "the service ran"
    );
    assert_eq!(c.seen.borrow().len(), 2);
}

/// C-32 — "The two pulls in one batch are served once, after the commit, with p3"
#[test]
fn c32_3_two_pulls_in_one_batch_are_served_once_after_the_commit_with_the_latest() {
    let c = c32_build();
    c.a.set(1);
    let in_body = Rc::new(Cell::new(usize::MAX));
    let out = c.t.during(|| {
        c.g.batch(|| {
            c.h.pull(json!("p2"));
            c.h.pull(json!("p3"));
            in_body.set(c.seen.borrow().len());
            ok()
        })
        .unwrap();
    });
    assert_eq!(in_body.get(), 0, "nothing is served before the commit");
    assert_eq!(*c.seen.borrow(), [(vec![vec![0], vec![1]], json!("p3"))]);
    assert_eq!(out, ["s <- h: [PENDING, DATA(\"p3:0,1\")]"]);
}

/// C-32 — "the throwing batch serves nothing."
#[test]
fn c32_4_a_pull_in_a_throwing_batch_serves_nothing() {
    let c = c32_build();
    c.a.set(1);
    let out = c.t.during(|| {
        let failed = c.g.batch(|| {
            c.h.pull(json!("lost"));
            Err::<(), _>("boom")
        });
        assert_eq!(failed, Err("boom"));
    });
    assert!(out.is_empty(), "{out:?}");
    assert!(c.seen.borrow().is_empty());
}

/// C-32 — "The pull at the inactive holder neither activates it nor is kept, so
/// activation serves nothing."
#[test]
fn c32_5_a_pull_at_an_inactive_holder_neither_activates_it_nor_is_kept() {
    let mut c = c32_build();
    c.h.pull(json!("p1"));
    let served = c.seen.borrow().len();
    for unsub in c.subs.drain(..) {
        unsub();
    }
    assert_eq!(c.h.node.status().lifecycle, Lifecycle::Inactive);
    c.h.pull(json!("early"));
    assert_eq!(
        c.h.node.status().lifecycle,
        Lifecycle::Inactive,
        "the pull does not activate h"
    );
    let mut s = None;
    let out = c.t.during(|| s = Some(c.t.sub("s", "h", &c.h.node)));
    assert_eq!(c.seen.borrow().len(), served, "activation serves nothing");
    assert_eq!(out.len(), 1, "{out:?}");
    assert!(out[0].starts_with("s <- h: [START"), "{out:?}");
}

/// C-32 — "The INVALIDATE discards what was held and reaches the sink as the holder's
/// output, a later wave."
#[test]
fn c32_6_an_invalidate_discards_what_was_held_and_reaches_the_sink_as_a_later_wave() {
    let c = c32_build();
    c.h.pull(json!("p0"));
    c.a.set(1);
    c.joins.borrow_mut().clear();
    assert_eq!(
        c.t.during(|| c.a.invalidate()),
        ["s <- h: [PENDING, INVALIDATE]"]
    );
    assert_eq!(
        *c.joins.borrow(),
        [vec![true, false, false], vec![false, false, true]],
        "the holder's INVALIDATE is a later wave than a's"
    );
    c.a.set(2);
    c.seen.borrow_mut().clear();
    c.h.pull(json!("p1"));
    assert_eq!(*c.seen.borrow(), [(vec![vec![2]], json!("p1"))]);
}

/// C-32 — "A resume without a pull neither runs the second holder nor flushes what it
/// holds."
#[test]
fn c32_7_a_resume_without_a_pull_neither_runs_the_second_holder_nor_flushes_it() {
    let g = graph();
    let b = g.state_opts(0i32, named("b"));
    let p = pausable(&g, &b, PausableOpts::named("p"));
    let seen: Seen = Rc::default();
    let h2 = pullable::<i32, String>(
        &g,
        &p.node,
        service(seen.clone()),
        PullableOpts::named("h2"),
    );
    let t = Trace::default();
    let _s = t.sub("s2", "h2", &h2.node);
    let lock = p.pause(None);
    b.set(1);
    assert!(t.during(|| p.resume(&lock)).is_empty());
    assert!(seen.borrow().is_empty(), "the resume runs no service");
    assert_eq!(
        t.during(|| h2.pull(json!("p"))),
        ["s2 <- h2: [PENDING, DATA(\"p:0,1\")]"],
        "what it holds was not flushed"
    );
}

/// C-32 — "A later subscriber receives the last served value in its START."
#[test]
fn c32_8_a_later_subscriber_receives_the_last_served_value_in_its_start() {
    let c = c32_build();
    c.a.set(1);
    c.h.pull(json!("p1"));
    let mut late = None;
    assert_eq!(
        c.t.during(|| late = Some(c.t.sub("late", "h", &c.h.node))),
        ["late <- h: [START, DATA(\"p1:0,1\")]"]
    );
}

/// C-32 — "The request already in the demand state counts as served at activation; the
/// pull after it is numbered 6, from the state's value, and is served."
#[test]
fn c32_9_a_request_already_in_the_demand_state_counts_as_served_at_activation() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let seen: Seen = Rc::default();
    let h = pullable::<i32, String>(&g, &a, service(seen.clone()), PullableOpts::named("h"));
    h.demand.set(json!({ "seq": 5, "params": "old" }));
    let t = Trace::default();
    let mut s = None;
    let start = t.during(|| s = Some(t.sub("s", "h", &h.node)));
    assert_eq!(start, ["s <- h: [START]"]);
    assert!(seen.borrow().is_empty(), "request 5 counts as served");
    assert_eq!(
        t.during(|| h.pull(json!("p"))),
        ["s <- h: [PENDING, DATA(\"p:0\")]"]
    );
    assert_eq!(h.demand.cache(), Some(json!({ "seq": 6, "params": "p" })));
    assert_eq!(*seen.borrow(), [(vec![vec![0]], json!("p"))]);
}

/// C-32 — "The INVALIDATE of the demand state sends nothing, serves nothing and discards
/// nothing: the pull after it is served with what was held, and so is the next, also
/// when the INVALIDATE and the pull are in one batch. Made while h is inactive it
/// changes nothing: activation serves nothing and the pull after it is served."
#[test]
fn c32_10_an_invalidate_of_the_demand_state_is_no_pull_and_discards_nothing() {
    let mut c = c32_build();
    c.h.pull(json!("p1"));
    c.a.set(1);
    assert!(
        c.t.during(|| c.h.demand.invalidate()).is_empty(),
        "sends nothing"
    );
    assert_eq!(c.seen.borrow().len(), 1, "serves nothing");
    assert_eq!(
        c.t.during(|| c.h.pull(json!("p2"))),
        ["s <- h: [PENDING, DATA(\"p2:1\")]"],
        "discards nothing"
    );
    assert!(c.t.during(|| c.h.pull(json!("p3"))).is_empty());
    assert_eq!(
        c.seen.borrow().last().cloned(),
        Some((vec![], json!("p3"))),
        "the next pull is served too"
    );
    c.a.set(2);
    let out = c.t.during(|| {
        c.g.batch(|| {
            c.h.demand.invalidate();
            c.h.pull(json!("p4"));
            ok()
        })
        .unwrap();
    });
    assert_eq!(out, ["s <- h: [PENDING, DATA(\"p4:2\")]"]);
    for unsub in c.subs.drain(..) {
        unsub();
    }
    let served = c.seen.borrow().len();
    c.h.demand.invalidate();
    let mut s = None;
    c.t.during(|| s = Some(c.t.sub("s", "h", &c.h.node)));
    assert_eq!(c.seen.borrow().len(), served, "activation serves nothing");
    c.h.pull(json!("p5"));
    assert_eq!(c.seen.borrow().len(), served + 1);
    assert_eq!(c.seen.borrow().last().unwrap().1, json!("p5"));
}

// ── C-43 ────────────────────────────────────────────────────────────────────

/// State a (1); u over a, whose setup opens a resource; restart owner r with its inner
/// at r/inner over u.
struct C43 {
    g: Graph,
    clock: Clock,
    a: State<Value>,
    r: Restartable<Value>,
    opens: Log,
    starts: Rc<Cell<u32>>,
}

fn c43_build(
    f: impl Fn(&Ctx) + 'static,
    numbered: bool,
    rounds: usize,
    policy: RestartRetry,
) -> C43 {
    let clock = Clock::default();
    let g = clocked(&clock);
    let a = g.state_opts(json!(1), named("a"));
    let opens: Log = Rc::default();
    let owner: Rc<RefCell<Option<Node<Value>>>> = Rc::default();
    let u = g.node_opts::<Value, _>(
        vec![a.erased()],
        forward,
        named("u").with_node(NodeOpts {
            setup: Some(open_setup(opens.clone(), owner.clone())),
            recipe: Some(json!({ "ref": "open" })),
            ..NodeOpts::default()
        }),
    );
    let starts = Rc::new(Cell::new(0));
    let r = restartable::<Value>(
        &g,
        RestartableOpts {
            deps: vec![u.erased()],
            f: Rc::new(f),
            setup: Some(if numbered {
                numbering(&starts)
            } else {
                counting(&starts)
            }),
            recipe: Some(json!({ "ref": "fwd" })),
            rounds,
            retry: policy,
            name: Some("r".into()),
        },
    );
    *owner.borrow_mut() = Some(r.node.clone());
    C43 {
        g,
        clock,
        a,
        r,
        opens,
        starts,
    }
}

fn numbered_value(n: u32) -> Message<AnyValue> {
    Message::Data(Rc::new(json!(n)) as AnyValue)
}

fn instance(ctx: &Ctx) -> u32 {
    *ctx.state_get::<u32>()
        .expect("the setup numbered this instance")
}

/// C-43 — "s receives the inner's values from both rounds and one COMPLETE, after the
/// second completion only; u opens once and closes once, when r ends, since r holds it
/// ahead of the inner; no terminal reaches s while a restart is possible."
#[test]
fn c43_1_two_rounds_one_complete_and_u_opens_once_and_closes_when_r_ends() {
    let c = c43_build(
        |ctx: &Ctx| ctx.down(vec![numbered_value(instance(ctx)), Message::Complete]),
        true,
        2,
        RestartRetry::default(),
    );
    let t = Trace::default();
    let _s = t.sub("s", "r", &c.r.node);
    assert_eq!(c.starts.get(), 2, "the inner completed twice");
    assert_eq!(t.datas("s <- r"), ["1", "2"], "values from both rounds");
    assert_eq!(t.terminals("s <- r"), ["COMPLETE"], "one COMPLETE");
    assert_eq!(
        t.msgs("s <- r").last().map(String::as_str),
        Some("COMPLETE"),
        "after the second completion only"
    );
    assert_eq!(output(&c.r.node), OutputStatus::Completed);
    assert_eq!(
        *c.opens.borrow(),
        ["open", "close: r completed"],
        "u opens once and closes once, when r ends"
    );
}

/// C-43 — "The first ERROR is retried after the delay, the count starts again in the
/// next round, and the second ERROR of that round ends r with that ERROR."
#[test]
fn c43_2_an_error_is_retried_after_the_delay_and_the_count_starts_again_each_round() {
    let c = c43_build(
        |ctx: &Ctx| match instance(ctx) {
            1 => ctx.down(vec![Message::error("e1")]),
            2 => ctx.down(vec![numbered_value(2), Message::Complete]),
            3 => ctx.down(vec![Message::error("e3")]),
            4 => ctx.down(vec![Message::error("e4")]),
            n => ctx.down(vec![numbered_value(n)]),
        },
        true,
        2,
        retry(2, 100.0),
    );
    let t = Trace::default();
    let _s = t.sub("s", "r", &c.r.node);
    assert_eq!((c.starts.get(), c.clock.running()), (1, 1));
    c.clock.advance(99);
    assert_eq!(c.starts.get(), 1, "not before the delay");
    c.clock.advance(1);
    assert_eq!(
        c.starts.get(),
        3,
        "retried; completed; round 2 started and failed"
    );
    assert_eq!(
        output(&c.r.node),
        OutputStatus::Open,
        "the count started again"
    );
    assert_eq!(c.clock.running(), 1);
    c.clock.advance(100);
    assert_eq!(c.starts.get(), 4);
    assert_eq!(output(&c.r.node), OutputStatus::Errored);
    assert_eq!(t.terminals("s <- r"), ["ERROR(e4)"]);
    assert_eq!(t.datas("s <- r"), ["2"]);
}

/// C-43 — "The topology description is unchanged across attempts and t receives START at
/// each attempt."
#[test]
fn c43_3_the_description_is_unchanged_across_attempts_and_the_inners_sink_gets_start() {
    let c = c43_build(fwd_inner, false, 1, retry(3, 100.0));
    let t = Trace::default();
    let _s = t.sub("s", "r", &c.r.node);
    let _t = t.sub("t", "r/inner", &c.r.inner);
    let before = c.g.describe();
    let starts_in = |lines: &[String]| {
        lines
            .iter()
            .filter(|l| l.starts_with("t <- r/inner: [START"))
            .count()
    };
    for _ in 0..2 {
        let out = t.during(|| c.r.restart());
        assert_eq!(starts_in(&out), 1, "{out:?}");
        assert_eq!(c.g.describe(), before);
    }
    c.a.set(json!("bad"));
    c.a.set(json!(2));
    let out = t.during(|| c.clock.advance(100));
    assert_eq!(starts_in(&out), 1, "a retry is an attempt too: {out:?}");
    assert_eq!(c.g.describe(), before);
}

/// C-43 — "The request on a live inner starts a fresh one without releasing a" and "The
/// restart state holds no value before the first request, which writes 1."
#[test]
fn c43_4_a_request_on_a_live_inner_starts_a_fresh_one_without_releasing_a() {
    let c = c43_build(fwd_inner, false, 1, RestartRetry::default());
    assert_eq!(c.r.restart_state.cache(), None);
    let _s = c.r.node.subscribe(|_| {});
    assert_eq!(c.starts.get(), 1);
    c.r.restart();
    assert_eq!(c.r.restart_state.cache(), Some(json!(1)));
    assert_eq!(c.starts.get(), 2, "a fresh inner");
    assert_eq!(*c.opens.borrow(), ["open"], "u, and so a, was not released");
}

/// C-43 — "the resubscription starts exactly one fresh inner, the old request being
/// served already and no other sink holding the inner"
#[test]
fn c43_5_a_resubscription_starts_exactly_one_fresh_inner() {
    let c = c43_build(fwd_inner, false, 1, RestartRetry::default());
    let s = c.r.node.subscribe(|_| {});
    c.r.restart();
    assert_eq!(c.starts.get(), 2);
    s();
    let _s = c.r.node.subscribe(|_| {});
    assert_eq!(c.starts.get(), 3);
}

/// C-43 — "the request made while r was inactive starts nothing beyond the fresh inner of
/// the next activation, and the request after it starts one attempt."
#[test]
fn c43_6_a_request_made_while_r_was_inactive_starts_nothing_more() {
    let c = c43_build(fwd_inner, false, 1, RestartRetry::default());
    let s = c.r.node.subscribe(|_| {});
    c.r.restart();
    s();
    let before = c.starts.get();
    c.r.restart();
    assert_eq!(c.starts.get(), before);
    let _s = c.r.node.subscribe(|_| {});
    assert_eq!(
        c.starts.get(),
        before + 1,
        "only the fresh inner of the activation"
    );
    c.r.restart();
    assert_eq!(c.starts.get(), before + 2);
    assert_eq!(c.r.restart_state.cache(), Some(json!(3)));
}

/// C-43 — "A retry pending when the request started another attempt is dropped and does
/// not replace it"
#[test]
fn c43_7_a_retry_pending_when_a_request_started_another_attempt_is_dropped() {
    let c = c43_build(fwd_inner, false, 1, retry(2, 100.0));
    let t = Trace::default();
    let _s = t.sub("s", "r", &c.r.node);
    c.a.set(json!("bad"));
    assert_eq!((c.starts.get(), c.clock.running()), (1, 1));
    c.a.set(json!(2));
    c.r.restart();
    assert_eq!(c.starts.get(), 2);
    assert_eq!(t.datas("s <- r"), ["1", "2"]);
    let out = t.during(|| c.clock.advance(100));
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(c.starts.get(), 2, "the dropped retry replaced nothing");
    assert_eq!(output(&c.r.node), OutputStatus::Open);
}

/// C-43 — "a retry pending when r's lifetime closed is dropped, and the new activation
/// starts a fresh inner" and "A retry's timer is cleared when r's lifetime closes."
#[test]
fn c43_8_a_retry_pending_when_rs_lifetime_closed_is_dropped_and_its_timer_cleared() {
    let c = c43_build(fwd_inner, false, 1, retry(2, 100.0));
    let t = Trace::default();
    let s = t.sub("s", "r", &c.r.node);
    c.a.set(json!("bad"));
    assert_eq!(c.clock.running(), 1);
    c.clock.advance(50);
    s();
    assert_eq!(c.clock.running(), 0, "the timer is cleared");
    c.a.set(json!(3));
    let before = c.starts.get();
    let _s = t.sub("s", "r", &c.r.node);
    assert_eq!(
        c.starts.get(),
        before + 1,
        "the new activation starts a fresh inner"
    );
    let out = t.during(|| c.clock.advance(100));
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(c.starts.get(), before + 1, "the old retry is dropped");
    assert_eq!(output(&c.r.node), OutputStatus::Open);
}

/// C-43 — "When a completes while a retry waits, no inner is started over it and r ends
/// with the inner's ERROR"
#[test]
fn c43_9_when_a_completes_while_a_retry_waits_r_ends_with_the_inners_error() {
    let c = c43_build(fwd_inner, false, 1, retry(2, 100.0));
    let t = Trace::default();
    let _s = t.sub("s", "r", &c.r.node);
    c.a.set(json!("bad"));
    c.a.complete();
    c.clock.advance(100);
    assert_eq!(c.starts.get(), 1, "no inner is started");
    assert_eq!(output(&c.r.node), OutputStatus::Errored);
    assert_eq!(t.terminals("s <- r"), ["ERROR(bad)"]);
}

/// C-43 — "when a completes while the inner is live, r ends with the inner's COMPLETE."
#[test]
fn c43_10_when_a_completes_while_the_inner_is_live_r_ends_with_its_complete() {
    let c = c43_build(fwd_inner, false, 2, RestartRetry::default());
    let t = Trace::default();
    let _s = t.sub("s", "r", &c.r.node);
    c.a.complete();
    assert_eq!(output(&c.r.node), OutputStatus::Completed);
    assert_eq!(t.terminals("s <- r"), ["COMPLETE"]);
    assert_eq!(c.starts.get(), 1);
}

/// C-43 — "The restored request counts as served at activation; the request after it
/// writes 2, from the state's value, and starts a fresh inner."
#[test]
fn c43_11_a_request_already_in_the_restart_state_counts_as_served_at_activation() {
    let c = c43_build(fwd_inner, false, 1, RestartRetry::default());
    c.r.restart_state.set(json!(1));
    let _s = c.r.node.subscribe(|_| {});
    assert_eq!(c.starts.get(), 1, "request 1 starts nothing");
    c.r.restart();
    assert_eq!(c.r.restart_state.cache(), Some(json!(2)));
    assert_eq!(c.starts.get(), 2);
}

/// C-43 — "The owner brought back while a retry waited starts no inner at its
/// activation: it waits that retry's delay in full, counts no further failure, and then
/// starts one fresh inner; when a completed meanwhile it makes no attempt and ends with
/// the inner's ERROR."
#[test]
fn c43_12_an_owner_restored_while_a_retry_waited_waits_its_delay_in_full() {
    let c = c43_build(fwd_inner, false, 2, retry(2, 100.0));
    let _s = c.r.node.subscribe(|_| {});
    c.a.set(json!("bad"));
    let saved = private_state(&c.g, "r");
    assert_eq!(
        (saved["waiting"].clone(), saved["failures"].clone()),
        (json!(true), json!(1))
    );
    let cp = c.g.checkpoint().unwrap();

    let clock = Clock::default();
    let starts = Rc::new(Cell::new(0));
    let r = restore_with(
        cp.clone(),
        &clock,
        registry(&starts, &Rc::default(), &Rc::default()),
    );
    let rr = restartable_of::<Value>(&r, "r");
    found_state(&r, "a").set(json!(5));
    let t = Trace::default();
    let _rs = t.sub("s", "r", &rr.node);
    assert_eq!(starts.get(), 0, "no inner at its activation");
    assert_eq!(output(&rr.inner), OutputStatus::Errored);
    assert_eq!(private_state(&r, "r")["failures"], json!(1));
    assert_eq!(clock.running(), 1);
    let waited = t.during(|| clock.advance(99));
    assert!(waited.is_empty(), "{waited:?}");
    assert_eq!(starts.get(), 0);
    clock.advance(1);
    assert_eq!(starts.get(), 1, "one fresh inner after the full delay");
    assert_eq!(output(&rr.inner), OutputStatus::Open);
    assert_eq!(t.datas("s <- r").last().map(String::as_str), Some("5"));
    assert_eq!(
        private_state(&r, "r")["failures"],
        json!(1),
        "no further failure"
    );

    let clock = Clock::default();
    let starts = Rc::new(Cell::new(0));
    let r = restore_with(
        cp,
        &clock,
        registry(&starts, &Rc::default(), &Rc::default()),
    );
    let rr = restartable_of::<Value>(&r, "r");
    found_state(&r, "a").complete();
    let t = Trace::default();
    let _rs = t.sub("s", "r", &rr.node);
    clock.advance(100);
    assert_eq!(starts.get(), 0, "no attempt");
    assert_eq!(output(&rr.node), OutputStatus::Errored);
    assert_eq!(t.terminals("s <- r"), ["ERROR(bad)"]);
}

/// C-43 — "The owner restored with a live inner and no recorded retry, whose inner fails
/// at that first activation, counts that failure once and waits the delay, as an owner
/// never captured does; it neither ends at once nor starts an inner at once."
#[test]
fn c43_13_an_owner_restored_with_a_live_inner_that_fails_at_activation_waits_the_delay() {
    let c = c43_build(fwd_inner, false, 2, retry(2, 100.0));
    let _s = c.r.node.subscribe(|_| {});
    assert_eq!(private_state(&c.g, "r")["waiting"], json!(false));
    let cp = c.g.checkpoint().unwrap();
    let clock = Clock::default();
    let starts = Rc::new(Cell::new(0));
    let r = restore_with(
        cp,
        &clock,
        registry(&starts, &Rc::default(), &Rc::default()),
    );
    let rr = restartable_of::<Value>(&r, "r");
    let ra = found_state(&r, "a");
    ra.set(json!("bad"));
    let _rs = rr.node.subscribe(|_| {});
    assert_eq!(
        output(&rr.node),
        OutputStatus::Open,
        "it does not end at once"
    );
    assert_eq!(output(&rr.inner), OutputStatus::Errored);
    assert_eq!(
        starts.get(),
        1,
        "the restored inner's own activation, no fresh inner"
    );
    assert_eq!(clock.running(), 1);
    let restored = private_state(&r, "r");
    assert_eq!(
        (restored["failures"].clone(), restored["waiting"].clone()),
        (json!(1), json!(true))
    );
    c.a.set(json!("bad"));
    assert_eq!(
        private_state(&c.g, "r"),
        restored,
        "as an owner never captured"
    );
    ra.set(json!(5));
    c.a.set(json!(5));
    clock.advance(99);
    c.clock.advance(99);
    assert_eq!(starts.get(), 1);
    clock.advance(1);
    c.clock.advance(1);
    assert_eq!(starts.get(), 2, "the retry after the delay");
    assert_eq!(output(&rr.inner), OutputStatus::Open);
    assert_eq!(private_state(&c.g, "r"), private_state(&r, "r"));
}

// ── C-45 ────────────────────────────────────────────────────────────────────

const SAVED: &str = "[[[1]],[[2]],[[3]]]";

/// State a and history h over a, subscribed and fed 2 and 3 after a = 1, then captured.
struct C45 {
    g: Graph,
    a: State<Value>,
    h: Node<Vec<Vec<Vec<Value>>>>,
    t: Trace,
    cp: GraphCheckpoint,
    _k: Unsub,
}

fn c45_build() -> C45 {
    let g = graph();
    let a = g.state_opts(json!(1), named("a"));
    let h = history(&g, &a, 5, HistoryOpts::named("h"));
    let t = Trace::default();
    let k = t.sub("k", "h", &h);
    a.set(json!(2));
    a.set(json!(3));
    let cp = g.checkpoint().unwrap();
    C45 {
        g,
        a,
        h,
        t,
        cp,
        _k: k,
    }
}

fn c45_restore(cp: &GraphCheckpoint) -> (Graph, State<Value>, Node<Value>) {
    let r = restore_graph(
        cp.clone(),
        RestoreGraphOptions::new(default_restore_registry()),
    )
    .unwrap();
    let ra = found_state(&r, "a");
    let rh = r.find("h").unwrap().as_node::<Value>();
    (r, ra, rh)
}

fn list_of(h: &Node<Vec<Vec<Vec<Value>>>>) -> Option<String> {
    h.cache().map(|l| serde_json::to_string(&l).unwrap())
}

fn rlist_of(h: &Node<Value>) -> Option<String> {
    h.cache().map(|l| l.to_string())
}

/// C-45 — "The history node comes back with its saved list and goes on from it." and "On
/// every other step the original and the restored graph send the same arrays."
#[test]
fn c45_1_history_comes_back_with_its_saved_list_and_goes_on_from_it() {
    let c = c45_build();
    assert_eq!(list_of(&c.h).as_deref(), Some(SAVED));
    let (_r, ra, rh) = c45_restore(&c.cp);
    let rt = Trace::default();
    let mut rk = None;
    assert_eq!(
        rt.during(|| rk = Some(rt.sub("k", "h", &rh))),
        [format!("k <- h: [START, DATA({SAVED})]")]
    );
    for (v, list) in [
        (4, "[[[1]],[[2]],[[3]],[[4]]]"),
        (5, "[[[1]],[[2]],[[3]],[[4]],[[5]]]"),
    ] {
        let original = c.t.during(|| c.a.set(json!(v)));
        let restored = rt.during(|| ra.set(json!(v)));
        assert_eq!(restored, original);
        assert_eq!(restored, [format!("k <- h: [PENDING, DATA({list})]")]);
    }
}

/// C-45 — "It does not run at its first activation; under the auto INVALIDATE policy the
/// INVALIDATE after that removes its value and keeps the list, and the next value is
/// sent with the earlier entries, as in the original."
#[test]
fn c45_2_restored_it_does_not_run_at_activation_and_an_invalidate_keeps_the_list() {
    let c = c45_build();
    let (r, ra, rh) = c45_restore(&c.cp);
    let rt = Trace::default();
    let mut rk = None;
    assert_eq!(
        rt.during(|| rk = Some(rt.sub("k", "h", &rh))),
        [format!("k <- h: [START, DATA({SAVED})]")],
        "no run: no entry for a's snapshot"
    );
    let original = c.t.during(|| c.a.invalidate());
    let restored = rt.during(|| ra.invalidate());
    assert_eq!(restored, original);
    assert_eq!(restored, ["k <- h: [PENDING, INVALIDATE]"]);
    assert_eq!(rh.cache(), None, "its value is removed");
    assert_eq!(
        private_state(&r, "h").to_string(),
        SAVED,
        "the list is kept"
    );
    let original = c.t.during(|| c.a.set(json!(9)));
    let restored = rt.during(|| ra.set(json!(9)));
    assert_eq!(restored, original);
    assert_eq!(
        restored,
        ["k <- h: [PENDING, DATA([[[1]],[[2]],[[3]],[[9]]])]"]
    );
}

/// C-45 — "When a was then set to another value, the restored node sends the same list as
/// the original."
#[test]
fn c45_3_an_invalidate_then_another_value_before_the_first_subscription() {
    let c = c45_build();
    let (_r, ra, rh) = c45_restore(&c.cp);
    ra.invalidate();
    ra.set(json!(9));
    c.a.invalidate();
    c.a.set(json!(9));
    let rt = Trace::default();
    let mut rk = None;
    let start = rt.during(|| rk = Some(rt.sub("k", "h", &rh)));
    let list = "[[[1]],[[2]],[[3]],[[9]]]";
    assert_eq!(start, [format!("k <- h: [START, DATA({list})]")]);
    assert_eq!(list_of(&c.h).as_deref(), Some(list));
    assert_eq!(rlist_of(&rh), list_of(&c.h));
}

/// C-45 — "When a was set to the value it had at the capture, the original has a new
/// entry for it and the restored node, whose input is unchanged, does not run and keeps
/// the saved list."
#[test]
fn c45_4_an_invalidate_then_the_captured_value_before_the_first_subscription() {
    let c = c45_build();
    let (_r, ra, rh) = c45_restore(&c.cp);
    ra.invalidate();
    ra.set(json!(3));
    c.a.invalidate();
    c.a.set(json!(3));
    assert_eq!(list_of(&c.h).as_deref(), Some("[[[1]],[[2]],[[3]],[[3]]]"));
    let rt = Trace::default();
    let mut rk = None;
    assert_eq!(
        rt.during(|| rk = Some(rt.sub("k", "h", &rh))),
        [format!("k <- h: [START, DATA({SAVED})]")]
    );
}

/// C-45 — "After the INVALIDATE alone the original holds no value until the next DATA,
/// and the restored node still holds and sends its saved list."
#[test]
fn c45_5_an_invalidate_alone_before_the_first_subscription() {
    let c = c45_build();
    let (_r, ra, rh) = c45_restore(&c.cp);
    ra.invalidate();
    c.a.invalidate();
    assert_eq!(c.h.cache(), None);
    let rt = Trace::default();
    let mut rk = None;
    assert_eq!(
        rt.during(|| rk = Some(rt.sub("k", "h", &rh))),
        [format!("k <- h: [START, DATA({SAVED})]")]
    );
    assert_eq!(rlist_of(&rh).as_deref(), Some(SAVED));
}

/// C-45 — "A wave in which a's value is followed by an INVALIDATE is not an entry: the
/// node sends the INVALIDATE and no list, and the next list does not hold that value. A
/// wave that carries a's value and its ERROR ends the node with that ERROR and no list
/// for the wave."
#[test]
fn c45_6_a_value_then_invalidate_is_no_entry_and_a_value_with_error_sends_no_list() {
    let c = c45_build();
    let out = c.t.during(|| {
        c.g.batch(|| {
            c.a.set(json!(7));
            c.a.invalidate();
            ok()
        })
        .unwrap();
    });
    assert_eq!(out, ["k <- h: [PENDING, INVALIDATE]"]);
    assert_eq!(
        c.t.during(|| c.a.set(json!(8))),
        ["k <- h: [PENDING, DATA([[[1]],[[2]],[[3]],[[8]]])]"]
    );
    let out = c.t.during(|| {
        c.g.batch(|| {
            c.a.set(json!(5));
            c.a.error("E");
            ok()
        })
        .unwrap();
    });
    assert_eq!(out, ["k <- h: [PENDING, ERROR(E)]"]);
    assert_eq!(output(&c.h), OutputStatus::Errored);
}

/// C-45 — "A source that only completed before the first subscription brings its COMPLETE
/// without its values again, so the list is not appended to."
#[test]
fn c45_7_a_source_that_completed_before_the_first_subscription_appends_nothing() {
    let c = c45_build();
    let (_r, ra, rh) = c45_restore(&c.cp);
    ra.complete();
    let rt = Trace::default();
    let _rk = rt.sub("k", "h", &rh);
    assert_eq!(
        rt.msgs("k <- h"),
        [
            "START".to_owned(),
            format!("DATA({SAVED})"),
            "COMPLETE".to_owned()
        ]
    );
    assert_eq!(output(&rh), OutputStatus::Completed);
    assert_eq!(rlist_of(&rh).as_deref(), Some(SAVED));
    c.a.complete();
    assert_eq!(list_of(&c.h).as_deref(), Some(SAVED));
}

// ── C-46 ────────────────────────────────────────────────────────────────────

/// Built with recipes: a paused pausable p holding [2] and [3]; a holder h holding [2]
/// and [3] after a served pull; an owner r1 after an outside request; an owner r2 whose
/// retry waits 100 ms, 40 of which passed before the capture. Captured and restored; on
/// the restored graph alone a pull at h and a request at r1, then the first
/// subscriptions: `late` sinks on both graphs.
struct C46 {
    clock: Clock,
    a4: State<Value>,
    p: Pausable<Value>,
    h: Pullable<String>,
    r1: Restartable<Value>,
    t: Trace,
    cp: GraphCheckpoint,
    r: Graph,
    rclock: Clock,
    rp: Pausable<Value>,
    rh: Pullable<Value>,
    rr1: Restartable<Value>,
    rr2: Restartable<Value>,
    rt: Trace,
    rseen: Seen,
    /// What the original and the restored late sinks received at subscription.
    starts: (Vec<String>, Vec<String>),
    /// The restored graph's owners' private state and restart state before activation.
    before: (Value, Value, Option<Value>),
    _subs: Vec<Unsub>,
    _g: Graph,
}

fn c46_owner(
    g: &Graph,
    a: &State<Value>,
    name: &str,
    rounds: usize,
    policy: RestartRetry,
) -> Restartable<Value> {
    restartable::<Value>(
        g,
        RestartableOpts {
            deps: vec![a.erased()],
            f: Rc::new(fwd_inner),
            setup: None,
            recipe: Some(json!({ "ref": "fwd" })),
            rounds,
            retry: policy,
            name: Some(name.into()),
        },
    )
}

fn c46_pair() -> C46 {
    let clock = Clock::default();
    let g = clocked(&clock);
    let a1 = g.state_opts(json!(1), named("a1"));
    let p = pausable(&g, &a1, PausableOpts::named("p"));
    let a2 = g.state_opts(json!(0), named("a2"));
    let h = pullable::<Value, String>(
        &g,
        &a2,
        service(Rc::default()),
        PullableOpts {
            name: Some("h".into()),
            recipe: Some(json!({ "ref": "page" })),
        },
    );
    let a3 = g.state_opts(json!(1), named("a3"));
    let r1 = c46_owner(&g, &a3, "r1", 2, RestartRetry::default());
    let a4 = g.state_opts(json!(1), named("a4"));
    let r2 = c46_owner(&g, &a4, "r2", 1, retry(3, 100.0));
    let mut subs: Vec<Unsub> = vec![
        p.node.subscribe(|_| {}),
        h.node.subscribe(|_| {}),
        r1.node.subscribe(|_| {}),
        r2.node.subscribe(|_| {}),
    ];
    p.pause(Some("L"));
    a1.set(json!(2));
    a1.set(json!(3));
    a2.set(json!(1));
    h.pull(json!("p1"));
    a2.set(json!(2));
    a2.set(json!(3));
    r1.restart();
    a4.set(json!("bad"));
    assert_eq!(output(&r2.inner), OutputStatus::Errored);
    clock.advance(40);
    let cp = g.checkpoint().unwrap();

    let rclock = Clock::default();
    let rseen: Seen = Rc::default();
    let r = restore_with(
        cp.clone(),
        &rclock,
        registry(&Rc::default(), &Rc::default(), &rseen),
    );
    let rp = pausable_of::<Value>(&r, "p");
    let rh = pullable_of::<Value>(&r, "h");
    let rr1 = restartable_of::<Value>(&r, "r1");
    let rr2 = restartable_of::<Value>(&r, "r2");
    let before = (
        private_state(&r, "r1"),
        private_state(&r, "r2"),
        rr1.restart_state.cache(),
    );
    // On the restored graph alone, before its first subscription.
    rh.pull(json!("early"));
    rr1.restart();

    let t = Trace::default();
    let rt = Trace::default();
    let mut original = Vec::new();
    let mut restored = Vec::new();
    for id in ["p", "h", "r1", "r2"] {
        let node = g.find(id).unwrap().as_node::<Value>();
        let rnode = r.find(id).unwrap().as_node::<Value>();
        original.extend(t.during(|| subs.push(t.sub("late", id, &node))));
        restored.extend(rt.during(|| subs.push(rt.sub("late", id, &rnode))));
    }
    C46 {
        clock,
        a4,
        p,
        h,
        r1,
        t,
        cp,
        r,
        rclock,
        rp,
        rh,
        rr1,
        rr2,
        rt,
        rseen,
        starts: (original, restored),
        before,
        _subs: subs,
        _g: g,
    }
}

/// C-46 — "No node of these graphs is local-only." and "On each step both graphs send the
/// same arrays" (the first subscription).
#[test]
fn c46_1_no_node_is_local_only_and_the_first_subscriptions_get_the_same_arrays() {
    let c = c46_pair();
    for n in &c.cp.nodes {
        if n.kind == GraphCheckpointNodeKind::Computed {
            let GraphCheckpointFactory::RegistryRef { ref_, .. } = &n.factory;
            assert!(!ref_.is_empty(), "{} carries a recipe", n.id);
        }
    }
    assert_eq!(c.starts.1, c.starts.0);
    assert_eq!(c.starts.0.len(), 4, "{:?}", c.starts.0);
}

/// C-46 — "The restored pausable holds the same locks and arrays and its resume sends
/// them as the original's does."
#[test]
fn c46_2_the_restored_pausable_holds_the_same_locks_and_arrays() {
    let c = c46_pair();
    let saved = c.cp.nodes.iter().find(|n| n.id == "p").unwrap();
    assert_eq!(saved.private_state, Some(json!([[2], [3]])));
    assert_eq!(c.rp.locks.cache(), c.p.locks.cache());
    assert_eq!(c.rp.locks.cache(), Some(json!(["L"])));
    assert_eq!(private_state(&c.r, "p"), json!([[2], [3]]));
    let original = only(c.t.during(|| c.p.resume("L")), "late");
    let restored = c.rt.during(|| c.rp.resume("L"));
    assert_eq!(restored, original);
    assert_eq!(
        restored,
        [
            "late <- p: [PENDING, DATA(2)]",
            "late <- p: [PENDING, DATA(3)]"
        ]
    );
}

/// C-46 — "The restored holder serves the next pull with the held arrays and the next
/// request number; a pull made while it was inactive is not served at its activation."
/// and "The restored graph's request numbers are one ahead of the original's from then
/// on, which no array shows."
#[test]
fn c46_3_the_restored_holder_serves_the_next_pull_with_the_held_arrays() {
    let c = c46_pair();
    assert!(
        c.rseen.borrow().is_empty(),
        "the inactive pull is not served"
    );
    let original = only(c.t.during(|| c.h.pull(json!("p2"))), "late");
    let restored = c.rt.during(|| c.rh.pull(json!("p2")));
    assert_eq!(restored, original);
    assert_eq!(restored, ["late <- h: [PENDING, DATA(\"p2:2,3\")]"]);
    assert_eq!(*c.rseen.borrow(), [(vec![vec![2], vec![3]], json!("p2"))]);
    assert_eq!(
        c.h.demand.cache(),
        Some(json!({ "seq": 2, "params": "p2" }))
    );
    assert_eq!(
        c.rh.demand.cache(),
        Some(json!({ "seq": 3, "params": "p2" }))
    );
}

/// C-46 — "The restored owner keeps its round, failures and request number, and a
/// restart requested while it was inactive starts no attempt;" and "The restored graph's
/// request numbers are one ahead of the original's from then on, which no array shows."
#[test]
fn c46_4_the_restored_owner_keeps_its_round_failures_and_request_number() {
    let c = c46_pair();
    let saved = c.cp.nodes.iter().find(|n| n.id == "r1").unwrap();
    let saved_state = saved.private_state.clone().unwrap();
    let (r1_before, _, request_before) = &c.before;
    assert_eq!(r1_before["round"], saved_state["round"]);
    assert_eq!(r1_before["failures"], saved_state["failures"]);
    assert_eq!(*request_before, Some(json!(1)));
    assert_eq!(c.r1.restart_state.cache(), Some(json!(1)));
    assert_eq!(c.rr1.restart_state.cache(), Some(json!(2)));
    let now = private_state(&c.r, "r1");
    assert_eq!(
        now["attempt"], saved_state["attempt"],
        "the inactive request started no attempt"
    );
    let original = only(c.t.during(|| c.r1.restart()), "late");
    let restored = c.rt.during(|| c.rr1.restart());
    assert_eq!(restored, original);
    assert_eq!(c.r1.restart_state.cache(), Some(json!(2)));
    assert_eq!(c.rr1.restart_state.cache(), Some(json!(3)));
}

/// C-46 — "the owner that was waiting for a retry, which its private state records,
/// starts that retry's delay again in full at its first activation, for the same attempt
/// and with the same failure count, and the inner it then starts runs." and "On each
/// step both graphs send the same arrays, the restored owner's retry coming a full delay
/// after its activation."
#[test]
fn c46_5_the_waiting_owner_starts_the_retrys_delay_again_in_full() {
    let c = c46_pair();
    let saved =
        c.cp.nodes
            .iter()
            .find(|n| n.id == "r2")
            .unwrap()
            .private_state
            .clone()
            .unwrap();
    assert_eq!(saved["waiting"], json!(true));
    let (_, r2_before, _) = &c.before;
    assert_eq!(
        *r2_before, saved,
        "its private state records the waiting retry"
    );
    assert_eq!(
        c.rclock.running(),
        1,
        "the delay starts at its first activation"
    );
    let now = private_state(&c.r, "r2");
    assert_eq!(
        (now["attempt"].clone(), now["failures"].clone()),
        (saved["attempt"].clone(), saved["failures"].clone())
    );
    let ra4 = found_state(&c.r, "a4");
    let original = only(c.t.during(|| c.a4.set(json!(5))), "late");
    let restored = c.rt.during(|| ra4.set(json!(5)));
    assert_eq!(restored, original);
    // 40 ms had passed in the original before the capture: its retry comes after 60 more.
    let original = only(c.t.during(|| c.clock.advance(60)), "late");
    let restored = c.rt.during(|| c.rclock.advance(60));
    assert!(restored.is_empty(), "{restored:?}");
    assert_eq!(original, ["late <- r2: [PENDING, DATA(5)]"]);
    let restored_late = c.rt.during(|| c.rclock.advance(39));
    assert!(restored_late.is_empty(), "{restored_late:?}");
    let restored_retry = c.rt.during(|| c.rclock.advance(1));
    assert_eq!(
        restored_retry, original,
        "a full delay after its activation"
    );
    assert_eq!(
        output(&c.rr2.inner),
        OutputStatus::Open,
        "the inner it starts runs"
    );
}

// ── C-60 ────────────────────────────────────────────────────────────────────

/// State u (1) and owner o whose inner forwards u and fails on "bad", with a sink s.
struct C60 {
    clock: Clock,
    u: State<Value>,
    o: Restartable<Value>,
    starts: Rc<Cell<u32>>,
    t: Trace,
    s: Option<Unsub>,
    g: Graph,
}

fn c60_build(rounds: usize, policy: RestartRetry) -> C60 {
    let clock = Clock::default();
    let g = clocked(&clock);
    let u = g.state_opts(json!(1), named("u"));
    let starts = Rc::new(Cell::new(0));
    let o = restartable::<Value>(
        &g,
        RestartableOpts {
            deps: vec![u.erased()],
            f: Rc::new(fwd_inner),
            setup: Some(counting(&starts)),
            recipe: None,
            rounds,
            retry: policy,
            name: Some("o".into()),
        },
    );
    let t = Trace::default();
    let s = Some(t.sub("s", "o", &o.node));
    C60 {
        clock,
        u,
        o,
        starts,
        t,
        s,
        g,
    }
}

/// C-60 (2) — "Ended in the wave of the failure, O ends at once with the inner's ERROR
/// and starts no timer."
#[test]
fn c60_2a_ended_in_the_wave_of_the_failure_o_ends_at_once_with_no_timer() {
    let c = c60_build(1, retry(3, 100.0));
    c.g.batch(|| {
        c.u.set(json!("bad"));
        c.u.complete();
        ok()
    })
    .unwrap();
    assert_eq!(output(&c.o.node), OutputStatus::Errored);
    assert_eq!(c.t.terminals("s <- o"), ["ERROR(bad)"]);
    assert_eq!(c.clock.running(), 0, "no timer");
    assert_eq!(c.starts.get(), 1);
}

/// C-60 (2) — "Ended while the retry waits, O does not end in that wave: it ends when the
/// delay has passed, with the inner's ERROR and not u's, and makes no attempt."
#[test]
fn c60_2b_ended_while_the_retry_waits_o_ends_after_the_delay_with_the_inners_error() {
    for error in [false, true] {
        let c = c60_build(1, retry(3, 100.0));
        c.u.set(json!("bad"));
        assert_eq!(c.clock.running(), 1);
        let out = c.t.during(|| {
            if error {
                c.u.error("u-err");
            } else {
                c.u.complete();
            }
        });
        assert!(
            out.iter()
                .all(|l| !l.contains("COMPLETE") && !l.contains("ERROR")),
            "not in that wave: {out:?}"
        );
        assert_eq!(output(&c.o.node), OutputStatus::Open);
        c.clock.advance(99);
        assert_eq!(output(&c.o.node), OutputStatus::Open, "error {error}");
        c.clock.advance(1);
        assert_eq!(output(&c.o.node), OutputStatus::Errored, "error {error}");
        assert_eq!(c.t.terminals("s <- o"), ["ERROR(bad)"], "error {error}");
        assert_eq!(c.starts.get(), 1, "no attempt");
    }
}

/// C-60 (2) — "With rounds left, O ends with the inner's COMPLETE."
#[test]
fn c60_2c_with_rounds_left_o_ends_with_the_inners_complete() {
    let c = c60_build(2, RestartRetry::default());
    c.u.complete();
    assert_eq!(output(&c.o.node), OutputStatus::Completed);
    assert_eq!(c.t.terminals("s <- o"), ["COMPLETE"]);
    assert_eq!(c.starts.get(), 1);
}

/// The inner of C-60 (2)'s fifth and sixth graphs: [`fwd_inner`], which leaves a terminal
/// it is given alone, under `policy`.
fn manual_inner(policy: NodeOpts) -> Operator<Value> {
    Operator::with_opts("fwd", policy, fwd_inner)
}

/// The owner o over `deps` with that inner, three attempts 100 ms apart, and its sink s.
fn c60_manual(
    g: &Graph,
    deps: Vec<graphrefly::Core>,
    policy: NodeOpts,
    starts: &Rc<Cell<u32>>,
) -> (Restartable<Value>, Trace, Unsub) {
    let inner = manual_inner(NodeOpts {
        setup: Some(counting(starts)),
        ..policy
    });
    let o = graphrefly::retry(
        g,
        RetryOpts {
            max_attempts: 3,
            initial_ms: 100.0,
            name: Some("o".into()),
            ..RetryOpts::new(inner, deps)
        },
    );
    let t = Trace::default();
    let s = t.sub("s", "o", &o.node);
    (o, t, s)
}

/// The same definition built fresh on the dependencies as they stand: what an attempt
/// would have given, as the values it sends and its output.
fn c60_fresh(
    g: &Graph,
    deps: Vec<graphrefly::Core>,
    policy: NodeOpts,
) -> (Vec<String>, OutputStatus) {
    let fresh = g.init_node(manual_inner(policy), deps, named("fresh"));
    let t = Trace::default();
    let _f = t.sub("f", "fresh", &fresh);
    (t.datas("f <- fresh"), output(&fresh))
}

/// C-60 (2) — "The inner's policies change none of this. In the fifth the inner goes on
/// after u's ERROR: the request starts no attempt, the write of v reaches the sink, and
/// when the inner fails O ends at once with the inner's ERROR and makes no attempt,
/// though a fresh inner would have run on u's ERROR as input."
#[test]
fn c60_2d_under_manual_error_the_inner_goes_on_and_its_failure_ends_o_at_once() {
    let manual_error = || NodeOpts {
        error: Manual,
        ..NodeOpts::default()
    };
    let clock = Clock::default();
    let g = clocked(&clock);
    let v = g.state_opts(json!(1), named("v"));
    let u = g.state_opts(json!(0), named("u"));
    let starts = Rc::new(Cell::new(0));
    let deps = || vec![v.erased(), u.erased()];
    let (o, t, _s) = c60_manual(&g, deps(), manual_error(), &starts);
    u.error("gone");
    assert_eq!(
        output(&o.inner),
        OutputStatus::Open,
        "the inner goes on after u's ERROR"
    );
    o.restart();
    assert_eq!(starts.get(), 1, "the request starts no attempt");
    v.set(json!(2));
    assert_eq!(t.datas("s <- o"), ["1", "2"], "the write of v reaches s");
    assert_eq!(output(&o.node), OutputStatus::Open);
    assert_eq!(starts.get(), 1);
    v.set(json!("bad"));
    assert_eq!(output(&o.node), OutputStatus::Errored, "at once");
    assert_eq!(t.terminals("s <- o"), ["ERROR(bad)"]);
    assert_eq!(clock.running(), 0, "no timer");
    assert_eq!(starts.get(), 1, "no attempt");
    v.set(json!("good"));
    assert_eq!(
        c60_fresh(&g, deps(), manual_error()),
        (vec!["\"good\"".to_owned()], OutputStatus::Open),
        "a fresh inner would have run on u's ERROR as input"
    );
}

/// C-60 (2) — "In the sixth O ends with the inner's ERROR when the delay has passed and
/// makes no attempt, though a fresh inner would have sent u's value and stayed open."
#[test]
fn c60_2e_under_manual_complete_o_ends_with_the_inners_error_after_the_delay() {
    let manual_complete = || NodeOpts {
        complete: Manual,
        ..NodeOpts::default()
    };
    let clock = Clock::default();
    let g = clocked(&clock);
    let u = g.state_opts(json!(1), named("u"));
    let starts = Rc::new(Cell::new(0));
    let (o, t, _s) = c60_manual(&g, vec![u.erased()], manual_complete(), &starts);
    u.set(json!("bad"));
    u.set(json!("good"));
    u.complete();
    assert_eq!(t.datas("s <- o"), ["1"]);
    assert!(t.terminals("s <- o").is_empty(), "the retry waits");
    assert_eq!(output(&o.node), OutputStatus::Open);
    assert_eq!(clock.running(), 1);
    clock.advance(99);
    assert_eq!(output(&o.node), OutputStatus::Open);
    clock.advance(1);
    assert_eq!(output(&o.node), OutputStatus::Errored);
    assert_eq!(t.terminals("s <- o"), ["ERROR(bad)"]);
    assert_eq!(t.datas("s <- o"), ["1"]);
    assert_eq!(starts.get(), 1, "no attempt");
    assert_eq!(
        c60_fresh(&g, vec![u.erased()], manual_complete()),
        (vec!["\"good\"".to_owned()], OutputStatus::Open),
        "a fresh inner would have sent u's value and stayed open"
    );
}

/// C-60 (3) — "The first request starts an attempt. The INVALIDATE starts none: the sink
/// receives PENDING and RESOLVED and O keeps its value. Each request after it starts one
/// attempt. Made while O is inactive, the INVALIDATE changes nothing: the next activation
/// starts its one fresh inner, and a request after it starts one attempt."
#[test]
fn c60_3a_an_invalidate_of_the_restart_state_is_no_request() {
    let mut c = c60_build(1, RestartRetry::default());
    assert_eq!(c.starts.get(), 1);
    c.o.restart();
    assert_eq!(c.starts.get(), 2, "the first request starts an attempt");
    let value = c.o.node.cache();
    assert_eq!(
        c.t.during(|| c.o.restart_state.invalidate()),
        ["s <- o: [PENDING, RESOLVED]"]
    );
    assert_eq!(c.starts.get(), 2, "the INVALIDATE starts none");
    assert_eq!(c.o.node.cache(), value);
    c.o.restart();
    assert_eq!(c.starts.get(), 3);
    c.o.restart();
    assert_eq!(c.starts.get(), 4);
    (c.s.take().unwrap())();
    c.o.restart_state.invalidate();
    let _s = c.o.node.subscribe(|_| {});
    assert_eq!(c.starts.get(), 5, "the activation's one fresh inner");
    c.o.restart();
    assert_eq!(c.starts.get(), 6);
}

/// C-60 (3) — "In one batch with the INVALIDATE, the request made after it starts one
/// attempt."
#[test]
fn c60_3b_a_request_after_an_invalidate_in_one_batch_starts_one_attempt() {
    let c = c60_build(1, RestartRetry::default());
    c.o.restart();
    assert_eq!(c.starts.get(), 2);
    c.g.batch(|| {
        c.o.restart_state.invalidate();
        c.o.restart();
        ok()
    })
    .unwrap();
    assert_eq!(c.starts.get(), 3);
}

/// C-60 (4) — "Released in the terminal's wave, P sends the arrays it held, each as it
/// arrived, and the terminal after them in that wave, in either order of the batch. The
/// terminal is in the last array P sends in that run, ... without one the last array it
/// held. With the lock taken in that wave P sends the terminal alone, and the value of
/// that wave is not sent."
#[test]
fn c60_4_the_locks_after_the_wave_decide_for_a_terminal() {
    for (error, shown) in [(false, "COMPLETE"), (true, "ERROR(boom)")] {
        let end = |a: &State<i32>| {
            if error {
                a.error("boom");
            } else {
                a.complete();
            }
        };
        for release_first in [true, false] {
            let g = graph();
            let a = g.state_opts(0i32, named("a"));
            let p = pausable(&g, &a, PausableOpts::named("P"));
            let t = Trace::default();
            let _s = t.sub("s", "P", &p.node);
            let lock = p.pause(None);
            a.set(5);
            a.set(6);
            let out = t.during(|| {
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
                out,
                [
                    "s <- P: [PENDING, DATA(5)]".to_owned(),
                    format!("s <- P: [PENDING, DATA(6), {shown}]"),
                ],
                "release first: {release_first}"
            );
        }
        let g = graph();
        let a = g.state_opts(0i32, named("a"));
        let p = pausable(&g, &a, PausableOpts::named("P"));
        let t = Trace::default();
        let _s = t.sub("s", "P", &p.node);
        let out = t.during(|| {
            g.batch(|| {
                a.set(5);
                end(&a);
                p.pause(None);
                ok()
            })
            .unwrap();
        });
        assert_eq!(out, [format!("s <- P: [PENDING, {shown}]")]);
    }
}
