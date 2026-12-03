//! Kernel scenarios written to the CURRENT root conformance texts, phase 1.
//!
//! Source: `graphrefly/spec/conformance.jsonl` at root commit 6548b07, and the current
//! rule revisions `node authority/current-rules.mjs` prints there: R-wave@4,
//! R-subscription@5, R-invocation@4, R-terminals@2, R-invalidation@2,
//! R-request-order@7, R-node@4, R-failure@5, R-lifetime@2, R-graph-domain@3,
//! R-graph-surface@2 and R-messages@1.
//!
//! Each test quotes the scenario id and the clause it checks, and asserts what the
//! scenario's expect text says, clause by clause. These tests are written to run on
//! the kernel as it is before its re-port: a failure where a rule changed is expected
//! and is not weakened here. Tests that need API the crate does not have yet are in
//! `kernel_scenarios_api.rs`.
//!
//! Rust readings used throughout:
//! - A thrown value is a panic; a body that "throws" in a batch is a body that returns
//!   `Err` (or panics).
//! - `Message` is a closed enum, so PULL, PAUSE, RESUME, TEARDOWN and unknown types,
//!   DATA without a payload, a message with more than its type and payload, and an
//!   ERROR whose payload is a boolean cannot be written at all; there is no upward call
//!   on `Ctx`. Those clauses are statically met and have no runtime test here.
//! - A dependency view (`DepView`) borrows the invocation's `Ctx`, and `DeferredCtx`
//!   has no dependency read, so an expired dependency read is statically unavailable
//!   (R-invocation@4 allows this).
//! - An async batch body cannot be passed: `Graph::batch` takes a synchronous
//!   `FnOnce() -> Result`.
//!
//! Left out on purpose (see the report of this phase): C-58 and C-59 need construction
//! seeds, which have no public API; the checkpoint clauses of C-51, C-53 and C-55 are
//! the checkpoint phase's.

use std::cell::{Cell, RefCell};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;

use graphrefly::Policy::{Auto, Manual};
use graphrefly::{
    AbortSignal, AnyValue, CacheStatus, Core, Ctx, DeferredCtx, DepTerminal, DepView, DescribeKind,
    DescribeNode, Graph, GraphNodeOpts, HostFailure, Lifecycle, Message, Node, NodeOpts,
    ObserveEvent, OutputStatus, Policy, ReplaceOpts, State, StateWrite,
};
use serde_json::json;

// ── helpers ─────────────────────────────────────────────────────────────────

type Unsub = Box<dyn FnOnce()>;
type Rec = Rc<RefCell<Vec<Vec<String>>>>;
type Slot = Rc<RefCell<Option<DeferredCtx>>>;
type Events = Rc<RefCell<Vec<String>>>;
type Reports = Rc<RefCell<Vec<HostFailure>>>;
/// A shared record of what a function or sink saw, one entry per run or array.
type Shared<T> = Rc<RefCell<Vec<T>>>;
/// Arrays as their i32 DATA payloads.
type IntArrays = Vec<Vec<i32>>;

macro_rules! cl {
    ($($n:ident),*) => { $(let $n = $n.clone();)* };
}

fn payload(v: &AnyValue) -> String {
    if let Some(x) = v.downcast_ref::<i32>() {
        x.to_string()
    } else if let Some(x) = v.downcast_ref::<String>() {
        x.clone()
    } else if let Some(x) = v.downcast_ref::<serde_json::Value>() {
        x.to_string()
    } else {
        "?".to_owned()
    }
}

/// One message as `KIND` or `KIND payload` (DATA's value, ERROR's text payload).
fn fmt_msg(m: &Message<AnyValue>) -> String {
    match m {
        Message::Data(v) => format!("DATA {}", payload(v)),
        Message::Error(e) => format!("ERROR {}", e.as_str().expect("a text payload")),
        other => format!("{other:?}"),
    }
}

/// Subscribes a recorder of every array the node delivers.
fn rec<T: 'static>(node: &Node<T>) -> (Rec, Unsub) {
    let log: Rec = Rc::new(RefCell::new(Vec::new()));
    let sink = log.clone();
    let unsub = node.subscribe(move |msgs: &[Message<AnyValue>]| {
        sink.borrow_mut().push(msgs.iter().map(fmt_msg).collect());
    });
    (log, unsub)
}

/// The arrays recorded since the last take.
fn take(r: &Rec) -> Vec<Vec<String>> {
    std::mem::take(&mut *r.borrow_mut())
}

fn arrays(xs: &[&[&str]]) -> Vec<Vec<String>> {
    xs.iter()
        .map(|a| a.iter().map(|s| (*s).to_owned()).collect())
        .collect()
}

/// The message kinds of recorded arrays, without payloads.
fn kinds(xs: &[Vec<String>]) -> Vec<Vec<String>> {
    xs.iter()
        .map(|a| {
            a.iter()
                .map(|m| m.split(' ').next().unwrap_or("").to_owned())
                .collect()
        })
        .collect()
}

fn named(id: &str) -> GraphNodeOpts {
    GraphNodeOpts::named(id)
}

fn with(id: &str, opts: NodeOpts) -> GraphNodeOpts {
    GraphNodeOpts::named(id).with_node(opts)
}

fn pol(complete: Policy, error: Policy, invalidate: Policy) -> NodeOpts {
    NodeOpts {
        complete,
        error,
        invalidate,
        ..NodeOpts::default()
    }
}

fn quiet(opts: NodeOpts) -> NodeOpts {
    NodeOpts {
        quiet: true,
        ..opts
    }
}

fn graph() -> Graph {
    graphrefly::graph()
}

fn reporting_graph(reports: &Reports) -> Graph {
    let reports = reports.clone();
    graphrefly::graph_opts(
        graphrefly::GraphOptions::default()
            .with_report(move |f: &HostFailure| reports.borrow_mut().push(f.clone())),
    )
}

fn data(v: i32) -> Message<AnyValue> {
    Message::Data(Rc::new(v) as AnyValue)
}

fn jdata(v: serde_json::Value) -> Message<AnyValue> {
    Message::Data(Rc::new(v) as AnyValue)
}

fn err(msg: &str) -> Message<AnyValue> {
    Message::Error(msg.into())
}

fn events() -> Events {
    Rc::new(RefCell::new(Vec::new()))
}

fn push(ev: &Events, s: impl Into<String>) {
    ev.borrow_mut().push(s.into());
}

fn evs(ev: &Events) -> Vec<String> {
    ev.borrow().clone()
}

/// A dependency's arrays in this invocation, as i32 payloads.
fn w(d: DepView<'_>) -> Vec<Vec<i32>> {
    d.waves::<i32>()
        .iter()
        .map(|a| a.iter().map(|v| **v).collect())
        .collect()
}

fn term(t: Option<&DepTerminal>) -> Option<String> {
    t.map(|t| match t {
        DepTerminal::Complete => "COMPLETE".to_owned(),
        DepTerminal::Error(e) => format!("ERROR {}", e.as_str().expect("a text payload")),
    })
}

/// Forwards each array its first dependency delivered, as one array each.
fn fwd(ctx: &Ctx) {
    for a in w(ctx.dep(0)) {
        if !a.is_empty() {
            ctx.down(a.into_iter().map(data).collect());
        }
    }
}

/// A producer whose kept ctx lets the test send any array from it later.
fn driven(g: &Graph, id: &str) -> (Node<i32>, Slot) {
    let slot: Slot = Rc::new(RefCell::new(None));
    let keep = slot.clone();
    let node = g.producer_opts(
        move |ctx: &Ctx| {
            *keep.borrow_mut() = Some(ctx.defer());
        },
        named(id),
    );
    (node, slot)
}

/// Sends `wave` through the kept ctx in `slot`, re-raising a rejection.
fn send(slot: &Slot, wave: Vec<Message<AnyValue>>) {
    let ctx = slot
        .borrow_mut()
        .take()
        .expect("the producer has a kept ctx");
    let sent = catch_unwind(AssertUnwindSafe(|| ctx.down(wave)));
    slot.borrow_mut().get_or_insert(ctx);
    if let Err(panic) = sent {
        std::panic::resume_unwind(panic);
    }
}

/// Runs `f` and says whether it panicked (a throw, in Rust).
fn panics<R>(f: impl FnOnce() -> R) -> bool {
    catch_unwind(AssertUnwindSafe(f)).is_err()
}

/// Node options whose setup returns a cleanup counting into `counter`.
fn counted_cleanup(counter: Rc<Cell<usize>>) -> NodeOpts {
    NodeOpts::default().with_setup(move |_| {
        let counter = counter.clone();
        graphrefly::cleanup(move |_| counter.set(counter.get() + 1))
    })
}

/// The current dependency ids of `id`, as `describe` gives them.
fn deps_of(g: &Graph, id: &str) -> Vec<String> {
    g.describe()
        .into_iter()
        .find(|n| n.id == id)
        .unwrap_or_else(|| panic!("no node {id}"))
        .deps
}

/// The ERROR payloads (`to_string()`) a node delivered.
fn record_errors<T: 'static>(node: &Node<T>) -> (Events, Unsub) {
    let log = events();
    let sink = log.clone();
    let unsub = node.subscribe(move |msgs: &[Message<AnyValue>]| {
        for m in msgs {
            if let Message::Error(e) = m {
                sink.borrow_mut()
                    .push(e.as_str().expect("a text payload").to_owned());
            }
        }
    });
    (log, unsub)
}

// ── C-3 ─────────────────────────────────────────────────────────────────────

/// C-3 — "INVALIDATE through a diamond: one INVALIDATE out, private state kept, policy
/// decides who runs" (R-invalidation@2, R-invocation@4, R-wave@4).
///
/// Clauses: D sends exactly one INVALIDATE with the PENDING prefix; under auto D's
/// function does not run, D loses its value and keeps its private state so the next
/// write continues the count; under manual D's function runs once with both inputs
/// marked invalidated and sends the one INVALIDATE itself; a node with no value drops an
/// INVALIDATE; the write after it reaches D as ordinary input.
#[test]
fn c3_invalidate_through_a_diamond_one_out_private_state_kept() {
    for policy in [Auto, Manual] {
        let g = graph();
        let s = g.state_opts(1i32, named("s"));
        let b = g.node_opts::<i32, _>(vec![s.erased()], fwd, named("b"));
        let c = g.node_opts::<i32, _>(
            vec![s.erased()],
            |ctx| {
                for a in w(ctx.dep(0)) {
                    if !a.is_empty() {
                        ctx.down(a.into_iter().map(|v| data(v * 10)).collect());
                    }
                }
            },
            named("c"),
        );
        let runs: Shared<(i32, bool, bool)> = Rc::new(RefCell::new(Vec::new()));
        let d = {
            cl!(runs);
            g.node_opts::<i32, _>(
                vec![b.erased(), c.erased()],
                move |ctx| {
                    let count = ctx.state_get::<i32>().map_or(0, |n| *n) + 1;
                    ctx.state_set(count);
                    let inv = (ctx.dep(0).invalidated(), ctx.dep(1).invalidated());
                    runs.borrow_mut().push((count, inv.0, inv.1));
                    if inv.0 || inv.1 {
                        ctx.down(vec![Message::Invalidate]);
                        return;
                    }
                    if let (Some(x), Some(y)) =
                        (ctx.dep(0).value::<i32>(), ctx.dep(1).value::<i32>())
                    {
                        ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*x + *y))]);
                    }
                },
                with("d", pol(Auto, Auto, policy)),
            )
        };
        let (log, _u) = rec(&d);
        s.set(2);
        assert_eq!(d.cache(), Some(22), "{policy:?}");
        let count = runs.borrow().last().unwrap().0;
        assert!(count > 0);
        take(&log);
        runs.borrow_mut().clear();

        s.invalidate();
        assert_eq!(
            take(&log),
            arrays(&[&["PENDING", "INVALIDATE"]]),
            "{policy:?}: exactly one INVALIDATE with the PENDING prefix"
        );
        assert_eq!(d.cache(), None, "{policy:?}: D loses its value");
        let base = match policy {
            Auto => {
                assert!(runs.borrow().is_empty(), "auto: D's function does not run");
                count
            }
            Manual => {
                assert_eq!(
                    *runs.borrow(),
                    vec![(count + 1, true, true)],
                    "manual: one run with both inputs invalidated"
                );
                count + 1
            }
        };
        runs.borrow_mut().clear();

        // S has no value now: it drops the INVALIDATE.
        s.invalidate();
        assert!(take(&log).is_empty(), "{policy:?}: no value, no INVALIDATE");
        assert!(runs.borrow().is_empty());

        // The write after it reaches D as ordinary input; the count continues.
        s.set(3);
        assert_eq!(
            *runs.borrow(),
            vec![(base + 1, false, false)],
            "{policy:?}: private state kept"
        );
        assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 33"]]));
    }
}

// ── C-4 ─────────────────────────────────────────────────────────────────────

/// C-4 — "a sync leg and an async leg: the async result is a later wave, nothing waits
/// across it" (R-wave@4, R-invocation@4, R-lifetime@2).
///
/// Clauses: in A's wave C sends nothing, so it settles with the kernel's RESOLVED; D runs
/// once seeing B's new value and C's old one, and no PENDING stays open; C's result is a
/// new wave in which D runs once more; the result arriving after C's lifetime closed is
/// dropped.
#[test]
fn c4_async_result_is_a_later_wave_and_dropped_after_close() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| {
            ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                *ctx.dep(0).value::<i32>().unwrap() * 10,
            ))])
        },
        named("b"),
    );
    let work: Shared<(DeferredCtx, i32)> = Rc::new(RefCell::new(Vec::new()));
    let c = {
        cl!(work);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                let v = *ctx.dep(0).value::<i32>().unwrap();
                work.borrow_mut().push((ctx.defer(), v * 100));
            },
            named("c"),
        )
    };
    let d_runs: Shared<(Option<i32>, Option<i32>)> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(d_runs);
        g.node_opts::<i32, _>(
            vec![b.erased(), c.erased()],
            move |ctx| {
                d_runs.borrow_mut().push((
                    ctx.dep(0).value::<i32>().map(|v| *v),
                    ctx.dep(1).value::<i32>().map(|v| *v),
                ));
            },
            named("d"),
        )
    };
    let (c_log, uc) = rec(&c);
    let (_d_log, ud) = rec(&d);
    // C's activation work finishes, so C holds 100.
    let (ctx, v) = work.borrow_mut().remove(0);
    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]);
    assert_eq!(c.cache(), Some(100));
    take(&c_log);
    d_runs.borrow_mut().clear();

    a.set(2);
    assert_eq!(take(&c_log), arrays(&[&["PENDING", "RESOLVED"]]));
    assert_eq!(*d_runs.borrow(), vec![(Some(20), Some(100))]);
    assert_ne!(
        d.status().cache,
        CacheStatus::Stale,
        "no PENDING stays open"
    );
    assert_ne!(c.status().cache, CacheStatus::Stale);

    let (ctx, v) = work.borrow_mut().remove(0);
    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]);
    assert_eq!(take(&c_log), arrays(&[&["PENDING", "DATA 200"]]));
    assert_eq!(
        *d_runs.borrow(),
        vec![(Some(20), Some(100)), (Some(20), Some(200))],
        "C's result is a new wave in which D runs once more"
    );

    a.set(3);
    let (late, v) = work.borrow_mut().remove(0);
    uc();
    ud();
    assert_eq!(c.status().lifecycle, Lifecycle::Inactive);
    let runs_before = d_runs.borrow().len();
    late.down(vec![data(v)]);
    assert_eq!(c.cache(), None, "the late result is dropped");
    assert_eq!(d_runs.borrow().len(), runs_before);
}

// ── C-6 ─────────────────────────────────────────────────────────────────────

/// C-6 — "a function's write to its own upstream is a later request, never a reentry"
/// (R-invocation@4, R-request-order@7).
///
/// Clauses: E's write waits until the current wave ends and then runs as a request, so
/// it reaches E again in a later wave; no function is reentered, nothing throws, no wave
/// is left half settled; the loop ends because E stops writing at 3; a scan over S that
/// keeps its total in private state runs once per wave.
#[test]
fn c6_write_to_own_upstream_is_a_later_request() {
    let g = graph();
    let s = g.state_empty_opts::<i32>(named("s"));
    let d = g.node_opts::<i32, _>(
        vec![s.erased()],
        |ctx| {
            if !ctx.dep(0).raw_waves().is_empty() {
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*v + 1))]);
                }
            }
        },
        named("d"),
    );
    let ev = events();
    let running = Rc::new(Cell::new(false));
    let reentered = Rc::new(Cell::new(false));
    let e = {
        cl!(s, ev, running, reentered);
        g.node_opts::<(), _>(
            vec![d.erased()],
            move |ctx| {
                if ctx.dep(0).raw_waves().is_empty() {
                    return;
                }
                let Some(v) = ctx.dep(0).value::<i32>().map(|v| *v) else {
                    return;
                };
                reentered.set(reentered.get() || running.get());
                running.set(true);
                push(&ev, format!("E start {v}"));
                if v < 3 {
                    s.set(v);
                }
                push(&ev, format!("E end {v}"));
                running.set(false);
            },
            named("e"),
        )
    };
    let scan_runs = Rc::new(Cell::new(0usize));
    let scan = {
        cl!(scan_runs);
        g.node_opts::<i32, _>(
            vec![s.erased()],
            move |ctx| {
                if ctx.dep(0).raw_waves().is_empty() {
                    return;
                }
                scan_runs.set(scan_runs.get() + 1);
                let total = ctx.state_get::<i32>().map_or(0, |t| *t)
                    + ctx.dep(0).values::<i32>().iter().map(|v| **v).sum::<i32>();
                ctx.state_set(total);
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(total))]);
            },
            named("scan"),
        )
    };
    let (e_log, _ue) = rec(&e);
    let (d_log, _ud) = rec(&d);
    let _us = {
        cl!(ev);
        s.subscribe(move |msgs: &[Message<AnyValue>]| {
            for m in msgs {
                if let Message::Data(v) = m {
                    push(&ev, format!("S {}", payload(v)));
                }
            }
        })
    };
    let _usc = scan.subscribe(|_| {});

    s.set(0);
    assert!(!reentered.get(), "no function is reentered");
    let seen = evs(&ev);
    assert_eq!(
        seen.iter().filter(|e| e.starts_with("E start")).count(),
        3,
        "{seen:?}"
    );
    for v in 1..=2 {
        let end = seen
            .iter()
            .position(|e| *e == format!("E end {v}"))
            .unwrap();
        let write = seen.iter().position(|e| *e == format!("S {v}")).unwrap();
        assert!(end < write, "E's write {v} runs after E returned: {seen:?}");
    }
    assert_eq!(
        take(&d_log),
        arrays(&[
            &["START"],
            &["PENDING", "DATA 1"],
            &["PENDING", "DATA 2"],
            &["PENDING", "DATA 3"],
        ])
    );
    assert!(take(&e_log)
        .iter()
        .flatten()
        .all(|m| !m.starts_with("ERROR")));
    assert_eq!(scan_runs.get(), 3, "the scan runs once per wave of S");
    assert_eq!(scan.cache(), Some(3));
    for st in [d.status(), e.status(), scan.status(), s.status()] {
        assert_ne!(st.cache, CacheStatus::Stale, "no wave is left half settled");
    }
}

// ── C-11 ────────────────────────────────────────────────────────────────────

struct C11 {
    g: Graph,
    s: State<i32>,
    op: Node<i32>,
    inner_a: Node<i32>,
    inner_b: Node<i32>,
    a_slot: Slot,
    a_cleanups: Rc<Cell<usize>>,
    b_cleanups: Rc<Cell<usize>>,
    setups: Rc<Cell<usize>>,
    signals: Rc<RefCell<Vec<AbortSignal>>>,
    /// Per OP run: private-state count, dependency count, the inner's arrays.
    runs: Shared<(usize, usize, Vec<Vec<i32>>)>,
}

fn c11_build() -> C11 {
    let g = graph();
    let s = g.state_opts(0i32, named("s"));
    let leaf = |id: &str, initial: Option<i32>| -> (Node<i32>, Slot, Rc<Cell<usize>>) {
        let slot: Slot = Rc::new(RefCell::new(None));
        let cleanups = Rc::new(Cell::new(0usize));
        let node = {
            cl!(slot);
            g.producer_opts(
                move |ctx: &Ctx| {
                    *slot.borrow_mut() = Some(ctx.defer());
                    if let Some(v) = initial {
                        ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]);
                    }
                },
                with(id, counted_cleanup(cleanups.clone())),
            )
        };
        (node, slot, cleanups)
    };
    let (inner_a, a_slot, a_cleanups) = leaf("inner_a", None);
    let (inner_b, _b_slot, b_cleanups) = leaf("inner_b", Some(20));
    let setups = Rc::new(Cell::new(0usize));
    let signals: Rc<RefCell<Vec<AbortSignal>>> = Rc::new(RefCell::new(Vec::new()));
    let runs: Shared<(usize, usize, Vec<Vec<i32>>)> = Rc::new(RefCell::new(Vec::new()));
    let op = {
        let (s_core, a_core, b_core) = (s.erased(), inner_a.erased(), inner_b.erased());
        cl!(runs, setups, signals);
        g.node_opts::<i32, _>(
            vec![s.erased()],
            move |ctx| {
                let count = ctx.state_get::<usize>().map_or(0, |n| *n) + 1;
                ctx.state_set(count);
                let inner = if ctx.dep_len() > 1 {
                    w(ctx.dep(1))
                } else {
                    Vec::new()
                };
                runs.borrow_mut()
                    .push((count, ctx.dep_len(), inner.clone()));
                if !ctx.dep(0).raw_waves().is_empty() {
                    match ctx.dep(0).value::<i32>().map(|v| *v) {
                        Some(1) => ctx.rewire(vec![s_core.clone(), a_core.clone()]),
                        Some(2) => ctx.rewire(vec![s_core.clone(), b_core.clone()]),
                        Some(9) => {
                            ctx.down(vec![Message::Complete]);
                            return;
                        }
                        _ => {}
                    }
                }
                for a in inner {
                    if !a.is_empty() {
                        ctx.down(a.into_iter().map(data).collect());
                    }
                }
            },
            with(
                "op",
                NodeOpts::default().with_setup(move |ctx| {
                    setups.set(setups.get() + 1);
                    signals.borrow_mut().push(ctx.signal());
                    None
                }),
            ),
        )
    };
    C11 {
        g,
        s,
        op,
        inner_a,
        inner_b,
        a_slot,
        a_cleanups,
        b_cleanups,
        setups,
        signals,
        runs,
    }
}

/// C-11 — "a node rewires itself from its function, for its lifetime"
/// (R-request-order@7, R-lifetime@2, R-invocation@4).
///
/// Clauses: each rewire asked for in OP's function runs after the wave; the added
/// inner's snapshot reaches OP as one ordinary input wave; inner a, released by the
/// rewire to [S, inner b], deactivates and its cleanup runs; OP keeps its value, private
/// state, function and lifetime across the rewires; when OP's lifetime closes its
/// dependencies go back to the declared [S] and the new lifetime starts there.
///
/// The lifetime is closed here by deactivation; `c11_an_ended_operator_...` covers "let
/// OP end" read as a terminal (see the question in the report).
#[test]
fn c11_rewire_runs_after_the_wave_and_lasts_for_the_lifetime() {
    let t = c11_build();
    let (log, u) = rec(&t.op);
    assert_eq!(deps_of(&t.g, "op"), vec!["s"]);
    take(&log);

    t.s.set(1);
    {
        let runs = t.runs.borrow();
        assert_eq!(runs.last().unwrap().1, 1, "not applied during the run");
    }
    assert_eq!(
        deps_of(&t.g, "op"),
        vec!["s", "inner_a"],
        "runs after the wave"
    );
    assert_eq!(t.inner_a.status().lifecycle, Lifecycle::Active);
    send(&t.a_slot, vec![data(10)]);
    assert_eq!(t.op.cache(), Some(10));
    take(&log);
    let count_before = t.runs.borrow().last().unwrap().0;
    t.runs.borrow_mut().clear();

    t.s.set(2);
    assert_eq!(deps_of(&t.g, "op"), vec!["s", "inner_b"]);
    assert_eq!(t.a_cleanups.get(), 1, "inner a's cleanup runs");
    assert_eq!(t.inner_a.status().lifecycle, Lifecycle::Inactive);
    assert_eq!(
        *t.runs.borrow(),
        vec![
            (count_before + 1, 2, vec![]),
            (count_before + 2, 2, vec![vec![20]]),
        ],
        "private state kept; inner b's snapshot is one input wave"
    );
    assert_eq!(
        take(&log),
        arrays(&[&["PENDING", "RESOLVED"], &["PENDING", "DATA 20"]]),
        "no START: the same lifetime and sinks"
    );
    assert_eq!(t.setups.get(), 1, "one lifetime across the rewires");
    assert!(!t.signals.borrow()[0].is_aborted());

    // The lifetime closes: back to the declared [S]; the new lifetime starts there.
    u();
    assert_eq!(deps_of(&t.g, "op"), vec!["s"]);
    assert_eq!(t.b_cleanups.get(), 1);
    assert!(t.signals.borrow()[0].is_aborted());
    assert_eq!(t.op.definition().deps.len(), 1);
    assert!(t.op.definition().deps[0].ptr_eq(&t.s.erased()));
    t.runs.borrow_mut().clear();
    let _u2 = t.op.subscribe(|_| {});
    assert_eq!(t.setups.get(), 2);
    assert_eq!(
        t.runs.borrow().first().map(|r| (r.0, r.1)),
        Some((1, 1)),
        "the new lifetime starts on [S] with fresh private state"
    );
}

/// C-11 — the same, with "let OP end" read as OP ending with a terminal
/// (R-terminals@2, R-lifetime@2, R-request-order@7): OP's lifetime closes, its
/// dependencies go back to the declared [S], and subscribing again gives its snapshot
/// and terminal without running it. (No new lifetime can start on an ended node.)
#[test]
fn c11_an_ended_operator_goes_back_to_its_declared_dependencies() {
    let t = c11_build();
    let _u = t.op.subscribe(|_| {});
    t.s.set(2);
    assert_eq!(deps_of(&t.g, "op"), vec!["s", "inner_b"]);
    assert_eq!(t.op.cache(), Some(20));
    t.s.set(9);
    assert_eq!(t.op.status().output, OutputStatus::Completed);
    assert_eq!(deps_of(&t.g, "op"), vec!["s"]);
    assert_eq!(t.b_cleanups.get(), 1, "the ended lifetime released inner b");
    assert_eq!(t.inner_b.status().lifecycle, Lifecycle::Inactive);
    let runs = t.runs.borrow().len();
    let (log, _u2) = rec(&t.op);
    assert_eq!(take(&log), arrays(&[&["START", "DATA 20", "COMPLETE"]]));
    assert_eq!(
        t.runs.borrow().len(),
        runs,
        "an ended node never runs again"
    );
}

// ── C-12 ────────────────────────────────────────────────────────────────────

/// C-12 (a) — "equal values are distinct occurrences and are never turned into
/// RESOLVED" (R-wave@4, R-messages@1).
#[test]
fn c12a_equal_values_stay_data() {
    let g = graph();
    let (src, slot) = driven(&g, "src");
    let (log, _u) = rec(&src);
    for _ in 0..3 {
        send(&slot, vec![data(1)]);
    }
    send(&slot, vec![Message::Complete]);
    assert_eq!(
        take(&log),
        arrays(&[
            &["START"],
            &["PENDING", "DATA 1"],
            &["PENDING", "DATA 1"],
            &["PENDING", "DATA 1"],
            &["PENDING", "COMPLETE"],
        ])
    );
}

/// C-12 (b) — "In each wave the silent node, marked pending, settles with exactly one
/// RESOLVED from the kernel, and its dependents are never left pending" (R-wave@4).
#[test]
fn c12b_a_silent_node_settles_with_one_kernel_resolved() {
    let g = graph();
    let input = g.state_opts(0i32, named("input"));
    let silent = g.node_opts::<i32, _>(vec![input.erased()], |_| {}, named("silent"));
    let dep_runs: Rc<RefCell<Vec<Vec<Vec<i32>>>>> = Rc::new(RefCell::new(Vec::new()));
    let dependent = {
        cl!(dep_runs);
        g.node_opts::<i32, _>(
            vec![silent.erased()],
            move |ctx| dep_runs.borrow_mut().push(w(ctx.dep(0))),
            named("dependent"),
        )
    };
    let (s_log, _us) = rec(&silent);
    let (d_log, _ud) = rec(&dependent);
    take(&s_log);
    take(&d_log);
    dep_runs.borrow_mut().clear();
    for v in 1..=3 {
        input.set(v);
        assert_ne!(dependent.status().cache, CacheStatus::Stale);
        assert_ne!(silent.status().cache, CacheStatus::Stale);
    }
    assert_eq!(take(&s_log), arrays(&[&["PENDING", "RESOLVED"][..]; 3]));
    assert_eq!(take(&d_log), arrays(&[&["PENDING", "RESOLVED"][..]; 3]));
    assert_eq!(*dep_runs.borrow(), vec![vec![Vec::<i32>::new()]; 3]);
}

/// C-12 (c) — "The run is rejected and ends the node with ERROR: RESOLVED is the
/// kernel's alone" (R-wave@4, R-failure@5).
#[test]
fn c12c_a_function_sending_resolved_ends_with_error() {
    let g = graph();
    let input = g.state_opts(1i32, named("input"));
    let n = g.node_opts::<i32, _>(
        vec![input.erased()],
        |ctx| {
            if *ctx.dep(0).value::<i32>().unwrap() == 2 {
                ctx.down(vec![Message::Resolved]);
            } else {
                fwd(ctx);
            }
        },
        named("n"),
    );
    let (log, _u) = rec(&n);
    take(&log);
    input.set(2);
    assert_eq!(n.status().output, OutputStatus::Errored);
    assert_eq!(kinds(&take(&log)), arrays(&[&["PENDING", "ERROR"]]));
}

// ── C-15 ────────────────────────────────────────────────────────────────────

struct C15 {
    g: Graph,
    a: State<i32>,
    a2: State<i32>,
    b: Node<i32>,
    d: Node<i32>,
    e: Node<i32>,
    /// Per D run: B's terminal, C's arrays.
    runs: Shared<(Option<String>, Vec<Vec<i32>>)>,
}

fn c15_build() -> C15 {
    let g = graph();
    let a = g.state_empty_opts::<i32>(named("a"));
    let a2 = g.state_empty_opts::<i32>(named("a2"));
    let b = g.node_opts::<i32, _>(vec![a.erased()], fwd, named("b"));
    let c = g.node_opts::<i32, _>(vec![a2.erased()], fwd, named("c"));
    let runs: Shared<(Option<String>, Vec<Vec<i32>>)> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(runs);
        g.node_opts::<i32, _>(
            vec![b.erased(), c.erased()],
            move |ctx| {
                runs.borrow_mut()
                    .push((term(ctx.dep(0).terminal()), w(ctx.dep(1))));
            },
            with("d", pol(Manual, Manual, Auto)),
        )
    };
    let e = g.node_opts::<i32, _>(vec![d.erased()], |_| {}, named("e"));
    C15 {
        g,
        a,
        a2,
        b,
        d,
        e,
        runs,
    }
}

/// C-15 (a) — "B's COMPLETE settles B's pending mark at D as a value would; D runs once,
/// seeing B's terminal and C's value" (R-wave@4, R-terminals@2).
#[test]
fn c15a_terminal_and_value_in_one_batch() {
    let t = c15_build();
    let (b_log, _ub) = rec(&t.b);
    let (d_log, _ud) = rec(&t.d);
    take(&b_log);
    take(&d_log);
    t.runs.borrow_mut().clear();
    t.g.batch(|| -> Result<(), ()> {
        t.a.complete();
        t.a2.set(5);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        take(&b_log),
        arrays(&[&["PENDING", "COMPLETE"]]),
        "B completes without a value"
    );
    assert_eq!(
        *t.runs.borrow(),
        vec![(Some("COMPLETE".to_owned()), vec![vec![5]])]
    );
    assert_eq!(take(&d_log), arrays(&[&["PENDING", "RESOLVED"]]));
    assert_eq!(t.d.status().output, OutputStatus::Open);
}

/// C-15 (b) — "D runs once with B's terminal alone; if it sends nothing it settles with
/// the kernel's RESOLVED and its dependents are not left pending".
#[test]
fn c15b_terminal_alone_settles_with_resolved() {
    let t = c15_build();
    let (d_log, _ud) = rec(&t.d);
    let (e_log, _ue) = rec(&t.e);
    take(&d_log);
    take(&e_log);
    t.runs.borrow_mut().clear();
    t.a.complete();
    assert_eq!(
        *t.runs.borrow(),
        vec![(Some("COMPLETE".to_owned()), Vec::<Vec<i32>>::new())]
    );
    assert_eq!(take(&d_log), arrays(&[&["PENDING", "RESOLVED"]]));
    assert_eq!(take(&e_log), arrays(&[&["PENDING", "RESOLVED"]]));
    assert_ne!(t.e.status().cache, CacheStatus::Stale);
}

/// C-15 (c) — "D runs once with B's ERROR and C's value".
#[test]
fn c15c_error_and_value_in_one_wave() {
    let t = c15_build();
    let (d_log, _ud) = rec(&t.d);
    take(&d_log);
    t.runs.borrow_mut().clear();
    t.g.batch(|| -> Result<(), ()> {
        t.a.error("e");
        t.a2.set(5);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        *t.runs.borrow(),
        vec![(Some("ERROR e".to_owned()), vec![vec![5]])]
    );
    assert_eq!(take(&d_log), arrays(&[&["PENDING", "RESOLVED"]]));
    assert_eq!(t.d.status().output, OutputStatus::Open);
}

// ── C-16 ────────────────────────────────────────────────────────────────────

/// C-16 — "While Q is quiet, A's waves mark no dependent of Q pending and reach no sink
/// of Q, not even PENDING, so E is never left waiting. What Q sends after returning is a
/// later wave, with the PENDING prefix, in which E runs once. A new subscriber gets Q's
/// last array in its START." (R-wave@4, R-subscription@5)
#[test]
fn c16_quiet_node_absorbs_waves_and_publishes_later() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let slot: Slot = Rc::new(RefCell::new(None));
    let q = {
        cl!(slot);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                let mut held = ctx
                    .state_get::<Vec<i32>>()
                    .map(|v| (*v).clone())
                    .unwrap_or_default();
                held.extend(ctx.dep(0).values::<i32>().iter().map(|v| **v));
                ctx.state_set(held);
                *slot.borrow_mut() = Some(ctx.defer());
            },
            with("q", quiet(NodeOpts::default())),
        )
    };
    let e_runs = Rc::new(Cell::new(0usize));
    let e = {
        cl!(e_runs);
        g.node_opts::<i32, _>(
            vec![q.erased()],
            move |_| e_runs.set(e_runs.get() + 1),
            named("e"),
        )
    };
    let (q_log, _uq) = rec(&q);
    let (e_log, _ue) = rec(&e);
    take(&q_log);
    take(&e_log);
    let before = e_runs.get();
    for v in 1..=3 {
        a.set(v);
        assert_ne!(
            e.status().cache,
            CacheStatus::Stale,
            "E is never left waiting"
        );
    }
    assert!(
        take(&q_log).is_empty(),
        "nothing reaches Q's sink, not even PENDING"
    );
    assert!(take(&e_log).is_empty());
    assert_eq!(e_runs.get(), before);

    send(&slot, vec![data(1), data(2), data(3)]);
    assert_eq!(
        take(&q_log),
        arrays(&[&["PENDING", "DATA 1", "DATA 2", "DATA 3"]])
    );
    assert_eq!(e_runs.get(), before + 1, "E runs once");
    let (late, _ul) = rec(&q);
    assert_eq!(
        take(&late),
        arrays(&[&["START", "DATA 1", "DATA 2", "DATA 3"]])
    );
}

/// C-16 — "Q passes the auto INVALIDATE on at once and marks its cone pending as it
/// does, so F settles once in A's wave and its function runs once, seeing both legs
/// invalidated." (R-invalidation@2, R-wave@4)
#[test]
fn c16_quiet_auto_invalidate_settles_a_manual_diamond_once() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let slot: Slot = Rc::new(RefCell::new(None));
    let q = {
        cl!(slot);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| *slot.borrow_mut() = Some(ctx.defer()),
            with("q", quiet(NodeOpts::default())),
        )
    };
    let b = g.node_opts::<i32, _>(vec![q.erased()], fwd, named("b"));
    let c = g.node_opts::<i32, _>(vec![q.erased()], fwd, named("c"));
    let f_runs: Shared<(bool, bool)> = Rc::new(RefCell::new(Vec::new()));
    let f = {
        cl!(f_runs);
        g.node_opts::<i32, _>(
            vec![b.erased(), c.erased()],
            move |ctx| {
                let inv = (ctx.dep(0).invalidated(), ctx.dep(1).invalidated());
                f_runs.borrow_mut().push(inv);
                if inv.0 || inv.1 {
                    ctx.down(vec![Message::Invalidate]);
                } else if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*v))]);
                }
            },
            with("f", pol(Auto, Auto, Manual)),
        )
    };
    let (q_log, _uq) = rec(&q);
    let (f_log, _uf) = rec(&f);
    send(&slot, vec![data(7)]);
    assert_eq!(f.cache(), Some(7));
    take(&q_log);
    take(&f_log);
    f_runs.borrow_mut().clear();

    a.invalidate();
    assert_eq!(take(&q_log), arrays(&[&["PENDING", "INVALIDATE"]]));
    assert_eq!(
        *f_runs.borrow(),
        vec![(true, true)],
        "F runs once, both legs"
    );
    assert_eq!(take(&f_log), arrays(&[&["PENDING", "INVALIDATE"]]));
    assert_ne!(f.status().cache, CacheStatus::Stale);
}

/// C-16 — "let Q emit DATA in the invocation that sees its last dependency end ... Its
/// output arrays and the automatic COMPLETE array form one later wave, function arrays
/// first and COMPLETE separately last; a manual-terminal dependent runs once seeing
/// both." (R-wave@4, R-terminals@2)
#[test]
fn c16_quiet_last_output_and_auto_complete_are_one_later_wave() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let q = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| {
            if ctx.dep(0).terminal().is_some() {
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(99))]);
            }
        },
        with("q", quiet(NodeOpts::default())),
    );
    let m_runs: Shared<(Vec<Vec<i32>>, Option<String>)> = Rc::new(RefCell::new(Vec::new()));
    let m = {
        cl!(m_runs);
        g.node_opts::<i32, _>(
            vec![q.erased()],
            move |ctx| {
                m_runs
                    .borrow_mut()
                    .push((w(ctx.dep(0)), term(ctx.dep(0).terminal())));
            },
            with("m", pol(Manual, Manual, Auto)),
        )
    };
    let (q_log, _uq) = rec(&q);
    let _um = m.subscribe(|_| {});
    take(&q_log);
    m_runs.borrow_mut().clear();
    a.complete();
    assert_eq!(
        take(&q_log),
        arrays(&[&["PENDING", "DATA 99"], &["PENDING", "COMPLETE"]])
    );
    assert_eq!(
        *m_runs.borrow(),
        vec![(vec![vec![99]], Some("COMPLETE".to_owned()))],
        "the dependent runs once on both"
    );
}

/// C-16 QA2 — "a=1, b=1, quiet q(a), ordinary d(q,b) emits their sum only when both
/// inputs have values. Subscribe d, then batch invalidate(a), error(a, boom), set(b,2).
/// Run the four combinations of q INVALIDATE policy auto/manual and q initially
/// retaining DATA1/retaining nothing." Expect: no DATA after the batch; with retained
/// DATA q forwards the INVALIDATE in the current wave before publishing ERROR in a later
/// wave; without it no INVALIDATE is emitted; auto ERROR forces the preceding
/// invalidation also under the manual INVALIDATE policy (R-terminals@2,
/// R-invalidation@2, R-wave@4).
///
/// Not written: "If the lifetime closes between immediate invalidation and later ERROR,
/// the ERROR is dropped" — the scenario gives no input that closes it there.
#[test]
fn c16_qa2_quiet_invalidate_then_auto_error_cross_axis() {
    for q_policy in [Auto, Manual] {
        for retains in [true, false] {
            let g = graph();
            let a = g.state_opts(1i32, named("a"));
            let b = g.state_opts(1i32, named("b"));
            let q = g.node_opts::<i32, _>(
                vec![a.erased()],
                move |ctx| {
                    if retains && !ctx.dep(0).raw_waves().is_empty() {
                        fwd(ctx);
                    }
                },
                with("q", quiet(pol(Auto, Auto, q_policy))),
            );
            let d = g.node_opts::<i32, _>(
                vec![q.erased(), b.erased()],
                |ctx| {
                    if let (Some(x), Some(y)) =
                        (ctx.dep(0).value::<i32>(), ctx.dep(1).value::<i32>())
                    {
                        ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*x + *y))]);
                    }
                },
                named("d"),
            );
            let (q_log, _uq) = rec(&q);
            let (d_log, _ud) = rec(&d);
            let case = format!("q {q_policy:?}, retains {retains}");
            if retains {
                assert_eq!(take(&q_log), arrays(&[&["START", "DATA 1"]]), "{case}");
                assert_eq!(take(&d_log), arrays(&[&["START", "DATA 2"]]), "{case}");
            } else {
                assert_eq!(take(&q_log), arrays(&[&["START"]]), "{case}");
                assert_eq!(take(&d_log), arrays(&[&["START"]]), "{case}");
            }
            g.batch(|| -> Result<(), ()> {
                a.invalidate();
                a.error("boom");
                b.set(2);
                Ok(())
            })
            .unwrap();
            let q_after = take(&q_log);
            if retains {
                assert_eq!(
                    q_after,
                    arrays(&[&["PENDING", "INVALIDATE"], &["PENDING", "ERROR boom"]]),
                    "{case}"
                );
            } else {
                assert_eq!(q_after, arrays(&[&["PENDING", "ERROR boom"]]), "{case}");
            }
            let d_after = take(&d_log);
            assert!(
                d_after.iter().flatten().all(|m| !m.starts_with("DATA")),
                "{case}: no DATA after the batch: {d_after:?}"
            );
            assert_eq!(
                d_after.last().and_then(|a| a.last()).map(String::as_str),
                Some("ERROR boom"),
                "{case}: {d_after:?}"
            );
        }
    }
}

// ── C-17 ────────────────────────────────────────────────────────────────────

/// C-17 — "D's function sees C's ERROR as input and D stays open; once every dependency
/// has ended, by COMPLETE or ERROR, D completes after the run that sees the last
/// terminal, in both orders, and exactly once. Dctrl ends with C's ERROR at once without
/// running its function." (R-terminals@2)
#[test]
fn c17_ended_dependency_counts_toward_auto_complete_in_any_order() {
    for c_first in [true, false] {
        let g = graph();
        let (b, b_slot) = driven(&g, "b");
        let (c, c_slot) = driven(&g, "c");
        let d_runs: Shared<(Option<String>, Option<String>)> = Rc::new(RefCell::new(Vec::new()));
        let d = {
            cl!(d_runs);
            g.node_opts::<i32, _>(
                vec![b.erased(), c.erased()],
                move |ctx| {
                    d_runs
                        .borrow_mut()
                        .push((term(ctx.dep(0).terminal()), term(ctx.dep(1).terminal())));
                    fwd(ctx);
                },
                with("d", pol(Auto, Manual, Auto)),
            )
        };
        let ctrl_runs = Rc::new(Cell::new(0usize));
        let dctrl = {
            cl!(ctrl_runs);
            g.node_opts::<i32, _>(
                vec![b.erased(), c.erased()],
                move |_| ctrl_runs.set(ctrl_runs.get() + 1),
                named("dctrl"),
            )
        };
        let (d_log, _ud) = rec(&d);
        let (ctrl_log, _uc) = rec(&dctrl);
        take(&d_log);
        take(&ctrl_log);
        d_runs.borrow_mut().clear();
        let ctrl_before = ctrl_runs.get();
        let case = if c_first { "C first" } else { "B first" };

        if c_first {
            send(&c_slot, vec![err("e")]);
            assert_eq!(*d_runs.borrow(), vec![(None, Some("ERROR e".to_owned()))]);
            assert_eq!(d.status().output, OutputStatus::Open, "{case}");
            assert_eq!(take(&d_log), arrays(&[&["PENDING", "RESOLVED"]]));
            assert_eq!(take(&ctrl_log), arrays(&[&["PENDING", "ERROR e"]]));
            assert_eq!(ctrl_runs.get(), ctrl_before, "Dctrl does not run");
            send(&b_slot, vec![data(5), Message::Complete]);
            assert_eq!(
                take(&d_log),
                arrays(&[&["PENDING", "DATA 5"], &["PENDING", "COMPLETE"]]),
                "{case}"
            );
        } else {
            send(&b_slot, vec![data(5), Message::Complete]);
            assert_eq!(take(&d_log), arrays(&[&["PENDING", "DATA 5"]]), "{case}");
            assert_eq!(d.status().output, OutputStatus::Open);
            take(&ctrl_log);
            let ctrl_mid = ctrl_runs.get();
            send(&c_slot, vec![err("e")]);
            assert_eq!(
                d_runs.borrow().last().cloned(),
                Some((None, Some("ERROR e".to_owned())))
            );
            assert_eq!(take(&d_log), arrays(&[&["PENDING", "COMPLETE"]]), "{case}");
            assert_eq!(take(&ctrl_log), arrays(&[&["PENDING", "ERROR e"]]));
            assert_eq!(ctrl_runs.get(), ctrl_mid, "Dctrl does not run");
        }
        assert_eq!(d.status().output, OutputStatus::Completed, "{case}");
    }
}

/// C-17 — "Repeat with D quiet and a function that emits one final DATA on the last
/// terminal, and a manual-terminal dependent of D. The quiet final DATA array and
/// automatic COMPLETE array are delivered in one subsequent wave, so the dependent runs
/// once on both." (R-terminals@2, R-wave@4)
#[test]
fn c17_quiet_final_data_and_auto_complete_reach_a_dependent_in_one_wave() {
    for c_first in [true, false] {
        let g = graph();
        let (b, b_slot) = driven(&g, "b");
        let (c, c_slot) = driven(&g, "c");
        let d = g.node_opts::<i32, _>(
            vec![b.erased(), c.erased()],
            |ctx| {
                let mut ended = ctx.state_get::<usize>().map_or(0, |n| *n);
                ended += ctx.deps().filter(|d| d.terminal().is_some()).count();
                ctx.state_set(ended);
                if ended == 2 {
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(99))]);
                }
            },
            with("d", quiet(pol(Auto, Manual, Auto))),
        );
        let m_runs: Shared<(Vec<Vec<i32>>, Option<String>)> = Rc::new(RefCell::new(Vec::new()));
        let m = {
            cl!(m_runs);
            g.node_opts::<i32, _>(
                vec![d.erased()],
                move |ctx| {
                    m_runs
                        .borrow_mut()
                        .push((w(ctx.dep(0)), term(ctx.dep(0).terminal())));
                },
                with("m", pol(Manual, Manual, Auto)),
            )
        };
        let (d_log, _ud) = rec(&d);
        let _um = m.subscribe(|_| {});
        take(&d_log);
        if c_first {
            send(&c_slot, vec![err("e")]);
            m_runs.borrow_mut().clear();
            take(&d_log);
            send(&b_slot, vec![data(5), Message::Complete]);
        } else {
            send(&b_slot, vec![data(5), Message::Complete]);
            m_runs.borrow_mut().clear();
            take(&d_log);
            send(&c_slot, vec![err("e")]);
        }
        let case = if c_first { "C first" } else { "B first" };
        assert_eq!(
            take(&d_log),
            arrays(&[&["PENDING", "DATA 99"], &["PENDING", "COMPLETE"]]),
            "{case}"
        );
        assert_eq!(
            *m_runs.borrow(),
            vec![(vec![vec![99]], Some("COMPLETE".to_owned()))],
            "{case}: the dependent runs once on both"
        );
    }
}

// ── C-23 ────────────────────────────────────────────────────────────────────

type DepSeen = (
    String,
    Vec<Vec<serde_json::Value>>,
    Option<serde_json::Value>,
    Option<String>,
);

fn seen_json(d: DepView<'_>) -> DepSeen {
    (
        d.id().to_owned(),
        d.waves::<serde_json::Value>()
            .iter()
            .map(|a| a.iter().map(|v| (**v).clone()).collect())
            .collect(),
        d.value::<serde_json::Value>().map(|v| (*v).clone()),
        term(d.terminal()),
    )
}

/// C-23 — "For each dependency ctx.deps[i] gives its id, this run's arrays as DATA
/// payloads in order (a RESOLVED array is []), its terminal in this run or null, and the
/// latest value received." Clauses (a)-(e) and the manual INVALIDATE flag
/// (R-invocation@4, R-messages@1, R-sentinel@1).
///
/// (f) "DATA SENTINEL is rejected" cannot be written: a Rust DATA always carries a
/// payload (SENTINEL is the absence of one).
#[test]
fn c23_ctx_deps_gives_id_arrays_terminal_and_latest() {
    let g = graph();
    let ctl = g.state_opts(0i32, named("ctl"));
    // A sends a scripted array for each value of ctl.
    let a = g.node_opts::<serde_json::Value, _>(
        vec![ctl.erased()],
        |ctx| match *ctx.dep(0).value::<i32>().unwrap() {
            2 => ctx.down(vec![
                jdata(json!(1)),
                jdata(json!(2)),
                Message::Invalidate,
                jdata(json!(3)),
            ]),
            3 => ctx.down(vec![jdata(serde_json::Value::Null)]),
            4 => ctx.down(vec![jdata(json!([]))]),
            5 => ctx.down(vec![Message::Complete]),
            _ => {}
        },
        named("a"),
    );
    let b = g.state_empty_opts::<serde_json::Value>(named("b"));
    let seen: Shared<(DepSeen, DepSeen)> = Rc::new(RefCell::new(Vec::new()));
    let n = {
        cl!(seen);
        g.node_opts::<i32, _>(
            vec![a.erased(), b.erased()],
            move |ctx| {
                seen.borrow_mut()
                    .push((seen_json(ctx.dep(0)), seen_json(ctx.dep(1))));
            },
            with("n", pol(Manual, Manual, Auto)),
        )
    };
    let _u = n.subscribe(|_| {});
    let last = || seen.borrow().last().cloned().unwrap();
    let nothing: Vec<Vec<serde_json::Value>> = Vec::new();

    // (a) B only: A's entry has no arrays and no latest value yet.
    b.set(json!(7));
    let (sa, sb) = last();
    assert_eq!(sa, ("a".to_owned(), nothing.clone(), None, None));
    assert_eq!(
        sb,
        ("b".to_owned(), vec![vec![json!(7)]], Some(json!(7)), None)
    );

    // (b) A sends RESOLVED alone: one empty array.
    ctl.set(1);
    assert_eq!(last().0 .1, vec![Vec::<serde_json::Value>::new()]);

    // (c) [DATA 1, DATA 2, INVALIDATE, DATA 3]: N sees [3].
    ctl.set(2);
    let (sa, sb) = last();
    assert_eq!(sa.1, vec![vec![json!(3)]]);
    assert_eq!(sa.2, Some(json!(3)));
    assert_eq!(sb.1, nothing);

    // (d) null and [] are ordinary payloads.
    ctl.set(3);
    assert_eq!(last().0 .1, vec![vec![serde_json::Value::Null]]);
    assert_eq!(last().0 .2, Some(serde_json::Value::Null));
    ctl.set(4);
    assert_eq!(last().0 .1, vec![vec![json!([])]]);

    // (e) terminals are not arrays.
    g.batch(|| -> Result<(), ()> {
        ctl.set(5);
        b.error("e");
        Ok(())
    })
    .unwrap();
    let (sa, sb) = last();
    assert_eq!(sa.1, nothing);
    assert_eq!(sa.3.as_deref(), Some("COMPLETE"));
    assert_eq!(sb.1, nothing);
    assert_eq!(sb.3.as_deref(), Some("ERROR e"));

    // Under the manual INVALIDATE policy the input says an INVALIDATE arrived.
    let x = g.state_opts(1i32, named("x"));
    let flags: Rc<RefCell<Vec<bool>>> = Rc::new(RefCell::new(Vec::new()));
    let m = {
        cl!(flags);
        g.node_opts::<i32, _>(
            vec![x.erased()],
            move |ctx| flags.borrow_mut().push(ctx.dep(0).invalidated()),
            with("m", pol(Auto, Auto, Manual)),
        )
    };
    let _um = m.subscribe(|_| {});
    x.invalidate();
    assert_eq!(*flags.borrow(), vec![false, true]);
}

// ── C-26 ────────────────────────────────────────────────────────────────────

/// C-26 — "the message set is closed: PULL, PAUSE, RESUME and TEARDOWN are not
/// messages" (R-messages@1, R-no-imperative@2).
///
/// In Rust the four cannot be written (no variant), so none can be sent or reach a
/// sink; this checks the closed set by exhaustive match, and that control is ordinary
/// DATA on a declared edge: a controller writes a state the target declares.
#[test]
fn c26_message_set_is_closed_and_control_is_a_declared_state() {
    fn kind<T>(m: &Message<T>) -> &'static str {
        match m {
            Message::Start => "START",
            Message::Pending => "PENDING",
            Message::Data(_) => "DATA",
            Message::Resolved => "RESOLVED",
            Message::Invalidate => "INVALIDATE",
            Message::Complete => "COMPLETE",
            Message::Error(_) => "ERROR",
        }
    }
    assert_eq!(kind(&Message::<i32>::Invalidate), "INVALIDATE");
    let g = graph();
    let pause = g.state_opts(false, named("pause"));
    let src = g.state_opts(1i32, named("src"));
    let n = g.node_opts::<i32, _>(
        vec![src.erased(), pause.erased()],
        |ctx| {
            if !*ctx.dep(1).value::<bool>().unwrap() {
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                    *ctx.dep(0).value::<i32>().unwrap(),
                ))]);
            }
        },
        named("n"),
    );
    let (log, _u) = rec(&n);
    take(&log);
    pause.set(true);
    src.set(2);
    assert_eq!(n.cache(), Some(1));
    pause.set(false);
    assert_eq!(n.cache(), Some(2));
    assert!(take(&log).iter().flatten().all(|m| !m.starts_with("ERROR")));
}

// ── C-28 ────────────────────────────────────────────────────────────────────

/// C-28 — "All three occurrences reach each sink in one array with one PENDING prefix,
/// and D runs once after B and C settle, seeing them. Separate calls stay separate
/// arrays, each with its own PENDING prefix; the batch delivers one accumulated array per
/// node at commit." (R-wave@4, R-messages@1)
#[test]
fn c28_one_down_is_one_array_and_separate_calls_stay_separate() {
    let g = graph();
    let t = g.state_opts(0i32, named("t"));
    let a = g.node_opts::<i32, _>(
        vec![t.erased()],
        |ctx| match *ctx.dep(0).value::<i32>().unwrap() {
            1 => ctx.down(vec![data(23), data(23), data(30)]),
            2 => {
                ctx.down(vec![data(23)]);
                ctx.down(vec![data(23)]);
                ctx.down(vec![data(30)]);
            }
            _ => {}
        },
        named("a"),
    );
    let b = g.node_opts::<i32, _>(vec![a.erased()], fwd, named("b"));
    let c = g.node_opts::<i32, _>(vec![a.erased()], fwd, named("c"));
    let d_runs: Shared<(IntArrays, IntArrays)> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(d_runs);
        g.node_opts::<i32, _>(
            vec![b.erased(), c.erased()],
            move |ctx| d_runs.borrow_mut().push((w(ctx.dep(0)), w(ctx.dep(1)))),
            named("d"),
        )
    };
    let (s1, _u1) = rec(&a);
    let (s2, _u2) = rec(&a);
    let _ud = d.subscribe(|_| {});
    take(&s1);
    take(&s2);
    d_runs.borrow_mut().clear();

    t.set(1);
    let one = arrays(&[&["PENDING", "DATA 23", "DATA 23", "DATA 30"]]);
    assert_eq!(take(&s1), one);
    assert_eq!(take(&s2), one);
    assert_eq!(
        *d_runs.borrow(),
        vec![(vec![vec![23, 23, 30]], vec![vec![23, 23, 30]])]
    );
    d_runs.borrow_mut().clear();

    t.set(2);
    let three = arrays(&[
        &["PENDING", "DATA 23"],
        &["PENDING", "DATA 23"],
        &["PENDING", "DATA 30"],
    ]);
    assert_eq!(take(&s1), three);
    assert_eq!(take(&s2), three);
    assert_eq!(d_runs.borrow().len(), 1, "D runs once per wave");

    let h = g.state_opts(0i32, named("h"));
    let (hl, _uh) = rec(&h);
    take(&hl);
    g.batch(|| -> Result<(), ()> {
        h.set(23);
        h.set(23);
        h.set(30);
        Ok(())
    })
    .unwrap();
    assert_eq!(take(&hl), one);
}

/// C-28 — "Sink requests run only after the whole fanout of the current wave, so no
/// sink is cut off mid-array." One sink callback requests a set and a subscription
/// (R-request-order@7, R-wave@4).
#[test]
fn c28_sink_requests_run_after_the_whole_fanout() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let other = g.state_opts(0i32, named("other"));
    let ev = events();
    let kept: Rc<RefCell<Vec<Unsub>>> = Rc::new(RefCell::new(Vec::new()));
    let _u1 = {
        let a_handle = a.clone();
        cl!(ev, other, kept);
        let first = Rc::new(Cell::new(true));
        a.subscribe(move |msgs: &[Message<AnyValue>]| {
            if !msgs.iter().any(|m| matches!(m, Message::Data(_))) || !first.get() {
                return;
            }
            if msgs.iter().any(|m| matches!(m, Message::Start)) {
                return;
            }
            first.set(false);
            push(&ev, "s1 gets the array");
            other.set(5);
            let ev2 = ev.clone();
            kept.borrow_mut()
                .push(a_handle.subscribe(move |msgs: &[Message<AnyValue>]| {
                    if msgs.iter().any(|m| matches!(m, Message::Start)) {
                        push(&ev2, "t START");
                    }
                }));
        })
    };
    let _u2 = {
        cl!(ev);
        a.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "s2 gets the array");
            }
        })
    };
    let _uo = {
        cl!(ev);
        other.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "other written");
            }
        })
    };
    a.set(1);
    assert_eq!(
        evs(&ev),
        vec![
            "s1 gets the array",
            "s2 gets the array",
            "other written",
            "t START"
        ]
    );
}

/// C-28 — "ctx.down rejects output containing PENDING; uncaught, that is the node's
/// ERROR. [DATA 1, INVALIDATE, DATA 2, DATA 3] is published as [PENDING, INVALIDATE] then
/// [PENDING, DATA 2, DATA 3]. RESOLVED in node output is rejected, as PENDING is, and
/// ends its node with ERROR" (R-wave@4, R-failure@5).
#[test]
fn c28_kernel_only_output_is_rejected_and_an_array_splits_at_invalidate() {
    let g = graph();
    let t = g.state_opts(0i32, named("t"));
    let make = |id: &str, wave: fn() -> Vec<Message<AnyValue>>| {
        g.node_opts::<i32, _>(
            vec![t.erased()],
            move |ctx| {
                if *ctx.dep(0).value::<i32>().unwrap() == 0 {
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(0))]);
                } else {
                    ctx.down(wave());
                }
            },
            named(id),
        )
    };
    let pending = make("pending", || vec![data(1), Message::Pending]);
    let split = make("split", || {
        vec![data(1), Message::Invalidate, data(2), data(3)]
    });
    let data_resolved = make("data_resolved", || vec![data(2), Message::Resolved]);
    let resolved = make("resolved", || vec![Message::Resolved]);
    let logs: Vec<(Rec, Unsub)> = [&pending, &split, &data_resolved, &resolved]
        .into_iter()
        .map(rec)
        .collect();
    for (l, _) in &logs {
        take(l);
    }
    t.set(1);
    assert_eq!(kinds(&take(&logs[0].0)), arrays(&[&["PENDING", "ERROR"]]));
    assert_eq!(pending.status().output, OutputStatus::Errored);
    assert_eq!(
        take(&logs[1].0),
        arrays(&[&["PENDING", "INVALIDATE"], &["PENDING", "DATA 2", "DATA 3"]])
    );
    assert_eq!(kinds(&take(&logs[2].0)), arrays(&[&["PENDING", "ERROR"]]));
    assert_eq!(data_resolved.status().output, OutputStatus::Errored);
    assert_eq!(kinds(&take(&logs[3].0)), arrays(&[&["PENDING", "ERROR"]]));
    assert_eq!(resolved.status().output, OutputStatus::Errored);
}

/// C-28 — "In a host batch, stage DATA and COMPLETE for a state, then try DATA after the
/// staged COMPLETE and catch its rejection ... The caught host rejection leaves earlier
/// staging unchanged, and the host batch commits [PENDING, DATA, COMPLETE]."
#[test]
fn c28_host_batch_rejects_data_after_a_staged_complete() {
    let g = graph();
    let s = g.state_opts(0i32, named("s"));
    let (log, _u) = rec(&s);
    take(&log);
    let caught = g
        .batch(|| -> Result<bool, ()> {
            s.set(1);
            s.complete();
            Ok(panics(|| s.set(2)))
        })
        .unwrap();
    assert!(caught, "the DATA after the staged COMPLETE is rejected");
    assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 1", "COMPLETE"]]));
}

/// C-28 — "Separately issue late ctx.down requests for DATA, a rejected RESOLVED,
/// COMPLETE, then DATA again ... Late output requests keep separate arrays/waves after
/// commit; the request after COMPLETE is dropped on the closed lifetime, rather than
/// rejected as part of host staging." (R-request-order@7, R-lifetime@2)
#[test]
fn c28_late_output_in_a_batch_keeps_separate_arrays_after_commit() {
    let g = graph();
    let h = g.state_opts(0i32, named("h"));
    let (p, slot) = driven(&g, "p");
    let (hl, _uh) = rec(&h);
    let (pl, _up) = rec(&p);
    take(&hl);
    take(&pl);
    let outcome = g
        .batch(|| -> Result<(bool, bool), ()> {
            h.set(1);
            send(&slot, vec![data(1)]);
            let resolved_rejected = panics(|| send(&slot, vec![Message::Resolved]));
            send(&slot, vec![Message::Complete]);
            let after_complete_threw = panics(|| send(&slot, vec![data(2)]));
            assert!(take(&pl).is_empty(), "nothing is delivered in the body");
            Ok((resolved_rejected, after_complete_threw))
        })
        .unwrap();
    assert_eq!(outcome, (true, false));
    assert_eq!(take(&hl), arrays(&[&["PENDING", "DATA 1"]]));
    assert_eq!(
        take(&pl),
        arrays(&[&["PENDING", "DATA 1"], &["PENDING", "COMPLETE"]])
    );
}

/// C-28 — "The batch opened from a callback stages its writes and commits after the
/// current wave as one wave." (R-request-order@7)
#[test]
fn c28_batch_opened_from_a_sink_commits_after_the_wave_as_one_wave() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let x = g.state_opts(0i32, named("x"));
    let y = g.state_opts(0i32, named("y"));
    let z_runs: Shared<(Option<i32>, Option<i32>)> = Rc::new(RefCell::new(Vec::new()));
    let z = {
        cl!(z_runs);
        g.node_opts::<i32, _>(
            vec![x.erased(), y.erased()],
            move |ctx| {
                z_runs.borrow_mut().push((
                    ctx.dep(0).value::<i32>().map(|v| *v),
                    ctx.dep(1).value::<i32>().map(|v| *v),
                ));
            },
            named("z"),
        )
    };
    let _uz = z.subscribe(|_| {});
    let ev = events();
    let _u1 = {
        cl!(g, x, y, ev);
        a.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "s1");
                g.batch(|| -> Result<(), ()> {
                    x.set(1);
                    y.set(2);
                    Ok(())
                })
                .unwrap();
                push(&ev, format!("s1 after batch, x={:?}", x.cache()));
            }
        })
    };
    let _u2 = {
        cl!(ev);
        a.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "s2");
            }
        })
    };
    let _ux = {
        cl!(ev);
        x.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "x commit");
            }
        })
    };
    z_runs.borrow_mut().clear();
    a.set(1);
    assert_eq!(
        evs(&ev),
        vec!["s1", "s1 after batch, x=Some(0)", "s2", "x commit"]
    );
    assert_eq!(
        *z_runs.borrow(),
        vec![(Some(1), Some(2))],
        "one commit wave"
    );
}

/// C-28 — "The sink failure goes to the host reporter and rolls nothing back." A sink
/// throws after a commit (R-failure@5).
#[test]
fn c28_a_sink_throw_after_a_commit_goes_to_the_reporter() {
    let reports: Reports = Rc::new(RefCell::new(Vec::new()));
    let g = reporting_graph(&reports);
    let a = g.state_opts(0i32, named("a"));
    let _u1 = a.subscribe(|msgs: &[Message<AnyValue>]| {
        if msgs.iter().any(|m| matches!(m, Message::Pending)) {
            panic!("sink boom");
        }
    });
    let (log, _u2) = rec(&a);
    take(&log);
    g.batch(|| -> Result<(), ()> {
        a.set(1);
        Ok(())
    })
    .unwrap();
    assert_eq!(a.cache(), Some(1), "nothing is rolled back");
    assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 1"]]));
    assert_eq!(
        *reports.borrow(),
        vec![HostFailure {
            source: "sink".into(),
            error: "sink boom".into()
        }]
    );
}

// ── C-29 ────────────────────────────────────────────────────────────────────

struct C29 {
    g: Graph,
    a: State<i32>,
    c: State<i32>,
    b: Node<i32>,
    kept: Slot,
    ev: Events,
}

fn c29_build() -> C29 {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let c = g.state_opts(5i32, named("c"));
    let kept: Slot = Rc::new(RefCell::new(None));
    let ev = events();
    let b = {
        cl!(kept, ev);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                *kept.borrow_mut() = Some(ctx.defer());
                if ctx.dep_len() > 1 {
                    push(&ev, "b runs on [a, c]");
                }
                let sum: i32 = ctx
                    .deps()
                    .filter_map(|d| d.value::<i32>().map(|v| *v))
                    .sum();
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(sum))]);
            },
            named("b"),
        )
    };
    C29 {
        g,
        a,
        c,
        b,
        kept,
        ev,
    }
}

/// C-29 — "Nothing is delivered and nothing changes while the body runs; the read inside
/// the body returns the retained value. When the body returns, the sets commit as one
/// wave with PENDING prefixes; then the subscribe and the rewire run in request order,
/// against the committed topology, before any request the commit wave itself makes, so t
/// starts from the committed value." (R-request-order@7, R-wave@4)
#[test]
fn c29_batch_delivers_nothing_before_commit_and_topology_follows_it() {
    let t = c29_build();
    let (s_log, _us) = rec(&t.b);
    let (c_log, _uc) = rec(&t.c);
    take(&s_log);
    take(&c_log);
    // A request the commit wave makes: s's callback subscribes u to C.
    let kept_u: Rc<RefCell<Vec<Unsub>>> = Rc::new(RefCell::new(Vec::new()));
    let _us2 = {
        let (c, ev, kept_u) = (t.c.clone(), t.ev.clone(), kept_u.clone());
        let first = Rc::new(Cell::new(true));
        t.b.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) && first.replace(false) {
                let ev = ev.clone();
                kept_u
                    .borrow_mut()
                    .push(c.subscribe(move |msgs: &[Message<AnyValue>]| {
                        if msgs.iter().any(|m| matches!(m, Message::Start)) {
                            push(&ev, "u START");
                        }
                    }));
            }
        })
    };
    let t_log: Rec = Rc::new(RefCell::new(Vec::new()));
    let keep_t: Rc<RefCell<Option<Unsub>>> = Rc::new(RefCell::new(None));
    let read =
        t.g.batch(|| -> Result<Option<i32>, ()> {
            t.a.set(2);
            let (tl, ev) = (t_log.clone(), t.ev.clone());
            *keep_t.borrow_mut() = Some(t.b.subscribe(move |msgs: &[Message<AnyValue>]| {
                if msgs.iter().any(|m| matches!(m, Message::Start)) {
                    push(&ev, "t START");
                }
                tl.borrow_mut().push(msgs.iter().map(fmt_msg).collect());
            }));
            let kept = t.kept.borrow_mut().take().unwrap();
            kept.rewire(vec![t.a.erased(), t.c.erased()]);
            *t.kept.borrow_mut() = Some(kept);
            assert!(take(&s_log).is_empty(), "nothing is delivered in the body");
            assert!(t_log.borrow().is_empty());
            assert_eq!(deps_of(&t.g, "b"), vec!["a"], "nothing changes in the body");
            Ok(t.a.cache())
        })
        .unwrap();
    assert_eq!(read, Some(1), "the read returns the retained value");
    assert_eq!(
        take(&s_log),
        arrays(&[&["PENDING", "DATA 2"], &["PENDING", "DATA 7"]]),
        "the commit wave, then the rewire's input wave"
    );
    assert_eq!(
        take(&t_log),
        arrays(&[&["START", "DATA 2"], &["PENDING", "DATA 7"]]),
        "t starts from the committed value"
    );
    assert_eq!(deps_of(&t.g, "b"), vec!["a", "c"]);
    assert_eq!(
        evs(&t.ev),
        vec!["t START", "b runs on [a, c]", "u START"],
        "the body's requests run before the commit wave's own"
    );
}

/// C-29 — "The throwing body delivers nothing and drops its sets and requests; there is
/// no compensating RESOLVED." (R-request-order@7)
#[test]
fn c29_a_throwing_body_delivers_nothing_and_drops_its_requests() {
    let t = c29_build();
    let (s_log, _us) = rec(&t.b);
    take(&s_log);
    let t_log: Rec = Rc::new(RefCell::new(Vec::new()));
    let keep_t: Rc<RefCell<Option<Unsub>>> = Rc::new(RefCell::new(None));
    let r = t.g.batch(|| -> Result<(), &str> {
        t.a.set(2);
        let tl = t_log.clone();
        *keep_t.borrow_mut() = Some(t.b.subscribe(move |msgs: &[Message<AnyValue>]| {
            tl.borrow_mut().push(msgs.iter().map(fmt_msg).collect());
        }));
        let kept = t.kept.borrow_mut().take().unwrap();
        kept.rewire(vec![t.a.erased(), t.c.erased()]);
        *t.kept.borrow_mut() = Some(kept);
        Err("thrown")
    });
    assert_eq!(r, Err("thrown"));
    assert!(take(&s_log).is_empty(), "nothing delivered, no RESOLVED");
    assert!(t_log.borrow().is_empty(), "the subscribe was dropped");
    assert_eq!(deps_of(&t.g, "b"), vec!["a"], "the rewire was dropped");
    assert_eq!(t.a.cache(), Some(1));
}

/// C-29 — "The nested batch joins the outer one: its set commits in the outer body's one
/// commit wave, and it returns its body's value." (R-request-order@7)
#[test]
fn c29_a_nested_batch_joins_the_outer_commit() {
    let g = graph();
    let x = g.state_opts(0i32, named("x"));
    let y = g.state_opts(0i32, named("y"));
    let runs: Shared<(Option<i32>, Option<i32>)> = Rc::new(RefCell::new(Vec::new()));
    let z = {
        cl!(runs);
        g.node_opts::<i32, _>(
            vec![x.erased(), y.erased()],
            move |ctx| {
                runs.borrow_mut().push((
                    ctx.dep(0).value::<i32>().map(|v| *v),
                    ctx.dep(1).value::<i32>().map(|v| *v),
                ));
            },
            named("z"),
        )
    };
    let (yl, _uy) = rec(&y);
    let _uz = z.subscribe(|_| {});
    take(&yl);
    runs.borrow_mut().clear();
    let inner = g
        .batch(|| -> Result<i32, ()> {
            x.set(1);
            let r = g.batch(|| -> Result<i32, ()> {
                y.set(2);
                Ok(42)
            });
            assert!(
                take(&yl).is_empty(),
                "the nested set waits for the outer commit"
            );
            r
        })
        .unwrap();
    assert_eq!(inner, 42);
    assert_eq!(*runs.borrow(), vec![(Some(1), Some(2))], "one commit wave");
    assert_eq!(take(&yl), arrays(&[&["PENDING", "DATA 2"]]));
}

/// C-29 — "Each function runs at the commit, in staging order: the first sees A's
/// retained value, the second the value set before it, the third no value"
/// (R-request-order@7).
#[test]
fn c29_set_functions_run_at_the_commit_in_staging_order() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let seen: Rc<RefCell<Vec<Option<i32>>>> = Rc::new(RefCell::new(Vec::new()));
    let updater = |out: i32| {
        let seen = seen.clone();
        StateWrite::from_fn(move |v: Option<&i32>| {
            seen.borrow_mut().push(v.copied());
            Some(out)
        })
    };
    g.batch(|| -> Result<(), ()> {
        a.set(updater(10));
        a.set(20);
        a.set(updater(30));
        a.invalidate();
        a.set(updater(40));
        assert!(seen.borrow().is_empty(), "the functions run at the commit");
        Ok(())
    })
    .unwrap();
    assert_eq!(*seen.borrow(), vec![Some(1), Some(20), None]);
    assert_eq!(a.cache(), Some(40));
}

/// C-29 — "the batch whose function throws commits nothing, not even its set of B"
/// (R-request-order@7).
#[test]
fn c29_a_throwing_set_function_fails_the_whole_commit() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.state_opts(1i32, named("b"));
    let (al, _ua) = rec(&a);
    let (bl, _ub) = rec(&b);
    take(&al);
    take(&bl);
    let _ = catch_unwind(AssertUnwindSafe(|| {
        g.batch(|| -> Result<(), ()> {
            b.set(2);
            a.set(StateWrite::from_fn(|_: Option<&i32>| -> Option<i32> {
                panic!("updater boom")
            }));
            Ok(())
        })
    }));
    assert!(take(&al).is_empty());
    assert!(take(&bl).is_empty(), "not even the set of B");
    assert_eq!((a.cache(), b.cache()), (Some(1), Some(1)));
}

/// C-29 — "a plain value equal to A's is written and starts a wave" (R-request-order@7).
#[test]
fn c29_a_plain_value_equal_to_the_current_one_is_written() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let (al, _ua) = rec(&a);
    take(&al);
    a.set(1);
    assert_eq!(take(&al), arrays(&[&["PENDING", "DATA 1"]]));
}

/// C-29 — "Called during a wave, the body runs at once and batch returns its value to the
/// callback; its read sees the value retained so far, and its set commits as a later
/// wave, after the current wave has reached every subscriber." (R-request-order@7)
#[test]
fn c29_a_batch_from_a_sink_returns_at_once_and_commits_later() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.node_opts::<i32, _>(vec![a.erased()], fwd, named("b"));
    let ev = events();
    let _us = {
        cl!(g, a, ev);
        let first = Rc::new(Cell::new(true));
        b.subscribe(move |msgs: &[Message<AnyValue>]| {
            for m in msgs {
                if let Message::Data(v) = m {
                    push(&ev, format!("s {}", payload(v)));
                }
            }
            if msgs.iter().any(|m| matches!(m, Message::Pending)) && first.replace(false) {
                let r = g.batch(|| -> Result<Option<i32>, ()> {
                    let read = a.cache();
                    a.set(read.unwrap_or(0) + 100);
                    Ok(read)
                });
                push(&ev, format!("batch returned {r:?}"));
            }
        })
    };
    let _us2 = {
        cl!(ev);
        b.subscribe(move |msgs: &[Message<AnyValue>]| {
            for m in msgs {
                if let Message::Data(v) = m {
                    push(&ev, format!("s2 {}", payload(v)));
                }
            }
        })
    };
    ev.borrow_mut().clear();
    a.set(2);
    assert_eq!(
        evs(&ev),
        vec![
            "s 2",
            "batch returned Ok(Some(2))",
            "s2 2",
            "s 102",
            "s2 102"
        ]
    );
}

// ── C-33 ────────────────────────────────────────────────────────────────────

/// C-33 — the lifetime clauses: "N's setup runs once per lifetime, before its first run;
/// the second run runs no setup and drops no cleanup, and N's cleanup runs once at
/// deactivation and reads the value of the last run. N's status is derived ... inactive
/// with an empty cache before the subscription, active and ready with a value, empty
/// after the INVALIDATE, closing while its cleanup runs, and completed once A's COMPLETE
/// has ended it. Deactivation releases N's dependencies first, so P's cleanup runs, then
/// runs N's cleanup: its throw goes to the host reporter and the close completes. The old
/// signal is aborted and private state is dropped. The old ctx.down is dropped. The new
/// lifetime has a distinct ctx and signal, runs N's setup again and runs its function on
/// fresh snapshots." (R-lifetime@2, R-failure@5, R-node@4)
#[test]
fn c33_lifetime_setup_status_cleanup_and_revoked_ctx() {
    struct Dropped(Rc<Cell<bool>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let reports: Reports = Rc::new(RefCell::new(Vec::new()));
    let g = reporting_graph(&reports);
    let ev = events();
    let a = g.state_opts(1i32, named("a"));
    let p = {
        cl!(ev);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            fwd,
            with(
                "p",
                NodeOpts::default().with_setup(move |_| {
                    let ev = ev.clone();
                    graphrefly::cleanup(move |_| push(&ev, "P cleanup"))
                }),
            ),
        )
    };
    let n_handle: Rc<RefCell<Option<Node<i32>>>> = Rc::new(RefCell::new(None));
    let signals: Rc<RefCell<Vec<AbortSignal>>> = Rc::new(RefCell::new(Vec::new()));
    let late: Slot = Rc::new(RefCell::new(None));
    let dropped = Rc::new(Cell::new(false));
    let n_runs = Rc::new(Cell::new(0usize));
    let n = {
        cl!(ev, n_handle, signals, late, dropped, n_runs);
        g.node_opts::<i32, _>(
            vec![p.erased()],
            move |ctx| {
                n_runs.set(n_runs.get() + 1);
                *late.borrow_mut() = Some(ctx.defer());
                if let Some(v) = ctx.dep(0).value::<i32>() {
                    ctx.state_set((*v, Dropped(dropped.clone())));
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*v))]);
                }
            },
            with(
                "n",
                NodeOpts::default().with_setup(move |ctx| {
                    push(&ev, "N setup");
                    signals.borrow_mut().push(ctx.signal());
                    let (ev, n_handle) = (ev.clone(), n_handle.clone());
                    graphrefly::cleanup(move |closing| {
                        let ran_on = closing.state_get::<(i32, Dropped)>().map(|s| s.0);
                        let lifecycle = n_handle.borrow().as_ref().map(|n| n.status().lifecycle);
                        push(&ev, format!("N cleanup {ran_on:?} {lifecycle:?}"));
                        panic!("N cleanup boom");
                    })
                }),
            ),
        )
    };
    *n_handle.borrow_mut() = Some(n.clone());

    let st = n.status();
    assert_eq!(
        (st.lifecycle, st.cache, st.output),
        (Lifecycle::Inactive, CacheStatus::Empty, OutputStatus::Open)
    );
    let u = n.subscribe(|_| {});
    let st = n.status();
    assert_eq!(
        (st.lifecycle, st.cache),
        (Lifecycle::Active, CacheStatus::Ready)
    );
    assert_eq!(evs(&ev), vec!["N setup"]);
    a.set(2);
    assert_eq!(n_runs.get(), 2);
    assert_eq!(evs(&ev), vec!["N setup"], "the second run runs no setup");
    a.invalidate();
    assert_eq!(n.status().cache, CacheStatus::Empty);
    a.set(3);
    assert_eq!(n.cache(), Some(3));

    u();
    assert_eq!(
        evs(&ev),
        vec!["N setup", "P cleanup", "N cleanup Some(3) Some(Closing)"]
    );
    assert_eq!(
        *reports.borrow(),
        vec![HostFailure {
            source: "cleanup".into(),
            error: "N cleanup boom".into()
        }]
    );
    assert_eq!(
        n.status().lifecycle,
        Lifecycle::Inactive,
        "the close completes"
    );
    assert!(signals.borrow()[0].is_aborted());
    assert!(dropped.get(), "private state is dropped");
    let old = late.borrow_mut().take().unwrap();
    old.down(vec![data(999)]);
    assert_eq!(n.cache(), None, "the old ctx.down is dropped");

    let (log, _u2) = rec(&n);
    assert_eq!(evs(&ev).last().map(String::as_str), Some("N setup"));
    assert_eq!(signals.borrow().len(), 2);
    assert!(!signals.borrow()[1].is_aborted(), "a distinct signal");
    assert_eq!(
        take(&log),
        arrays(&[&["START", "DATA 3"]]),
        "fresh snapshots"
    );
    assert_eq!(n.status().lifecycle, Lifecycle::Active);
    a.complete();
    assert_eq!(n.status().output, OutputStatus::Completed);
    n_handle.borrow_mut().take();
}

/// C-33 — "An unsubscribe requested during an invocation waits until the wave ends."
/// (R-request-order@7)
#[test]
fn c33_an_unsubscribe_from_a_function_waits_for_the_wave_end() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let unsub: Rc<RefCell<Option<Unsub>>> = Rc::new(RefCell::new(None));
    let n = {
        cl!(unsub);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                if *ctx.dep(0).value::<i32>().unwrap() == 2 {
                    if let Some(u) = unsub.borrow_mut().take() {
                        u();
                    }
                }
                fwd(ctx);
            },
            named("n"),
        )
    };
    let (log, u) = rec(&n);
    *unsub.borrow_mut() = Some(u);
    take(&log);
    a.set(2);
    assert_eq!(
        take(&log),
        arrays(&[&["PENDING", "DATA 2"]]),
        "the sink still receives the wave"
    );
    assert_eq!(n.status().lifecycle, Lifecycle::Inactive, "then it leaves");
}

/// C-33 — "Queued output from a lifetime that closed before its execution is dropped,
/// not retained ... Closed-lifetime output is dropped at execution." The output is
/// queued in a batch body through a lifetime that closes before it runs
/// (R-request-order@7, R-lifetime@2).
#[test]
fn c33_queued_output_through_a_closed_lifetime_is_dropped() {
    let g = graph();
    let (p, slot) = driven(&g, "p");
    let (log, u) = rec(&p);
    take(&log);
    g.batch(|| -> Result<(), ()> {
        u();
        send(&slot, vec![data(1)]);
        Ok(())
    })
    .unwrap();
    assert!(take(&log).is_empty());
    assert_eq!(p.cache(), None, "not retained");
    let (log2, _u2) = rec(&p);
    assert_eq!(take(&log2), arrays(&[&["START"]]));
}

/// C-33 — "A failed commit drops host writes and quiet synchronous output but runs body
/// late-output requests in order; a throwing body drops all its requests."
/// (R-request-order@7)
///
/// Not written: the quiet synchronous output staged in the body — the scenario does not
/// say how a quiet node's invocation output comes to be staged in a body whose commit
/// fails before any wave runs.
#[test]
fn c33_a_failed_commit_runs_late_output_and_a_throwing_body_drops_it() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let x = g.state_opts(1i32, named("x"));
    let (p, slot) = driven(&g, "p");
    let (xl, _ux) = rec(&x);
    let (al, _ua) = rec(&a);
    let (pl, _up) = rec(&p);
    take(&xl);
    take(&al);
    take(&pl);
    let _ = catch_unwind(AssertUnwindSafe(|| {
        g.batch(|| -> Result<(), ()> {
            x.set(5);
            a.set(StateWrite::from_fn(|_: Option<&i32>| -> Option<i32> {
                panic!("updater boom")
            }));
            send(&slot, vec![data(7)]);
            send(&slot, vec![data(8)]);
            Ok(())
        })
    }));
    assert!(take(&xl).is_empty(), "the host write is dropped");
    assert!(take(&al).is_empty());
    assert_eq!(
        take(&pl),
        arrays(&[&["PENDING", "DATA 7"], &["PENDING", "DATA 8"]]),
        "late output still runs, in order"
    );

    let r = g.batch(|| -> Result<(), ()> {
        x.set(6);
        send(&slot, vec![data(9)]);
        Err(())
    });
    assert!(r.is_err());
    assert!(take(&xl).is_empty());
    assert!(
        take(&pl).is_empty(),
        "a throwing body drops its late output"
    );
}

/// C-33 — "An ended host target refuses a queued batch before any updater, without
/// partial writes." (R-request-order@7, R-terminals@2)
#[test]
fn c33_an_ended_host_target_refuses_a_queued_batch_before_any_updater() {
    let reports: Reports = Rc::new(RefCell::new(Vec::new()));
    let g = reporting_graph(&reports);
    let trig = g.state_opts(0i32, named("trig"));
    let x = g.state_opts(1i32, named("x"));
    let y = g.state_opts(1i32, named("y"));
    let called = Rc::new(Cell::new(false));
    let (xl, _ux) = rec(&x);
    take(&xl);
    let _ut = {
        cl!(g, x, y, called);
        trig.subscribe(move |msgs: &[Message<AnyValue>]| {
            if !msgs.iter().any(|m| matches!(m, Message::Pending)) {
                return;
            }
            y.complete();
            let called = called.clone();
            let _ = g.batch(|| -> Result<(), ()> {
                x.set(StateWrite::from_fn(move |v: Option<&i32>| {
                    called.set(true);
                    v.map(|v| v + 1)
                }));
                y.set(5);
                Ok(())
            });
        })
    };
    trig.set(1);
    assert!(!called.get(), "no updater runs");
    assert!(take(&xl).is_empty(), "no partial write");
    assert_eq!(x.cache(), Some(1));
    assert_eq!(y.status().output, OutputStatus::Completed);
    assert_eq!(y.cache(), Some(1));
    assert_eq!(reports.borrow().len(), 1, "{:?}", reports.borrow());
}

// ── C-34 ────────────────────────────────────────────────────────────────────

/// C-34 — "X and Y each receive the whole [PENDING, DATA 1, COMPLETE] array. After the
/// fanout S's lifetime closes: it releases T, which deactivates, and its cleanup runs,
/// while X and Y stay subscribed and S keeps its value and COMPLETE. Z's subscription
/// runs after the fanout and receives [START, DATA 1, COMPLETE], the ended node's
/// snapshot; S never runs again. X's throw goes to the host reporter and is not S's
/// ERROR." (R-subscription@5, R-terminals@2, R-lifetime@2, R-request-order@7,
/// R-failure@5)
#[test]
fn c34_terminal_fanout_closes_the_lifetime_and_a_late_subscriber_gets_the_snapshot() {
    let reports: Reports = Rc::new(RefCell::new(Vec::new()));
    let g = reporting_graph(&reports);
    let t = g.state_empty_opts::<i32>(named("t"));
    let cleanups = Rc::new(Cell::new(0usize));
    let runs = Rc::new(Cell::new(0usize));
    let s = {
        cl!(runs);
        g.node_opts::<i32, _>(
            vec![t.erased()],
            move |ctx| {
                runs.set(runs.get() + 1);
                if ctx.dep(0).value::<i32>().is_some() {
                    ctx.down(vec![data(1), Message::Complete]);
                }
            },
            with("s", counted_cleanup(cleanups.clone())),
        )
    };
    let ev = events();
    let x_log: Rec = Rc::new(RefCell::new(Vec::new()));
    let z_log: Rec = Rc::new(RefCell::new(Vec::new()));
    let keep_z: Rc<RefCell<Option<Unsub>>> = Rc::new(RefCell::new(None));
    let _ux = {
        let s_handle = s.clone();
        cl!(x_log, z_log, keep_z, ev);
        s.subscribe(move |msgs: &[Message<AnyValue>]| {
            x_log.borrow_mut().push(msgs.iter().map(fmt_msg).collect());
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "X");
                let (zl, ev) = (z_log.clone(), ev.clone());
                *keep_z.borrow_mut() =
                    Some(s_handle.subscribe(move |msgs: &[Message<AnyValue>]| {
                        push(&ev, "Z");
                        zl.borrow_mut().push(msgs.iter().map(fmt_msg).collect());
                    }));
                panic!("X boom");
            }
        })
    };
    let y_log: Rec = Rc::new(RefCell::new(Vec::new()));
    let _uy = {
        cl!(y_log, ev);
        s.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "Y");
            }
            y_log.borrow_mut().push(msgs.iter().map(fmt_msg).collect());
        })
    };
    take(&x_log);
    take(&y_log);
    let runs_before = runs.get();
    t.set(5);
    let whole = arrays(&[&["PENDING", "DATA 1", "COMPLETE"]]);
    assert_eq!(take(&x_log), whole);
    assert_eq!(take(&y_log), whole);
    assert_eq!(
        evs(&ev),
        vec!["X", "Y", "Z"],
        "Z's subscription runs after the fanout"
    );
    assert_eq!(take(&z_log), arrays(&[&["START", "DATA 1", "COMPLETE"]]));
    assert_eq!(t.status().lifecycle, Lifecycle::Inactive, "T is released");
    assert_eq!(cleanups.get(), 1);
    assert_eq!(s.status().output, OutputStatus::Completed, "not S's ERROR");
    assert_eq!(s.cache(), Some(1));
    assert_eq!(runs.get(), runs_before + 1, "S never runs again");
    assert_eq!(
        *reports.borrow(),
        vec![HostFailure {
            source: "sink".into(),
            error: "X boom".into()
        }]
    );
}

// ── C-35 ────────────────────────────────────────────────────────────────────

/// C-35 — "Adding C keeps D's values, private state, function, lifetime and sinks and
/// sends no START; C's snapshot is one ordinary input wave, D's function runs once and C
/// then drives D. Reordering keeps B's and C's records. Removing B releases it without a
/// wave ... Rewiring to the current list does nothing. Adding the ended E delivers its
/// snapshot, so its COMPLETE counts toward D's policy. Adding G, which has no snapshot,
/// runs no function and D keeps its value; G's first value then drives D. Rewiring to
/// no dependencies releases them without a wave, keeps D's value, and later writes to B
/// no longer reach D. The rewire requested from D's function waits until the wave ends.
/// ... D's declared dependencies (its definition) stay [B] ... Each id is the
/// graph-registered id used by find, describe and definition." (R-request-order@7,
/// R-terminals@2, R-subscription@5)
#[test]
fn c35_rewire_keeps_the_instance_and_runs_between_waves() {
    let g = graph();
    let b = g.state_opts(1i32, named("b"));
    let c = g.state_opts(10i32, named("c"));
    let e = g.state_opts(0i32, named("e"));
    e.complete();
    let gs = g.state_empty_opts::<i32>(named("g"));
    let kept: Slot = Rc::new(RefCell::new(None));
    let in_run_rewire: Rc<RefCell<Option<Vec<Core>>>> = Rc::new(RefCell::new(None));
    let deps_in_run = Rc::new(Cell::new(usize::MAX));
    let setups = Rc::new(Cell::new(0usize));
    // Per run: private-state count, and each dependency's id and arrays.
    type Run = (usize, Vec<(String, Vec<Vec<i32>>)>);
    let runs: Rc<RefCell<Vec<Run>>> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(kept, in_run_rewire, deps_in_run, runs, setups);
        g.node_opts::<i32, _>(
            vec![b.erased()],
            move |ctx| {
                *kept.borrow_mut() = Some(ctx.defer());
                let count = ctx.state_get::<usize>().map_or(0, |n| *n) + 1;
                ctx.state_set(count);
                runs.borrow_mut().push((
                    count,
                    ctx.deps().map(|d| (d.id().to_owned(), w(d))).collect(),
                ));
                if let Some(next) = in_run_rewire.borrow_mut().take() {
                    ctx.rewire(next);
                    deps_in_run.set(ctx.dep_len());
                }
                let last = ctx
                    .deps()
                    .filter_map(|d| w(d).concat().last().copied())
                    .last();
                if let Some(v) = last {
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]);
                }
            },
            with(
                "d",
                NodeOpts::default().with_setup(move |_| {
                    setups.set(setups.get() + 1);
                    None
                }),
            ),
        )
    };
    let (log, u) = rec(&d);
    assert_eq!(d.cache(), Some(1));
    let rewire = |deps: Vec<Core>| {
        let ctx = kept.borrow_mut().take().expect("kept ctx");
        let asked = catch_unwind(AssertUnwindSafe(|| ctx.rewire(deps)));
        kept.borrow_mut().get_or_insert(ctx);
        if let Err(panic) = asked {
            std::panic::resume_unwind(panic);
        }
    };
    take(&log);
    let last_count = || runs.borrow().last().unwrap().0;
    let count0 = last_count();
    runs.borrow_mut().clear();

    // Adding C.
    rewire(vec![b.erased(), c.erased()]);
    assert_eq!(deps_of(&g, "d"), vec!["b", "c"]);
    assert_eq!(
        *runs.borrow(),
        vec![(
            count0 + 1,
            vec![("b".to_owned(), vec![]), ("c".to_owned(), vec![vec![10]])]
        )],
        "C's snapshot is one input wave; private state kept"
    );
    assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 10"]]), "no START");
    c.set(11);
    assert_eq!(d.cache(), Some(11), "C then drives D");

    // Each id is the graph-registered one.
    for (id, _) in &runs.borrow().last().unwrap().1 {
        assert!(g.find(id).is_some(), "{id} is found by its id");
    }
    assert!(g.find("c").unwrap().core().ptr_eq(&c.erased()));

    // Reordering keeps the records: nothing runs.
    let n = runs.borrow().len();
    rewire(vec![c.erased(), b.erased()]);
    assert_eq!(deps_of(&g, "d"), vec!["c", "b"]);
    assert_eq!(runs.borrow().len(), n);

    // Removing B releases it without a wave.
    take(&log);
    rewire(vec![c.erased()]);
    assert!(take(&log).is_empty(), "released without a wave");
    b.set(2);
    assert_eq!(d.cache(), Some(11), "B no longer drives D");
    rewire(vec![c.erased()]);
    assert_eq!(
        runs.borrow().len(),
        n,
        "rewiring to the current list does nothing"
    );

    // Adding the ended E: its snapshot is delivered; its COMPLETE counts (C is open).
    rewire(vec![c.erased(), e.erased()]);
    assert_eq!(runs.borrow().len(), n + 1, "E's snapshot is an input wave");
    assert_eq!(d.status().output, OutputStatus::Open);

    // Adding G with no snapshot runs nothing; G's first value drives D.
    let n = runs.borrow().len();
    rewire(vec![c.erased(), e.erased(), gs.erased()]);
    assert_eq!(runs.borrow().len(), n, "no snapshot, no run");
    gs.set(7);
    assert_eq!(d.cache(), Some(7));

    // Rewiring to no dependencies.
    take(&log);
    rewire(Vec::new());
    assert!(take(&log).is_empty());
    assert_eq!(deps_of(&g, "d"), Vec::<String>::new());
    c.set(12);
    b.set(3);
    assert_eq!(d.cache(), Some(7));

    // A rewire requested from D's function waits until the wave ends.
    rewire(vec![b.erased()]);
    *in_run_rewire.borrow_mut() = Some(vec![b.erased(), c.erased()]);
    b.set(4);
    assert_eq!(deps_in_run.get(), 1, "not applied during the run");
    assert_eq!(deps_of(&g, "d"), vec!["b", "c"], "applied after the wave");
    assert_eq!(setups.get(), 1, "one lifetime throughout");
    assert_eq!(d.definition().deps.len(), 1);
    assert!(d.definition().deps[0].ptr_eq(&b.erased()));

    // After the resubscription D is back on [B]; the closed lifetime's rewire is dropped.
    let old = kept.borrow_mut().take().unwrap();
    u();
    let (_l2, _u2) = rec(&d);
    assert_eq!(deps_of(&g, "d"), vec!["b"]);
    old.rewire(vec![b.erased(), c.erased()]);
    assert_eq!(deps_of(&g, "d"), vec!["b"]);

    // After D ends, a rewire through its last ctx is dropped.
    let last = kept.borrow_mut().take().unwrap();
    b.complete();
    assert_eq!(d.status().output, OutputStatus::Completed);
    last.rewire(vec![b.erased(), c.erased()]);
    assert_eq!(deps_of(&g, "d"), vec!["b"]);
    assert_eq!(d.definition().deps.len(), 1);
}

/// C-35 — "Rewires to a self-dependency or a dependency that depends on D are refused."
/// (R-request-order@7)
#[test]
fn c35_a_rewire_onto_itself_or_a_dependent_is_refused() {
    let g = graph();
    let b = g.state_opts(1i32, named("b"));
    let kept: Slot = Rc::new(RefCell::new(None));
    let d = {
        cl!(kept);
        g.node_opts::<i32, _>(
            vec![b.erased()],
            move |ctx| {
                *kept.borrow_mut() = Some(ctx.defer());
                fwd(ctx);
            },
            named("d"),
        )
    };
    let x = g.node_opts::<i32, _>(vec![d.erased()], fwd, named("x"));
    let _ux = x.subscribe(|_| {});
    for bad in [vec![d.erased()], vec![b.erased(), x.erased()]] {
        let ctx = kept.borrow_mut().take().unwrap();
        assert!(panics(|| ctx.rewire(bad)), "refused");
        *kept.borrow_mut() = Some(ctx);
        assert_eq!(deps_of(&g, "d"), vec!["b"]);
    }
}

/// C-35 — "Of the two replaces ... the one that runs second would close a cycle that
/// neither request alone makes: it is refused when it runs, its node keeps its
/// dependencies, and the refusal goes to the host reporter as a queued request's
/// failure." In one batch body, replace X onto [Y] and Y onto [X] (R-request-order@7).
#[test]
fn c35_queued_replaces_that_close_a_cycle_are_refused_when_run() {
    let reports: Reports = Rc::new(RefCell::new(Vec::new()));
    let g = reporting_graph(&reports);
    let b = g.state_opts(1i32, named("b"));
    let x = g.node_opts::<i32, _>(vec![b.erased()], fwd, named("x"));
    let y = g.node_opts::<i32, _>(vec![b.erased()], fwd, named("y"));
    g.batch(|| -> Result<(), ()> {
        x.replace(vec![y.erased()], fwd, ReplaceOpts::default());
        y.replace(vec![x.erased()], fwd, ReplaceOpts::default());
        Ok(())
    })
    .unwrap();
    assert_eq!(x.definition().deps.len(), 1);
    assert!(x.definition().deps[0].ptr_eq(&y.erased()));
    assert!(
        y.definition().deps[0].ptr_eq(&b.erased()),
        "Y keeps its dependencies"
    );
    assert_eq!(reports.borrow().len(), 1, "{:?}", reports.borrow());
}

/// C-35 — "and of the two rewires ... the one that runs second would close a cycle ... it
/// is refused when it runs, its node keeps its dependencies, and the refusal goes to the
/// host reporter". From one sink callback, ask X's and Y's ctx to rewire each onto the
/// other (R-request-order@7).
#[test]
fn c35_queued_rewires_that_close_a_cycle_are_refused_when_run() {
    let reports: Reports = Rc::new(RefCell::new(Vec::new()));
    let g = reporting_graph(&reports);
    let b = g.state_opts(1i32, named("b"));
    let keep = |slot: &Slot| {
        let slot = slot.clone();
        move |ctx: &Ctx| {
            *slot.borrow_mut() = Some(ctx.defer());
            fwd(ctx);
        }
    };
    let (xs, ys): (Slot, Slot) = (Rc::new(RefCell::new(None)), Rc::new(RefCell::new(None)));
    let x = g.node_opts::<i32, _>(vec![b.erased()], keep(&xs), named("x"));
    let y = g.node_opts::<i32, _>(vec![b.erased()], keep(&ys), named("y"));
    let _ux = x.subscribe(|_| {});
    let _uy = y.subscribe(|_| {});
    let _ub = {
        cl!(xs, ys, x, y);
        let first = Rc::new(Cell::new(true));
        b.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) && first.replace(false) {
                let xc = xs.borrow_mut().take().unwrap();
                let yc = ys.borrow_mut().take().unwrap();
                xc.rewire(vec![y.erased()]);
                yc.rewire(vec![x.erased()]);
            }
        })
    };
    b.set(2);
    assert_eq!(deps_of(&g, "x"), vec!["y"]);
    assert_eq!(deps_of(&g, "y"), vec!["b"], "Y keeps its dependencies");
    assert_eq!(reports.borrow().len(), 1, "{:?}", reports.borrow());
}

// ── C-36 ────────────────────────────────────────────────────────────────────

/// C-36 — "Under manual COMPLETE one invocation sees A's waves [[20]] and A's COMPLETE
/// together, and d stays open until its function ends it." (R-invocation@4,
/// R-terminals@2)
#[test]
fn c36_manual_complete_sees_the_array_and_the_terminal_in_one_run() {
    let g = graph();
    let (a, slot) = driven(&g, "a");
    let runs: Shared<(Vec<Vec<i32>>, Option<String>)> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(runs);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                runs.borrow_mut()
                    .push((w(ctx.dep(0)), term(ctx.dep(0).terminal())));
            },
            with("d", pol(Manual, Auto, Auto)),
        )
    };
    let (log, _u) = rec(&d);
    take(&log);
    runs.borrow_mut().clear();
    send(&slot, vec![data(20), Message::Complete]);
    assert_eq!(
        *runs.borrow(),
        vec![(vec![vec![20]], Some("COMPLETE".to_owned()))]
    );
    assert_eq!(d.status().output, OutputStatus::Open);
    assert_eq!(take(&log), arrays(&[&["PENDING", "RESOLVED"]]));
}

/// C-36 — "Under auto COMPLETE d runs on DATA 5 and sends [PENDING, DATA ...], then
/// [PENDING, COMPLETE] follows its run, with no balancing RESOLVED."
#[test]
fn c36_auto_complete_follows_the_run_as_its_own_array() {
    let g = graph();
    let (a, slot) = driven(&g, "a");
    let d = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| {
            for v in ctx.dep(0).values::<i32>() {
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*v * 10))]);
            }
        },
        named("d"),
    );
    let (log, _u) = rec(&d);
    take(&log);
    send(&slot, vec![data(5), Message::Complete]);
    assert_eq!(
        take(&log),
        arrays(&[&["PENDING", "DATA 50"], &["PENDING", "COMPLETE"]])
    );
}

/// C-36 — "[DATA 7, INVALIDATE] is published as [PENDING, INVALIDATE]: d's function does
/// not run under the auto INVALIDATE policy, A and d both lose their values, and each
/// sink receives [PENDING, INVALIDATE] once." (R-wave@4, R-invalidation@2)
#[test]
fn c36_data_then_invalidate_in_one_array_is_published_as_the_invalidate() {
    let g = graph();
    let (a, slot) = driven(&g, "a");
    let runs = Rc::new(Cell::new(0usize));
    let d = {
        cl!(runs);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                runs.set(runs.get() + 1);
                fwd(ctx);
            },
            named("d"),
        )
    };
    let (al, _ua) = rec(&a);
    let (dl, _ud) = rec(&d);
    send(&slot, vec![data(1)]);
    assert_eq!(d.cache(), Some(1));
    take(&al);
    take(&dl);
    let before = runs.get();
    send(&slot, vec![data(7), Message::Invalidate]);
    assert_eq!(take(&al), arrays(&[&["PENDING", "INVALIDATE"]]));
    assert_eq!(take(&dl), arrays(&[&["PENDING", "INVALIDATE"]]));
    assert_eq!(runs.get(), before, "d's function does not run");
    assert_eq!((a.cache(), d.cache()), (None, None));
}

// ── C-37 ────────────────────────────────────────────────────────────────────

/// C-37 — "Rewire keeps N's lifetime, so late output from before the rewire is still
/// published as a new wave. After the close, the old ctx.down is dropped even though N's
/// id is unchanged, and the new lifetime starts on N's declared dependencies, without the
/// rewire; the new lifetime's ctx is distinct." (R-lifetime@2, R-request-order@7)
#[test]
fn c37_a_closed_lifetime_revokes_old_work_while_the_node_remains() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let bb = g.state_opts(100i32, named("bb"));
    let kept: Rc<RefCell<Vec<DeferredCtx>>> = Rc::new(RefCell::new(Vec::new()));
    let n = {
        cl!(kept);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                kept.borrow_mut().push(ctx.defer());
                fwd(ctx);
            },
            named("n"),
        )
    };
    let (log, u) = rec(&n);
    take(&log);
    let first = kept.borrow_mut().remove(0);
    first.rewire(vec![a.erased(), bb.erased()]);
    assert_eq!(deps_of(&g, "n"), vec!["a", "bb"]);
    take(&log);
    first.down(vec![data(42)]);
    assert_eq!(
        take(&log),
        arrays(&[&["PENDING", "DATA 42"]]),
        "same lifetime"
    );

    let old_signal = first.signal();
    u();
    assert!(old_signal.is_aborted());
    kept.borrow_mut().clear();
    let (log2, _u2) = rec(&n);
    assert_eq!(
        deps_of(&g, "n"),
        vec!["a"],
        "back on the declared dependencies"
    );
    take(&log2);
    first.down(vec![data(99)]);
    assert!(take(&log2).is_empty(), "the old ctx.down is dropped");
    assert_ne!(n.cache(), Some(99));
    let new = kept.borrow_mut().pop().expect("the new lifetime ran");
    assert!(
        !new.signal().is_aborted(),
        "the new lifetime's ctx is distinct"
    );
}

// ── C-40 ────────────────────────────────────────────────────────────────────

/// C-40 — "The sink receives [START, DATA 1, COMPLETE]. D's function runs once on S's
/// snapshot and D completes after that run. E ends with ERROR e without running its
/// function. M's function runs with T's ERROR as input and M stays open. ... the set on S
/// is refused. The replace gives D a new instance: D's sink receives START and the new
/// instance's snapshot after D's COMPLETE" (R-terminals@2, R-subscription@5,
/// R-request-order@7)
#[test]
fn c40_an_ended_node_can_be_subscribed_and_depended_on() {
    let g = graph();
    let s = g.state_opts(1i32, named("s"));
    s.complete();
    let t = g.state_opts(0i32, named("t"));
    t.error("e");
    let (sl, _us) = rec(&s);
    assert_eq!(take(&sl), arrays(&[&["START", "DATA 1", "COMPLETE"]]));

    let d_runs = Rc::new(Cell::new(0usize));
    let d = {
        cl!(d_runs);
        g.node_opts::<i32, _>(
            vec![s.erased()],
            move |ctx| {
                d_runs.set(d_runs.get() + 1);
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                    *ctx.dep(0).value::<i32>().unwrap() * 10,
                ))]);
            },
            named("d"),
        )
    };
    let e_runs = Rc::new(Cell::new(0usize));
    let e = {
        cl!(e_runs);
        g.node_opts::<i32, _>(
            vec![t.erased()],
            move |_| e_runs.set(e_runs.get() + 1),
            named("e"),
        )
    };
    let (dl, _ud) = rec(&d);
    let (el, _ue) = rec(&e);
    assert_eq!(d_runs.get(), 1);
    assert_eq!(take(&dl), arrays(&[&["START", "DATA 10", "COMPLETE"]]));
    assert_eq!(d.status().output, OutputStatus::Completed);
    assert_eq!(e_runs.get(), 0);
    assert_eq!(take(&el), arrays(&[&["START", "ERROR e"]]));

    let m_seen: Rc<RefCell<Vec<Option<String>>>> = Rc::new(RefCell::new(Vec::new()));
    let m = {
        cl!(m_seen);
        g.node_opts::<i32, _>(
            vec![t.erased()],
            move |ctx| m_seen.borrow_mut().push(term(ctx.dep(0).terminal())),
            with("m", pol(Manual, Manual, Auto)),
        )
    };
    let _um = m.subscribe(|_| {});
    assert_eq!(*m_seen.borrow(), vec![Some("ERROR e".to_owned())]);
    assert_eq!(m.status().output, OutputStatus::Open);

    assert!(panics(|| s.set(2)), "the set on S is refused");
    assert_eq!(s.cache(), Some(1));

    d.replace(
        vec![s.erased()],
        |ctx| {
            ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                *ctx.dep(0).value::<i32>().unwrap() * 100,
            ))])
        },
        ReplaceOpts::default(),
    );
    assert_eq!(take(&dl), arrays(&[&["START", "DATA 100", "COMPLETE"]]));
}

// ── C-41 ────────────────────────────────────────────────────────────────────

/// C-41 — "The late sink receives [START, DATA 2, DATA 3]; the RESOLVED array does not
/// replace the retained values. The dependent's first run sees N's waves [[2, 3]]. After
/// the INVALIDATE a new sink receives [START] only. The batch is one array, so Q's
/// snapshot carries both values. On reactivation N has no retained values until it runs
/// again; Q keeps its values." (R-subscription@5, R-invalidation@2, R-lifetime@2)
#[test]
fn c41_the_snapshot_is_the_last_array_that_carried_data() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let n = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| match *ctx.dep(0).value::<i32>().unwrap() {
            1 => ctx.down(vec![data(1)]),
            2 => ctx.down(vec![data(2), data(3)]),
            4 => ctx.down(vec![Message::Invalidate]),
            _ => {}
        },
        named("n"),
    );
    let (nl, un) = rec(&n);
    a.set(1);
    a.set(2);
    a.set(3);
    assert_eq!(
        take(&nl),
        arrays(&[
            &["START"],
            &["PENDING", "DATA 1"],
            &["PENDING", "DATA 2", "DATA 3"],
            &["PENDING", "RESOLVED"],
        ])
    );
    let (late, ul) = rec(&n);
    assert_eq!(take(&late), arrays(&[&["START", "DATA 2", "DATA 3"]]));

    let first: Rc<RefCell<Option<Vec<Vec<i32>>>>> = Rc::new(RefCell::new(None));
    let dep = {
        cl!(first);
        g.node_opts::<i32, _>(
            vec![n.erased()],
            move |ctx| {
                first.borrow_mut().get_or_insert_with(|| w(ctx.dep(0)));
            },
            named("dep"),
        )
    };
    let ud = dep.subscribe(|_| {});
    assert_eq!(*first.borrow(), Some(vec![vec![2, 3]]));

    a.set(4);
    let (after, ua) = rec(&n);
    assert_eq!(take(&after), arrays(&[&["START"]]));

    let q = g.state_opts(0i32, named("q"));
    g.batch(|| -> Result<(), ()> {
        q.set(1);
        q.set(2);
        Ok(())
    })
    .unwrap();
    let (ql, uq) = rec(&q);
    assert_eq!(take(&ql), arrays(&[&["START", "DATA 1", "DATA 2"]]));

    a.set(2);
    assert_eq!(n.cache(), Some(3));
    for u in [un, ul, ud, ua, uq] {
        u();
    }
    assert_eq!(n.status().lifecycle, Lifecycle::Inactive);
    assert_eq!(
        n.cache(),
        None,
        "a deactivated computed node retains nothing"
    );
    assert_eq!(q.cache(), Some(2), "a state keeps its values");
    let (ql2, _uq2) = rec(&q);
    assert_eq!(take(&ql2), arrays(&[&["START", "DATA 1", "DATA 2"]]));
}

// ── C-42 ────────────────────────────────────────────────────────────────────

/// C-42 — "Each of those arrays is rejected by ctx.down before anything is applied, START
/// because only the kernel sends it ... N's retained value is the DATA sent afterwards.
/// Uncaught, the rejection is N's ERROR." For the types Rust can write: PENDING and START
/// (R-messages@1, R-failure@5, R-subscription@5).
///
/// PAUSE, RESUME, PULL, TEARDOWN, unknown types, [ERROR, true]/[ERROR, false], ERROR or
/// DATA without a payload, [COMPLETE, x], [INVALIDATE, x], [DATA, v, w], [ERROR, e, f],
/// and the host ending a state with a boolean or no payload, cannot be written in Rust.
#[test]
fn c42_kernel_only_types_are_rejected_before_anything_is_applied() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let rejected = Rc::new(Cell::new(0usize));
    let n = {
        cl!(rejected);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                for wave in [
                    vec![Message::Pending],
                    vec![Message::Start],
                    vec![data(77), Message::Start],
                    vec![data(77), Message::Pending],
                ] {
                    if panics(|| ctx.down(wave)) {
                        rejected.set(rejected.get() + 1);
                    }
                }
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                    *ctx.dep(0).value::<i32>().unwrap() * 10,
                ))]);
            },
            named("n"),
        )
    };
    let (log, _u) = rec(&n);
    assert_eq!(rejected.get(), 4);
    assert_eq!(n.cache(), Some(10));
    assert_eq!(take(&log), arrays(&[&["START", "DATA 10"]]));
    a.set(2);
    assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 20"]]));

    for (id, start) in [("start", true), ("pending", false)] {
        let m = g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                ctx.down(vec![if start {
                    Message::Start
                } else {
                    Message::Pending
                }]);
            },
            named(id),
        );
        let (ml, _um) = rec(&m);
        assert_eq!(m.status().output, OutputStatus::Errored, "{id}");
        assert_eq!(kinds(&take(&ml)), arrays(&[&["START", "ERROR"]]), "{id}");
    }
}

/// C-42 — "An ERROR sent with null, 0 or an empty string ends its node with that
/// payload: none of them is SENTINEL or a boolean" — the empty string, the one of the
/// three a Rust ERROR payload can carry (R-messages@1).
#[test]
fn c42_an_error_with_an_empty_string_payload_ends_the_node_with_it() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let n = g.node_opts::<i32, _>(vec![a.erased()], |ctx| ctx.down(vec![err("")]), named("n"));
    let (errors, _u) = record_errors(&n);
    assert_eq!(n.status().output, OutputStatus::Errored);
    assert_eq!(evs(&errors), vec![String::new()]);
}

/// C-42 — "A function that throws what cannot be its runtime's ERROR payload ends its
/// node with ERROR whose payload is the empty string." In graphrefly-rs that is a panic
/// whose payload is not text; the scenario's "throw nothing or a boolean" are `()` and
/// `bool` panic payloads (R-failure@5, graphrefly:D814).
#[test]
fn c42_a_panic_whose_payload_is_not_text_gives_an_empty_error_payload() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let throwers: Vec<(&str, fn())> = vec![
        ("unit", (|| std::panic::panic_any(())) as fn()),
        ("true", (|| std::panic::panic_any(true)) as fn()),
        ("false", (|| std::panic::panic_any(false)) as fn()),
        ("number", (|| std::panic::panic_any(42i32)) as fn()),
    ];
    for (id, throw) in throwers {
        let n = g.node_opts::<i32, _>(vec![a.erased()], move |_| throw(), named(id));
        let (errors, _u) = record_errors(&n);
        assert_eq!(n.status().output, OutputStatus::Errored, "{id}");
        assert_eq!(evs(&errors), vec![String::new()], "{id}");
    }
}

// ── C-44 ────────────────────────────────────────────────────────────────────

/// C-44 — "For 3, F was marked pending and sent nothing, so its sink receives one
/// RESOLVED after PENDING, the only output the kernel adds; D runs once. For 2, Q is
/// never marked pending: D runs once in A's wave without waiting for Q, and Q's output
/// during its run goes out after that wave as a new wave of its own, which runs D again.
/// The later ctx.down is a new wave too. For 5, Q sends nothing and no RESOLVED is added
/// for it. The INVALIDATE reaches Q's sink and D's at once, in A's wave, each as
/// [PENDING, INVALIDATE]." (R-wave@4, R-invalidation@2)
#[test]
fn c44_the_kernel_adds_only_the_settling_resolved_and_a_quiet_node_holds_no_wave() {
    let g = graph();
    let a = g.state_opts(0i32, named("a"));
    let f = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| {
            let v = *ctx.dep(0).value::<i32>().unwrap();
            if v % 2 == 0 {
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]);
            }
        },
        named("f"),
    );
    let slot: Slot = Rc::new(RefCell::new(None));
    let q = {
        cl!(slot);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                *slot.borrow_mut() = Some(ctx.defer());
                if ctx.dep(0).value::<i32>().map(|v| *v) == Some(2) {
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(2))]);
                }
            },
            with("q", quiet(NodeOpts::default())),
        )
    };
    let d_runs: Shared<(Option<i32>, Option<i32>)> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(d_runs);
        g.node_opts::<i32, _>(
            vec![a.erased(), q.erased()],
            move |ctx| {
                let pair = (
                    ctx.dep(0).value::<i32>().map(|v| *v),
                    ctx.dep(1).value::<i32>().map(|v| *v),
                );
                d_runs.borrow_mut().push(pair);
                if let (Some(x), Some(y)) = pair {
                    ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(x + y))]);
                }
            },
            named("d"),
        )
    };
    let (fl, _uf) = rec(&f);
    let (ql, _uq) = rec(&q);
    let (dl, _ud) = rec(&d);
    take(&fl);
    take(&ql);
    take(&dl);
    d_runs.borrow_mut().clear();

    a.set(3);
    assert_eq!(take(&fl), arrays(&[&["PENDING", "RESOLVED"]]));
    assert_eq!(*d_runs.borrow(), vec![(Some(3), None)]);
    assert!(take(&ql).is_empty());
    d_runs.borrow_mut().clear();

    a.set(2);
    assert_eq!(
        *d_runs.borrow(),
        vec![(Some(2), None), (Some(2), Some(2))],
        "D runs in A's wave, then again on Q's wave"
    );
    assert_eq!(take(&ql), arrays(&[&["PENDING", "DATA 2"]]));
    d_runs.borrow_mut().clear();

    send(&slot, vec![data(7)]);
    assert_eq!(take(&ql), arrays(&[&["PENDING", "DATA 7"]]));
    assert_eq!(*d_runs.borrow(), vec![(Some(2), Some(7))]);
    d_runs.borrow_mut().clear();

    a.set(5);
    assert!(take(&ql).is_empty(), "no RESOLVED is added for Q");
    assert_eq!(*d_runs.borrow(), vec![(Some(5), Some(7))]);
    take(&dl);

    a.invalidate();
    assert_eq!(take(&ql), arrays(&[&["PENDING", "INVALIDATE"]]));
    assert_eq!(take(&dl), arrays(&[&["PENDING", "INVALIDATE"]]));
}

/// C-44 — "A terminal marks the cone pending like a value: D waits for both B's and C's
/// COMPLETE, each arriving as [PENDING, COMPLETE], and its function runs once and sees
/// both. ... give D the manual INVALIDATE policy and invalidate S: D waits for both legs
/// and its function runs once, seeing both inputs invalidated." (R-wave@4,
/// R-terminals@2, R-invalidation@2)
#[test]
fn c44_a_wave_of_terminals_or_invalidates_holds_a_fan_in() {
    // Second graph: manual COMPLETE, complete S.
    let g = graph();
    let s = g.state_opts(1i32, named("s"));
    let b = g.node_opts::<i32, _>(vec![s.erased()], fwd, named("b"));
    let c = g.node_opts::<i32, _>(vec![s.erased()], fwd, named("c"));
    let runs: Shared<(Option<String>, Option<String>)> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(runs);
        g.node_opts::<i32, _>(
            vec![b.erased(), c.erased()],
            move |ctx| {
                runs.borrow_mut()
                    .push((term(ctx.dep(0).terminal()), term(ctx.dep(1).terminal())));
            },
            with("d", pol(Manual, Auto, Auto)),
        )
    };
    let (bl, _ub) = rec(&b);
    let (cl_, _uc) = rec(&c);
    let _ud = d.subscribe(|_| {});
    take(&bl);
    take(&cl_);
    runs.borrow_mut().clear();
    s.complete();
    assert_eq!(take(&bl), arrays(&[&["PENDING", "COMPLETE"]]));
    assert_eq!(take(&cl_), arrays(&[&["PENDING", "COMPLETE"]]));
    let both = Some("COMPLETE".to_owned());
    assert_eq!(*runs.borrow(), vec![(both.clone(), both)]);

    // Third graph: manual INVALIDATE, invalidate S.
    let g = graph();
    let s = g.state_opts(1i32, named("s"));
    let b = g.node_opts::<i32, _>(vec![s.erased()], fwd, named("b"));
    let c = g.node_opts::<i32, _>(vec![s.erased()], fwd, named("c"));
    let runs: Shared<(bool, bool)> = Rc::new(RefCell::new(Vec::new()));
    let d = {
        cl!(runs);
        g.node_opts::<i32, _>(
            vec![b.erased(), c.erased()],
            move |ctx| {
                runs.borrow_mut()
                    .push((ctx.dep(0).invalidated(), ctx.dep(1).invalidated()));
            },
            with("d", pol(Auto, Auto, Manual)),
        )
    };
    let _ud = d.subscribe(|_| {});
    runs.borrow_mut().clear();
    s.invalidate();
    assert_eq!(*runs.borrow(), vec![(true, true)]);
}

/// C-44 — "The quiet node's activation run is no wave: the subscriber's first array is
/// START and what that run sent, and no wave follows it; the write's output then arrives
/// as a later wave. The ERROR of an activation run is in the first array too, after
/// START." (R-wave@4, R-subscription@5, R-lifetime@2)
#[test]
fn c44_a_quiet_nodes_activation_run_is_in_its_first_array() {
    let g = graph();
    let x = g.state_opts(1i32, named("x"));
    let q = g.node_opts::<i32, _>(
        vec![x.erased()],
        |ctx| {
            ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                *ctx.dep(0).value::<i32>().unwrap() * 10,
            ))])
        },
        with("q", quiet(NodeOpts::default())),
    );
    let (ql, _uq) = rec(&q);
    assert_eq!(
        take(&ql),
        arrays(&[&["START", "DATA 10"]]),
        "no wave follows"
    );
    x.set(2);
    assert_eq!(take(&ql), arrays(&[&["PENDING", "DATA 20"]]));

    let g = graph();
    let x = g.state_opts(1i32, named("x"));
    let q = g.node_opts::<i32, _>(
        vec![x.erased()],
        |ctx| ctx.down(vec![err("boom")]),
        with("q", quiet(NodeOpts::default())),
    );
    let (ql, _uq) = rec(&q);
    assert_eq!(take(&ql), arrays(&[&["START", "ERROR boom"]]));
}

// ── C-47 ────────────────────────────────────────────────────────────────────

/// C-47 — "The write of b is not held by g1's wave: b's wave runs at once, inside s1's
/// callback, and s2 sees b's new value before a's wave ends. The capture of g1, which is
/// in its wave, is refused; the capture of g2, which is idle, succeeds. The write of c
/// waits for g1's wave to end and then runs as g1's next request. In the batch, the write
/// of b is g2's own request: it runs at once and the read sees b's new value; only the
/// write of a commits, when the body returns." (R-graph-domain@3, R-request-order@7)
#[test]
fn c47_graphs_on_one_thread_share_no_wave_request_queue_or_batch() {
    let g1 = graph();
    let g2 = graph();
    let a = g1.state_opts(0i32, named("a"));
    let c = g1.state_opts(0i32, named("c"));
    let b = g2.state_opts(0i32, named("b"));
    let ev = events();
    let captures: Rc<RefCell<Option<(bool, bool)>>> = Rc::new(RefCell::new(None));
    let _s1 = {
        cl!(b, g1, g2, ev, captures);
        let first = Rc::new(Cell::new(true));
        a.subscribe(move |msgs: &[Message<AnyValue>]| {
            if !msgs.iter().any(|m| matches!(m, Message::Pending)) || !first.replace(false) {
                return;
            }
            push(&ev, "s1 writes b");
            b.set(1);
            push(&ev, format!("s1 after the write, b={:?}", b.cache()));
            *captures.borrow_mut() = Some((g1.checkpoint().is_ok(), g2.checkpoint().is_ok()));
            push(&ev, "a's wave ends");
        })
    };
    let _s2 = {
        cl!(c, ev);
        b.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(
                    &ev,
                    format!(
                        "s2 sees b={:?}",
                        msgs.iter().find_map(|m| match m {
                            Message::Data(v) => v.downcast_ref::<i32>().copied(),
                            _ => None,
                        })
                    ),
                );
                c.set(9);
                push(&ev, "s2 after the write of c");
            }
        })
    };
    let _sc = {
        cl!(ev);
        c.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "c's wave");
            }
        })
    };
    a.set(1);
    assert_eq!(
        evs(&ev),
        vec![
            "s1 writes b",
            "s2 sees b=Some(1)",
            "s2 after the write of c",
            "s1 after the write, b=Some(1)",
            "a's wave ends",
            "c's wave",
        ]
    );
    assert_eq!(*captures.borrow(), Some((false, true)));

    let (al, _ua) = rec(&a);
    take(&al);
    let read = g1
        .batch(|| -> Result<Option<i32>, ()> {
            a.set(2);
            b.set(5);
            assert!(take(&al).is_empty(), "a's write waits for the commit");
            Ok(b.cache())
        })
        .unwrap();
    assert_eq!(read, Some(5));
    assert_eq!(take(&al), arrays(&[&["PENDING", "DATA 2"]]));
}

// ── C-48 ────────────────────────────────────────────────────────────────────

/// C-48 — "find gives b and nothing for the unknown id. describe gives a, b, c, d in
/// creation order, each exactly { id, kind, deps, quiet } ... neither find nor describe
/// activates b. The first observer activates b and receives one event per array, { id:
/// b, msgs }: the START array with b's value first, then [PENDING, DATA 20] ... After it
/// stops it receives nothing more while the second goes on; after both stop, b is
/// inactive. The first retain activates c, which stays active after the first release
/// and deactivates after the second. After d's rewire, describe gives d's deps as [a, c],
/// while d's definition still gives [a]. The observer receives no second array after
/// stop; ordinary subscribe stop and retain release still take effect at wave end."
/// (R-graph-surface@2, R-node@4, R-subscription@5, R-lifetime@2)
#[test]
fn c48_find_describe_observe_and_retain() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| {
            ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                *ctx.dep(0).value::<i32>().unwrap() * 10,
            ))])
        },
        named("b"),
    );
    let c = g.node_opts::<i32, _>(vec![a.erased()], fwd, named("c"));
    let kept: Slot = Rc::new(RefCell::new(None));
    let d = {
        cl!(kept);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| *kept.borrow_mut() = Some(ctx.defer()),
            named("d"),
        )
    };

    assert!(g.find("b").unwrap().core().ptr_eq(&b.erased()));
    assert!(g.find("nope").is_none());
    let node = |id: &str, kind, deps: &[&str]| DescribeNode {
        id: id.to_owned(),
        kind,
        deps: deps.iter().map(|s| (*s).to_owned()).collect(),
        quiet: false,
    };
    assert_eq!(
        g.describe(),
        vec![
            node("a", DescribeKind::State, &[]),
            node("b", DescribeKind::Node, &["a"]),
            node("c", DescribeKind::Node, &["a"]),
            node("d", DescribeKind::Node, &["a"]),
        ]
    );
    assert_eq!(b.status().lifecycle, Lifecycle::Inactive);

    type Seen = Shared<(String, Vec<String>)>;
    let observer = |seen: &Seen| {
        let seen = seen.clone();
        move |e: &ObserveEvent<'_>| {
            seen.borrow_mut()
                .push((e.id.to_owned(), e.msgs.iter().map(fmt_msg).collect()))
        }
    };
    let ev = |id: &str, msgs: &[&str]| -> (String, Vec<String>) {
        (
            id.to_owned(),
            msgs.iter().map(|s| (*s).to_owned()).collect(),
        )
    };
    let first: Seen = Rc::new(RefCell::new(Vec::new()));
    let stop1 = g.observe(&["b"], observer(&first));
    assert_eq!(b.status().lifecycle, Lifecycle::Active);
    a.set(2);
    assert_eq!(
        *first.borrow(),
        vec![
            ev("b", &["START", "DATA 10"]),
            ev("b", &["PENDING", "DATA 20"])
        ]
    );
    let second: Seen = Rc::new(RefCell::new(Vec::new()));
    let stop2 = g.observe(&["b"], observer(&second));
    stop1();
    a.set(3);
    assert_eq!(first.borrow().len(), 2, "nothing after stop");
    assert_eq!(
        *second.borrow(),
        vec![
            ev("b", &["START", "DATA 20"]),
            ev("b", &["PENDING", "DATA 30"])
        ]
    );
    stop2();
    assert_eq!(b.status().lifecycle, Lifecycle::Inactive);

    let r1 = g.retain("c");
    assert_eq!(c.status().lifecycle, Lifecycle::Active);
    let r2 = g.retain("c");
    r1();
    assert_eq!(c.status().lifecycle, Lifecycle::Active);
    r2();
    assert_eq!(c.status().lifecycle, Lifecycle::Inactive);

    let rd = g.retain("d");
    rewire_through(&kept, vec![a.erased(), c.erased()]);
    assert_eq!(deps_of(&g, "d"), vec!["a", "c"]);
    assert_eq!(d.definition().deps.len(), 1);
    assert!(d.definition().deps[0].ptr_eq(&a.erased()));
    rd();

    // A node delivers two arrays in one invocation; its observer stops at the first.
    let e = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| {
            if *ctx.dep(0).value::<i32>().unwrap() == 4 {
                ctx.down(vec![data(1)]);
                ctx.down(vec![data(2)]);
            }
        },
        named("e"),
    );
    let seen: Seen = Rc::new(RefCell::new(Vec::new()));
    let stop: Rc<RefCell<Option<Unsub>>> = Rc::new(RefCell::new(None));
    let s = {
        cl!(seen, stop);
        g.observe(&["e"], move |o: &ObserveEvent<'_>| {
            seen.borrow_mut()
                .push((o.id.to_owned(), o.msgs.iter().map(fmt_msg).collect()));
            if o.msgs.iter().any(|m| matches!(m, Message::Pending)) {
                if let Some(stop) = stop.borrow_mut().take() {
                    stop();
                }
            }
        })
    };
    *stop.borrow_mut() = Some(s);
    a.set(4);
    assert_eq!(
        *seen.borrow(),
        vec![ev("e", &["START"]), ev("e", &["PENDING", "DATA 1"])],
        "no second array after stop"
    );
    assert_eq!(
        e.status().lifecycle,
        Lifecycle::Inactive,
        "the stop took effect"
    );
}

// ── C-51 ────────────────────────────────────────────────────────────────────

struct C51 {
    g: Graph,
    t: State<i32>,
    u: State<i32>,
    log: State<String>,
    x: Node<i32>,
    y: Node<i32>,
    kept_x: Slot,
    kept_y: Slot,
    ex: State<i32>,
    ey: State<i32>,
    ev: Events,
}

/// The first graph of C-51. With `batches`, each function opens a batch of its two
/// writes instead of writing twice.
fn c51_build(batches: bool) -> C51 {
    let g = graph();
    let t = g.state_empty_opts::<i32>(named("t"));
    let u = g.state_empty_opts::<i32>(named("u"));
    let log = g.state_empty_opts::<String>(named("log"));
    let ex = g.state_opts(100i32, named("ex"));
    let ey = g.state_opts(200i32, named("ey"));
    let ev = events();
    let make = |id: &'static str, input: &State<i32>, extra: &State<i32>, slot: &Slot| {
        let (input_core, extra_core) = (input.erased(), extra.erased());
        cl!(g, log, ev, slot);
        let extra_name = if id == "x" { "ex" } else { "ey" };
        let tag = id.to_uppercase();
        g.clone().node_opts::<i32, _>(
            vec![input.erased()],
            move |ctx| {
                *slot.borrow_mut() = Some(ctx.defer());
                if ctx.dep_len() > 1 && !ctx.dep(1).raw_waves().is_empty() {
                    push(&ev, format!("{tag} sees {extra_name}"));
                }
                let first =
                    ctx.dep(0).value::<i32>().is_some() && ctx.state_get::<bool>().is_none();
                if first {
                    ctx.state_set(true);
                    let (one, two) = (format!("{id}1"), format!("{id}2"));
                    if batches {
                        g.batch(|| -> Result<(), ()> {
                            log.set(one);
                            log.set(two);
                            Ok(())
                        })
                        .unwrap();
                    } else {
                        log.set(one);
                        log.set(two);
                    }
                    ctx.rewire(vec![input_core.clone(), extra_core.clone()]);
                }
                if !ctx.dep(0).raw_waves().is_empty() {
                    fwd(ctx);
                }
            },
            named(id),
        )
    };
    let kept_x: Slot = Rc::new(RefCell::new(None));
    let kept_y: Slot = Rc::new(RefCell::new(None));
    let x = make("x", &t, &ex, &kept_x);
    let y = make("y", &u, &ey, &kept_y);
    C51 {
        g,
        t,
        u,
        log,
        x,
        y,
        kept_x,
        kept_y,
        ex,
        ey,
        ev,
    }
}

/// Subscribes the log's recorder into the events, and X's and Y's sinks in the order
/// asked for.
fn c51_subscribe(c: &C51, y_first: bool) -> Vec<Unsub> {
    let ev = c.ev.clone();
    let mut subs: Vec<Unsub> = vec![c.log.subscribe(move |msgs: &[Message<AnyValue>]| {
        for m in msgs {
            if let Message::Data(v) = m {
                push(&ev, format!("log {}", payload(v)));
            }
        }
    })];
    if y_first {
        subs.push(c.y.subscribe(|_| {}));
        subs.push(c.x.subscribe(|_| {}));
    } else {
        subs.push(c.x.subscribe(|_| {}));
        subs.push(c.y.subscribe(|_| {}));
    }
    subs
}

const C51_ORDER: [&str; 6] = [
    "log x1",
    "log x2",
    "X sees ex",
    "log y1",
    "log y2",
    "Y sees ey",
];

/// C-51 — "In every order of writes and of subscribing the log gets X's two values in the
/// order X wrote them and X's rewire runs, and then the same for Y." (R-request-order@7)
#[test]
fn c51_function_requests_run_in_the_creation_order_of_their_nodes() {
    for y_first in [false, true] {
        for batched in [true, false] {
            let c = c51_build(false);
            let _subs = c51_subscribe(&c, y_first);
            if batched {
                c.g.batch(|| -> Result<(), ()> {
                    c.u.set(1);
                    c.t.set(1);
                    Ok(())
                })
                .unwrap();
            } else {
                c.t.set(1);
                c.u.set(1);
            }
            assert_eq!(
                evs(&c.ev),
                C51_ORDER,
                "y sink first {y_first}, one batch {batched}"
            );
            assert_eq!(deps_of(&c.g, "x"), vec!["t", "ex"]);
            assert_eq!(deps_of(&c.g, "y"), vec!["u", "ey"]);
            let _ = (&c.ex, &c.ey);
        }
    }
}

/// C-51 — "The callback's write runs at the place it was made: X's requests, the write,
/// Y's requests." Y's sink writes another state when Y's first value arrives; the inputs
/// are the batch of u then t (R-request-order@7).
#[test]
fn c51_a_sink_write_keeps_its_place_among_function_requests() {
    let c = c51_build(false);
    let other = c.g.state_empty_opts::<i32>(named("other"));
    let _subs = c51_subscribe(&c, false);
    let _uo = {
        let ev = c.ev.clone();
        other.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) {
                push(&ev, "other written");
            }
        })
    };
    let _uy = {
        cl!(other);
        let first = Rc::new(Cell::new(true));
        c.y.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Data(_)))
                && msgs.iter().any(|m| matches!(m, Message::Pending))
                && first.replace(false)
            {
                other.set(1);
            }
        })
    };
    c.g.batch(|| -> Result<(), ()> {
        c.u.set(1);
        c.t.set(1);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        evs(&c.ev),
        vec![
            "log x1",
            "log x2",
            "X sees ex",
            "other written",
            "log y1",
            "log y2",
            "Y sees ey"
        ]
    );
}

/// C-51 — "The rewire Y asked for in u's wave runs before the one X asked for in t's
/// wave." A sink of u writes t during u's wave (R-request-order@7).
#[test]
fn c51_a_rewire_asked_for_in_an_earlier_wave_runs_first() {
    let c = c51_build(false);
    let _subs = c51_subscribe(&c, false);
    let _uu = {
        let t = c.t.clone();
        let first = Rc::new(Cell::new(true));
        c.u.subscribe(move |msgs: &[Message<AnyValue>]| {
            if msgs.iter().any(|m| matches!(m, Message::Pending)) && first.replace(false) {
                t.set(1);
            }
        })
    };
    c.u.set(1);
    let seen = evs(&c.ev);
    let y = seen.iter().position(|e| e == "Y sees ey").unwrap();
    let x = seen.iter().position(|e| e == "X sees ex").unwrap();
    assert!(y < x, "{seen:?}");
}

/// C-51 — "The rewires asked for in the batch body run in the body's order, Y's first."
/// From outside any function, in one batch body, ask Y's ctx and then X's ctx to rewire
/// (R-request-order@7).
#[test]
fn c51_rewires_asked_for_in_a_batch_body_run_in_the_bodys_order() {
    let c = c51_build(false);
    let _subs = c51_subscribe(&c, false);
    c.ev.borrow_mut().clear();
    c.g.batch(|| -> Result<(), ()> {
        c.kept_y
            .borrow()
            .as_ref()
            .unwrap()
            .rewire(vec![c.u.erased(), c.ey.erased()]);
        c.kept_x
            .borrow()
            .as_ref()
            .unwrap()
            .rewire(vec![c.t.erased(), c.ex.erased()]);
        Ok(())
    })
    .unwrap();
    assert_eq!(evs(&c.ev), vec!["Y sees ey", "X sees ex"]);
}

/// C-51 — "A batch a function opened commits as that function's request: X's commit runs
/// before Y's." Each function opens a batch of its two writes (R-request-order@7).
#[test]
fn c51_batches_opened_by_functions_commit_in_creation_order() {
    for y_first in [false, true] {
        let c = c51_build(true);
        let (ll, _ul) = rec(&c.log);
        let _subs = c51_subscribe(&c, y_first);
        take(&ll);
        c.g.batch(|| -> Result<(), ()> {
            c.u.set(1);
            c.t.set(1);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            take(&ll),
            arrays(&[
                &["PENDING", "DATA x1", "DATA x2"],
                &["PENDING", "DATA y1", "DATA y2"]
            ]),
            "y sink first {y_first}"
        );
    }
}

/// C-51 — second graph: "Each operator's replace runs before its own rewire: A sends the
/// new inner's value once and not the ended inner's again, and later values of the new
/// inner reach A's sink." Operators A (created first) and B over one source, B's sink
/// subscribed first (R-request-order@7).
#[test]
fn c51_an_operators_replace_runs_before_its_own_rewire() {
    let g = graph();
    let src = g.state_opts(1i32, named("src"));
    struct Op {
        node: Node<i32>,
        inner_slot: Slot,
    }
    let make = |id: &str, scale: i32| -> Op {
        let inner_slot: Slot = Rc::new(RefCell::new(None));
        let inner = g.producer_opts::<i32, _>(|_| {}, named(&format!("{id}_inner")));
        let node = {
            let (src_core, inner) = (src.erased(), inner.clone());
            cl!(inner_slot);
            g.node_opts::<i32, _>(
                vec![src.erased()],
                move |ctx| {
                    if !ctx.dep(0).raw_waves().is_empty() {
                        let v = *ctx.dep(0).value::<i32>().unwrap() * scale;
                        let slot = inner_slot.clone();
                        inner.replace(
                            vec![],
                            move |ictx: &Ctx| {
                                *slot.borrow_mut() = Some(ictx.defer());
                                ictx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]);
                            },
                            ReplaceOpts::default(),
                        );
                        ctx.rewire(vec![src_core.clone(), inner.erased()]);
                    }
                    if ctx.dep_len() > 1 {
                        for a in w(ctx.dep(1)) {
                            if !a.is_empty() {
                                ctx.down(a.into_iter().map(data).collect());
                            }
                        }
                    }
                },
                named(id),
            )
        };
        Op { node, inner_slot }
    };
    let a = make("a", 10);
    let b = make("b", 1000);
    let (bl, _ub) = rec(&b.node);
    let (al, _ua) = rec(&a.node);
    let values = |r: &Rec| -> Vec<String> {
        take(r)
            .into_iter()
            .flatten()
            .filter(|m| m.starts_with("DATA"))
            .collect()
    };
    assert_eq!(values(&al), vec!["DATA 10"]);
    assert_eq!(values(&bl), vec!["DATA 1000"]);
    // Each inner ends.
    send(&a.inner_slot, vec![data(11), Message::Complete]);
    send(&b.inner_slot, vec![data(1001), Message::Complete]);
    assert_eq!(values(&al), vec!["DATA 11"]);
    assert_eq!(values(&bl), vec!["DATA 1001"]);

    src.set(2);
    assert_eq!(values(&al), vec!["DATA 20"], "the new inner's value once");
    assert_eq!(values(&bl), vec!["DATA 2000"]);
    send(&a.inner_slot, vec![data(21)]);
    send(&b.inner_slot, vec![data(2001)]);
    assert_eq!(
        values(&al),
        vec!["DATA 21"],
        "later values of the new inner"
    );
    assert_eq!(values(&bl), vec!["DATA 2001"]);
}

// ── C-53 ────────────────────────────────────────────────────────────────────
//
// Left for the checkpoint phase: "let X, built with a recipe over [a, b], rewire to [a,
// a]; capture, restore, subscribe and set a" and "Restore a checkpoint whose node
// declares [a, a], and replace that node onto [a, b], before and after its first
// activation". "X is told that n was replaced at both of its places" needs
// `DepView::replaced` and is in kernel_scenarios_api.rs.

/// One place of X's dependency list as X's function sees it: id, arrays, latest value,
/// terminal.
type Place = (String, Vec<Vec<i32>>, Option<i32>, Option<String>);
type PlaceRuns = Rc<RefCell<Vec<Vec<Place>>>>;

fn place(id: &str, arrays: &[&[i32]], latest: Option<i32>, terminal: Option<&str>) -> Place {
    (
        id.to_owned(),
        arrays.iter().map(|a| a.to_vec()).collect(),
        latest,
        terminal.map(str::to_owned),
    )
}

/// A function recording every place of its dependency list, keeping its ctx, and
/// sending the arrays of its first place.
fn x_fn(runs: &PlaceRuns, kept: &Slot) -> impl Fn(&Ctx) + 'static {
    cl!(runs, kept);
    move |ctx: &Ctx| {
        *kept.borrow_mut() = Some(ctx.defer());
        runs.borrow_mut().push(
            ctx.deps()
                .map(|d| {
                    (
                        d.id().to_owned(),
                        w(d),
                        d.value::<i32>().map(|v| *v),
                        term(d.terminal()),
                    )
                })
                .collect(),
        );
        if ctx.dep_len() > 0 {
            fwd(ctx);
        }
    }
}

fn new_runs() -> (PlaceRuns, Slot) {
    (
        Rc::new(RefCell::new(Vec::new())),
        Rc::new(RefCell::new(None)),
    )
}

fn rewire_through(kept: &Slot, deps: Vec<Core>) {
    let ctx = kept.borrow_mut().take().expect("kept ctx");
    let asked = catch_unwind(AssertUnwindSafe(|| ctx.rewire(deps)));
    kept.borrow_mut().get_or_insert(ctx);
    if let Err(p) = asked {
        std::panic::resume_unwind(p);
    }
}

/// C-53 — "The rewire to [a, a] keeps the connection X held and adds one: X runs once
/// with the added place's snapshot alone, and is described over [a, a]; the next value
/// of a arrives at both places in one run. The rewire back to [a] keeps the earlier
/// connection and releases the later without a wave, and a stays active."
/// (R-request-order@7, R-wave@4, graphrefly:D821)
#[test]
fn c53_a_rewire_to_a_repeated_dependency_adds_a_connection() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let (runs, kept) = new_runs();
    let x = g.node_opts::<i32, _>(vec![a.erased()], x_fn(&runs, &kept), named("x"));
    let (xl, _ux) = rec(&x);
    take(&xl);
    runs.borrow_mut().clear();
    rewire_through(&kept, vec![a.erased(), a.erased()]);
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("a", &[], Some(1), None),
            place("a", &[&[1]], Some(1), None)
        ]]
    );
    assert_eq!(deps_of(&g, "x"), vec!["a", "a"]);
    runs.borrow_mut().clear();
    a.set(2);
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("a", &[&[2]], Some(2), None),
            place("a", &[&[2]], Some(2), None)
        ]]
    );
    runs.borrow_mut().clear();
    take(&xl);
    rewire_through(&kept, vec![a.erased()]);
    assert!(runs.borrow().is_empty());
    assert!(take(&xl).is_empty(), "released without a wave");
    assert_eq!(a.status().lifecycle, Lifecycle::Active);
    a.set(3);
    assert_eq!(
        *runs.borrow(),
        vec![vec![place("a", &[&[3]], Some(3), None)]]
    );
}

/// C-53 — "From [a, a] to [a, b, a] both connections are kept in order and only b's
/// snapshot is the input; a's next array arrives at the first and third places and b's
/// at the second." (R-request-order@7, graphrefly:D821)
#[test]
fn c53_a_rewire_from_a_a_to_a_b_a_keeps_both_connections() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.state_opts(10i32, named("b"));
    let (runs, kept) = new_runs();
    let x = g.node_opts::<i32, _>(vec![a.erased(), a.erased()], x_fn(&runs, &kept), named("x"));
    let _ux = x.subscribe(|_| {});
    runs.borrow_mut().clear();
    rewire_through(&kept, vec![a.erased(), b.erased(), a.erased()]);
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("a", &[], Some(1), None),
            place("b", &[&[10]], Some(10), None),
            place("a", &[], Some(1), None)
        ]]
    );
    runs.borrow_mut().clear();
    a.set(2);
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("a", &[&[2]], Some(2), None),
            place("b", &[], Some(10), None),
            place("a", &[&[2]], Some(2), None)
        ]]
    );
    runs.borrow_mut().clear();
    b.set(11);
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("a", &[], Some(2), None),
            place("b", &[&[11]], Some(11), None),
            place("a", &[], Some(2), None)
        ]]
    );
}

/// C-53 — "From [a, b] to [b, a, a] the first place of a keeps the connection and the
/// second brings a's snapshot; the rewire to [b] releases every connection to a, which
/// deactivates, and a later write of a does not reach X." (graphrefly:D821)
#[test]
fn c53_a_rewire_from_a_b_to_b_a_a_and_then_to_b() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.state_opts(10i32, named("b"));
    let (runs, kept) = new_runs();
    let x = g.node_opts::<i32, _>(vec![a.erased(), b.erased()], x_fn(&runs, &kept), named("x"));
    let _ux = x.subscribe(|_| {});
    runs.borrow_mut().clear();
    rewire_through(&kept, vec![b.erased(), a.erased(), a.erased()]);
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("b", &[], Some(10), None),
            place("a", &[], Some(1), None),
            place("a", &[&[1]], Some(1), None)
        ]]
    );
    runs.borrow_mut().clear();
    rewire_through(&kept, vec![b.erased()]);
    assert_eq!(a.status().lifecycle, Lifecycle::Inactive);
    a.set(2);
    assert!(runs.borrow().is_empty(), "a no longer reaches X");
    b.set(11);
    assert_eq!(
        *runs.borrow(),
        vec![vec![place("b", &[&[11]], Some(11), None)]]
    );
}

/// C-53 — "The replace gives every place of the new instance a START snapshot, releases
/// b, and the replace back acquires it again; the inactive node only changes its
/// definition and gets both places at its activation; the ended node gets a new
/// instance over both." (R-request-order@7, R-subscription@5, graphrefly:D821)
#[test]
fn c53_a_replace_onto_a_repeated_dependency() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.state_opts(10i32, named("b"));
    let (runs, kept) = new_runs();
    let x = g.node_opts::<i32, _>(vec![a.erased(), b.erased()], x_fn(&runs, &kept), named("x"));
    let (xl, _ux) = rec(&x);
    take(&xl);
    runs.borrow_mut().clear();
    x.replace(
        vec![a.erased(), a.erased()],
        x_fn(&runs, &kept),
        ReplaceOpts::default(),
    );
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("a", &[&[1]], Some(1), None),
            place("a", &[&[1]], Some(1), None)
        ]]
    );
    assert_eq!(kinds(&take(&xl))[0][0], "START");
    assert_eq!(b.status().lifecycle, Lifecycle::Inactive, "b is released");
    runs.borrow_mut().clear();
    a.set(2);
    assert_eq!(
        *runs.borrow(),
        vec![vec![
            place("a", &[&[2]], Some(2), None),
            place("a", &[&[2]], Some(2), None)
        ]]
    );
    x.replace(
        vec![a.erased(), b.erased()],
        x_fn(&runs, &kept),
        ReplaceOpts::default(),
    );
    assert_eq!(b.status().lifecycle, Lifecycle::Active, "acquired again");

    // An inactive node: only its definition changes; both places at its activation.
    let (runs2, kept2) = new_runs();
    let idle = g.node_opts::<i32, _>(vec![a.erased()], x_fn(&runs2, &kept2), named("idle"));
    idle.replace(
        vec![a.erased(), a.erased()],
        x_fn(&runs2, &kept2),
        ReplaceOpts::default(),
    );
    assert!(runs2.borrow().is_empty());
    assert_eq!(idle.definition().deps.len(), 2);
    let _ui = idle.subscribe(|_| {});
    assert_eq!(
        *runs2.borrow(),
        vec![vec![
            place("a", &[&[2]], Some(2), None),
            place("a", &[&[2]], Some(2), None)
        ]]
    );

    // An ended node gets a new instance over both.
    let (runs3, kept3) = new_runs();
    let ended = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| ctx.down(vec![Message::Complete]),
        named("ended"),
    );
    let _ue = ended.subscribe(|_| {});
    assert_eq!(ended.status().output, OutputStatus::Completed);
    ended.replace(
        vec![a.erased(), a.erased()],
        x_fn(&runs3, &kept3),
        ReplaceOpts::default(),
    );
    assert_eq!(
        *runs3.borrow(),
        vec![vec![
            place("a", &[&[2]], Some(2), None),
            place("a", &[&[2]], Some(2), None)
        ]]
    );
}

/// C-53 — "One array of a reaches every place of X and of Z, each of which runs once in
/// the wave, also for a batch of two writes and for an INVALIDATE." Z over [X, a, X] with
/// X over [a, a] (R-wave@4, graphrefly:D821).
///
/// For the INVALIDATE, X and Z have the auto policy, under which their functions do not
/// run (R-invalidation@2): checked as one INVALIDATE out of each, and no run.
#[test]
fn c53_one_array_reaches_every_place_of_x_and_z() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let (xr, xk) = new_runs();
    let x = g.node_opts::<i32, _>(vec![a.erased(), a.erased()], x_fn(&xr, &xk), named("x"));
    let (zr, zk) = new_runs();
    let z = g.node_opts::<i32, _>(
        vec![x.erased(), a.erased(), x.erased()],
        x_fn(&zr, &zk),
        named("z"),
    );
    let (xl, _ux) = rec(&x);
    let (zl, _uz) = rec(&z);
    take(&xl);
    take(&zl);
    xr.borrow_mut().clear();
    zr.borrow_mut().clear();
    a.set(2);
    assert_eq!(
        *xr.borrow(),
        vec![vec![place("a", &[&[2]], Some(2), None); 2]]
    );
    assert_eq!(
        *zr.borrow(),
        vec![vec![
            place("x", &[&[2]], Some(2), None),
            place("a", &[&[2]], Some(2), None),
            place("x", &[&[2]], Some(2), None)
        ]]
    );
    xr.borrow_mut().clear();
    zr.borrow_mut().clear();
    g.batch(|| -> Result<(), ()> {
        a.set(3);
        a.set(4);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        *xr.borrow(),
        vec![vec![place("a", &[&[3, 4]], Some(4), None); 2]]
    );
    assert_eq!(
        *zr.borrow(),
        vec![vec![
            place("x", &[&[3, 4]], Some(4), None),
            place("a", &[&[3, 4]], Some(4), None),
            place("x", &[&[3, 4]], Some(4), None)
        ]]
    );
    xr.borrow_mut().clear();
    zr.borrow_mut().clear();
    take(&xl);
    take(&zl);
    a.invalidate();
    assert_eq!(take(&xl), arrays(&[&["PENDING", "INVALIDATE"]]));
    assert_eq!(take(&zl), arrays(&[&["PENDING", "INVALIDATE"]]));
    assert!(xr.borrow().is_empty() && zr.borrow().is_empty());
}

/// C-53 — "Under the auto policies a's COMPLETE counts at each of its places and X stays
/// open until b completes too; a's ERROR ends X with one ERROR." (R-terminals@2,
/// graphrefly:D821)
#[test]
fn c53_a_terminal_counts_at_each_place() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.state_opts(10i32, named("b"));
    let (runs, kept) = new_runs();
    let x = g.node_opts::<i32, _>(
        vec![a.erased(), b.erased(), a.erased()],
        x_fn(&runs, &kept),
        named("x"),
    );
    let _ux = x.subscribe(|_| {});
    a.complete();
    assert_eq!(x.status().output, OutputStatus::Open);
    b.complete();
    assert_eq!(x.status().output, OutputStatus::Completed);

    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let (runs, kept) = new_runs();
    let x = g.node_opts::<i32, _>(vec![a.erased(), a.erased()], x_fn(&runs, &kept), named("x"));
    let (xl, _ux) = rec(&x);
    take(&xl);
    a.error("e");
    assert_eq!(take(&xl), arrays(&[&["PENDING", "ERROR e"]]), "one ERROR");
}

// ── C-55 ────────────────────────────────────────────────────────────────────
//
// Left for the checkpoint phase: "the checkpoint keep[s] the list and the recipe as they
// were given", "the checkpoint holds that k, and the restored P sends what the live one
// sends" (capture, restore, subscribe and write a).

/// C-55 — "P's definition, the topology description ... keep the list and the recipe as
/// they were given, nested data included; b's write does not reach P. The replace and
/// the rewire take the list and the recipe as they were when they were asked for, not as
/// they are when the request runs. The live P goes on with the k it was built with ... A
/// language in which the host cannot reach the kernel's objects shows the same without a
/// copy." (R-node@4, R-request-order@7)
#[test]
fn c55_a_nodes_dependency_list_and_recipe_stay_as_given() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let b = g.state_opts(2i32, named("b"));
    let c = g.state_opts(3i32, named("c"));
    let mut recipe = json!({ "ref": "plus", "config": { "k": 5, "nested": [1, 2] } });
    let given = recipe.clone();
    // The factory reads k when it builds the function.
    let factory = |recipe: &serde_json::Value| {
        let k = recipe["config"]["k"].as_i64().unwrap() as i32;
        move |ctx: &Ctx| {
            if let Some(v) = ctx.dep(0).value::<i32>() {
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*v + k))]);
            }
        }
    };
    let kept: Slot = Rc::new(RefCell::new(None));
    let mut list = vec![a.erased()];
    let p = {
        cl!(kept);
        let f = factory(&recipe);
        g.node_opts::<i32, _>(
            list.clone(),
            move |ctx| {
                *kept.borrow_mut() = Some(ctx.defer());
                f(ctx);
            },
            with(
                "p",
                NodeOpts {
                    recipe: Some(recipe.clone()),
                    ..NodeOpts::default()
                },
            ),
        )
    };
    let (pl, _up) = rec(&p);
    assert_eq!(take(&pl), arrays(&[&["START", "DATA 6"]]));

    // The host changes its own list and recipe.
    list.push(b.erased());
    recipe["config"]["k"] = json!(9);
    recipe["config"]["nested"]
        .as_array_mut()
        .unwrap()
        .push(json!(3));
    // And what it read.
    let mut def = p.definition();
    def.deps.push(b.erased());
    def.recipe.as_mut().unwrap()["config"]["k"] = json!(9);
    let def = p.definition();
    assert_eq!(def.deps.len(), 1);
    assert!(def.deps[0].ptr_eq(&a.erased()));
    assert_eq!(def.recipe, Some(given.clone()), "nested data included");
    assert_eq!(deps_of(&g, "p"), vec!["a"]);
    b.set(20);
    assert!(take(&pl).is_empty(), "b's write does not reach P");
    a.set(2);
    assert_eq!(
        take(&pl),
        arrays(&[&["PENDING", "DATA 7"]]),
        "the k it was built with"
    );

    // The rewire takes the list as it was asked for.
    g.batch(|| -> Result<(), ()> {
        let mut asked = vec![a.erased(), b.erased()];
        kept.borrow().as_ref().unwrap().rewire(asked.clone());
        asked.push(c.erased());
        Ok(())
    })
    .unwrap();
    assert_eq!(deps_of(&g, "p"), vec!["a", "b"]);

    // The replace takes the list and the recipe as they were asked for.
    let mut r2 = json!({ "ref": "plus", "config": { "k": 100, "nested": [] } });
    let r2_given = r2.clone();
    g.batch(|| -> Result<(), ()> {
        let mut asked = vec![a.erased(), c.erased()];
        p.replace(
            asked.clone(),
            factory(&r2),
            ReplaceOpts {
                recipe: Some(r2.clone()),
                ..ReplaceOpts::default()
            },
        );
        asked.push(b.erased());
        r2["config"]["k"] = json!(0);
        Ok(())
    })
    .unwrap();
    let def = p.definition();
    assert_eq!(def.deps.len(), 2);
    assert!(def.deps[0].ptr_eq(&a.erased()) && def.deps[1].ptr_eq(&c.erased()));
    assert_eq!(def.recipe, Some(r2_given));
    assert_eq!(deps_of(&g, "p"), vec!["a", "c"]);
}

// ── C-56 ────────────────────────────────────────────────────────────────────

/// C-56 (1) — "The sink receives the ERROR alone, with the payload boom; nothing N sent in
/// that run arrives, and the late sink gets the value of the run before with the ERROR.
/// Under the manual INVALIDATE policy the same holds, and the INVALIDATE N sent before it
/// threw is dropped too, so N ends holding the value its input retracted."
/// (R-failure@5, graphrefly:D824)
#[test]
fn c56_a_throw_drops_what_its_run_sent() {
    for policy in [Auto, Manual] {
        let g = graph();
        let a = g.state_opts(1i32, named("a"));
        let n = g.node_opts::<i32, _>(
            vec![a.erased()],
            |ctx| {
                let v = *ctx.dep(0).value::<i32>().unwrap();
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]);
                if v == 2 {
                    ctx.down(vec![data(99)]);
                    panic!("boom");
                }
            },
            with("n", pol(Auto, Auto, policy)),
        );
        let (log, _u) = rec(&n);
        take(&log);
        a.set(2);
        assert_eq!(
            take(&log),
            arrays(&[&["PENDING", "ERROR boom"]]),
            "{policy:?}"
        );
        let (late, _ul) = rec(&n);
        assert_eq!(
            take(&late),
            arrays(&[&["START", "DATA 1", "ERROR boom"]]),
            "{policy:?}"
        );
    }

    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let n = g.node_opts::<i32, _>(
        vec![a.erased()],
        |ctx| {
            if ctx.dep(0).invalidated() {
                ctx.down(vec![Message::Invalidate]);
                panic!("boom");
            }
            fwd(ctx);
        },
        with("n", pol(Auto, Auto, Manual)),
    );
    let (log, _u) = rec(&n);
    take(&log);
    a.invalidate();
    assert_eq!(take(&log), arrays(&[&["PENDING", "ERROR boom"]]));
    assert_eq!(
        n.cache(),
        Some(1),
        "N ends holding the value its input retracted"
    );
}

/// C-56 (2) — "N's DATA is one array and the kernel's COMPLETE another after it; alone,
/// the COMPLETE is one array; where the function ended its own output the kernel adds
/// none." (R-terminals@2, R-wave@4)
#[test]
fn c56_the_kernels_complete_is_an_array_of_its_own() {
    let build = |ends_itself: bool| {
        let g = graph();
        let a = g.state_opts(1i32, named("a"));
        let n = g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                if ends_itself && ctx.dep(0).terminal().is_some() {
                    ctx.down(vec![data(9), Message::Complete]);
                    return;
                }
                fwd(ctx);
            },
            named("n"),
        );
        let (log, u) = rec(&n);
        take(&log);
        (g, a, log, u)
    };
    let (g, a, log, _u) = build(false);
    g.batch(|| -> Result<(), ()> {
        a.set(5);
        a.complete();
        Ok(())
    })
    .unwrap();
    assert_eq!(
        take(&log),
        arrays(&[&["PENDING", "DATA 5"], &["PENDING", "COMPLETE"]])
    );

    let (_g, a, log, _u) = build(false);
    a.complete();
    assert_eq!(take(&log), arrays(&[&["PENDING", "COMPLETE"]]));

    let (_g, a, log, _u) = build(true);
    a.complete();
    assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 9", "COMPLETE"]]));
}

/// C-56 (3) — "The payload is the error's message; a thrown string, number or record is
/// the payload itself, in a language that can throw one; the value that cannot be a
/// payload gives the empty string." In Rust a panic's text is the payload; a number or a
/// record is a panic whose payload is not text, which gives the empty string
/// (R-failure@5, graphrefly:D814, graphrefly:D824).
#[test]
fn c56_the_error_payload_of_a_throw() {
    #[derive(Debug)]
    struct Record {
        _field: i32,
    }
    let throwers: Vec<(&str, fn(), &str)> = vec![
        ("message", (|| panic!("boom")) as fn(), "boom"),
        (
            "string",
            (|| std::panic::panic_any(String::from("a string"))) as fn(),
            "a string",
        ),
        ("number", (|| std::panic::panic_any(42i32)) as fn(), ""),
        (
            "record",
            (|| std::panic::panic_any(Record { _field: 1 })) as fn(),
            "",
        ),
    ];
    for (id, throw, expected) in throwers {
        let g = graph();
        let a = g.state_opts(1i32, named("a"));
        let n = g.node_opts::<i32, _>(vec![a.erased()], move |_| throw(), named(id));
        let (errors, _u) = record_errors(&n);
        assert_eq!(evs(&errors), vec![expected.to_owned()], "{id}");
    }
}

/// C-56 (4) — "In either order and under either policy N sends INVALIDATE as an array of
/// its own and then the ERROR; holding no value it sends the ERROR alone."
/// (R-terminals@2, R-invalidation@2)
#[test]
fn c56_an_invalidate_goes_before_an_error_in_one_wave() {
    for policy in [Auto, Manual] {
        for error_first in [true, false] {
            for holding in [true, false] {
                let g = graph();
                let a = g.state_opts(1i32, named("a"));
                let b = g.state_opts(2i32, named("b"));
                let n = g.node_opts::<i32, _>(
                    vec![a.erased(), b.erased()],
                    move |ctx| {
                        if holding {
                            if let (Some(x), Some(y)) =
                                (ctx.dep(0).value::<i32>(), ctx.dep(1).value::<i32>())
                            {
                                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                                    *x + *y,
                                ))]);
                            }
                        }
                    },
                    with("n", pol(Auto, Auto, policy)),
                );
                let (log, _u) = rec(&n);
                take(&log);
                g.batch(|| -> Result<(), ()> {
                    if error_first {
                        a.error("e");
                        b.invalidate();
                    } else {
                        b.invalidate();
                        a.error("e");
                    }
                    Ok(())
                })
                .unwrap();
                let case = format!("{policy:?}, error first {error_first}, holding {holding}");
                if holding {
                    assert_eq!(
                        take(&log),
                        arrays(&[&["PENDING", "INVALIDATE"], &["PENDING", "ERROR e"]]),
                        "{case}"
                    );
                } else {
                    assert_eq!(take(&log), arrays(&[&["PENDING", "ERROR e"]]), "{case}");
                }
            }
        }
    }
}

/// C-56 (5) — "In either order N sends INVALIDATE first and then what its function sends
/// on a's new value, with b holding none; under the manual policy the function runs once,
/// is given the INVALIDATE as its input, and the kernel sends none."
/// (R-invalidation@2, R-wave@4)
#[test]
fn c56_an_invalidate_goes_before_another_inputs_data() {
    for policy in [Auto, Manual] {
        for write_first in [true, false] {
            let g = graph();
            let a = g.state_opts(1i32, named("a"));
            let b = g.state_opts(2i32, named("b"));
            let runs: Shared<(Option<i32>, bool, bool)> = Rc::new(RefCell::new(Vec::new()));
            let n = {
                cl!(runs);
                g.node_opts::<i32, _>(
                    vec![a.erased(), b.erased()],
                    move |ctx| {
                        let bv = ctx.dep(1).value::<i32>().map(|v| *v);
                        runs.borrow_mut()
                            .push((bv, ctx.dep(1).has(), ctx.dep(1).invalidated()));
                        let av = *ctx.dep(0).value::<i32>().unwrap();
                        ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(
                            av * 10 + bv.unwrap_or(0),
                        ))]);
                    },
                    with("n", pol(Auto, Auto, policy)),
                )
            };
            let (log, _u) = rec(&n);
            take(&log);
            runs.borrow_mut().clear();
            g.batch(|| -> Result<(), ()> {
                if write_first {
                    a.set(3);
                    b.invalidate();
                } else {
                    b.invalidate();
                    a.set(3);
                }
                Ok(())
            })
            .unwrap();
            let case = format!("{policy:?}, write first {write_first}");
            match policy {
                Auto => {
                    assert_eq!(
                        take(&log),
                        arrays(&[&["PENDING", "INVALIDATE"], &["PENDING", "DATA 30"]]),
                        "{case}"
                    );
                    assert_eq!(*runs.borrow(), vec![(None, false, false)], "{case}");
                }
                Manual => {
                    assert_eq!(*runs.borrow(), vec![(None, false, true)], "{case}");
                    assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 30"]]), "{case}");
                }
            }
        }
    }
}

// ── C-60 ────────────────────────────────────────────────────────────────────

/// C-60 (1) — "Alone, the sink receives PENDING and RESOLVED and N keeps its value;
/// between the two arrays the sink receives those two and nothing for the empty one;
/// after the function returned nothing reaches the sink, where a call that carries DATA
/// starts a wave." (R-wave@4, graphrefly:D830)
///
/// Clauses (2)-(4) are the restart and pause modules' (module phase).
#[test]
fn c60_an_empty_array_is_no_output() {
    let g = graph();
    let a = g.state_opts(1i32, named("a"));
    let kept: Slot = Rc::new(RefCell::new(None));
    let n = {
        cl!(kept);
        g.node_opts::<i32, _>(
            vec![a.erased()],
            move |ctx| {
                *kept.borrow_mut() = Some(ctx.defer());
                match *ctx.dep(0).value::<i32>().unwrap() {
                    2 => ctx.down(vec![]),
                    3 => {
                        ctx.down(vec![data(3)]);
                        ctx.down(vec![]);
                        ctx.down(vec![data(4)]);
                    }
                    v => ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(v))]),
                }
            },
            named("n"),
        )
    };
    let (log, _u) = rec(&n);
    take(&log);
    a.set(2);
    assert_eq!(take(&log), arrays(&[&["PENDING", "RESOLVED"]]));
    assert_eq!(n.cache(), Some(1));
    a.set(3);
    assert_eq!(
        take(&log),
        arrays(&[&["PENDING", "DATA 3"], &["PENDING", "DATA 4"]])
    );
    send(&kept, vec![]);
    assert!(take(&log).is_empty(), "an empty late array starts no wave");
    send(&kept, vec![data(5)]);
    assert_eq!(take(&log), arrays(&[&["PENDING", "DATA 5"]]));
}

// ── graphrefly-rs:D23: what an ERROR carries ───────────────────────────────

/// Every ERROR payload `node` delivers to a sink.
fn error_payloads<T: 'static>(node: &Node<T>) -> (Shared<graphrefly::ErrorPayload>, Unsub) {
    let seen: Shared<graphrefly::ErrorPayload> = Rc::default();
    let sink = seen.clone();
    let unsub = node.subscribe(move |msgs: &[Message<AnyValue>]| {
        for m in msgs {
            if let Message::Error(e) = m {
                sink.borrow_mut().push(e.clone());
            }
        }
    });
    (seen, unsub)
}

// R-messages, graphrefly:D814 (1): a JSON number, null and record are payloads, and a
// dependent's DepView::terminal gives the same payload.
#[test]
fn a_json_payload_reaches_a_sink_and_a_dependents_terminal() {
    for payload in [
        json!(42),
        json!(null),
        json!({ "code": 7, "why": ["a", 1.5] }),
    ] {
        let g = graph();
        let s = g.state_empty::<i32>();
        let terminals: Shared<Option<DepTerminal>> = Rc::default();
        let dependent = {
            cl!(terminals);
            g.node_opts::<i32, _>(
                vec![s.erased()],
                move |ctx: &Ctx| {
                    let end = ctx.dep(0).terminal().cloned();
                    terminals.borrow_mut().push(end.clone());
                    if let Some(DepTerminal::Error(e)) = end {
                        ctx.down(vec![Message::Error(e)]);
                    }
                },
                GraphNodeOpts::named("d").with_node(NodeOpts {
                    error: Manual,
                    ..NodeOpts::default()
                }),
            )
        };
        let (at_sink, _u1) = error_payloads(s.node());
        let (at_dependent, _u2) = error_payloads(&dependent);
        s.error(payload.clone());
        let want = graphrefly::ErrorPayload::Json(payload.clone());
        assert_eq!(*at_sink.borrow(), std::slice::from_ref(&want), "{payload}");
        assert_eq!(
            terminals.borrow().last(),
            Some(&Some(DepTerminal::Error(want.clone()))),
            "{payload}"
        );
        // The dependent sends the payload it was given: its sink gets the same one.
        assert_eq!(*at_dependent.borrow(), [want], "{payload}");
    }
}

// graphrefly:D814 (2): at a host write a boolean payload is not written, and the write
// fails.
#[test]
fn a_boolean_payload_is_refused_at_a_host_write() {
    let g = graph();
    let s = g.state(1i32);
    let (log, _u) = rec(s.node());
    take(&log);
    for payload in [json!(true), json!(false)] {
        let refused = catch_unwind(AssertUnwindSafe(|| s.error(payload.clone())));
        assert!(refused.is_err(), "{payload} is refused");
    }
    assert!(take(&log).is_empty(), "nothing was written");
    s.set(2);
    assert_eq!(
        take(&log),
        arrays(&[&["PENDING", "DATA 2"]]),
        "the state is live"
    );
}

// graphrefly:D814 (2): in node output a boolean payload is an invalid output array, so
// a panic and the node's ERROR; a later array through DeferredCtx panics to its caller.
#[test]
fn a_boolean_payload_in_node_output_is_the_nodes_error() {
    let g = graph();
    let s = g.state(1i32);
    let kept: Slot = Rc::default();
    let n = {
        cl!(kept);
        g.node::<i32, _>(vec![s.erased()], move |ctx: &Ctx| {
            *kept.borrow_mut() = Some(ctx.defer());
            if *ctx.dep(0).value::<i32>().unwrap() == 2 {
                ctx.down(vec![Message::error(json!(true))]);
            }
        })
    };
    let (errors, _u) = error_payloads(&n);
    let deferred = kept.borrow().clone().expect("the first run kept its ctx");
    let refused = catch_unwind(AssertUnwindSafe(|| {
        deferred.down(vec![Message::error(json!(false))])
    }));
    assert!(
        refused.is_err(),
        "a later array with a boolean payload is refused"
    );
    assert!(errors.borrow().is_empty());
    s.set(2);
    let errors = errors.borrow();
    assert_eq!(errors.len(), 1);
    let text = errors[0].as_str().expect("a panic's text payload");
    assert!(text.contains("may not be a boolean"), "{text}");
}
