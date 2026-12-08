//! CHECKPOINT-COVERAGE-RS (graphrefly-rs:D25): which node factories a checkpoint
//! carries and the default registry rebuilds, and the refusal of those it does not,
//! one test per class. Restore is cold (graphrefly-rs:D12) and its values are JSON
//! (graphrefly-rs:D9).

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use graphrefly::environment::EnvironmentDrivers;
use graphrefly::sources::{empty, from_timer, interval, never, throw_error, timer};
use graphrefly::{
    default_restore_registry, restore_graph, DriverCancel, Graph, GraphCheckpoint,
    GraphCheckpointFactory, GraphCheckpointNode, GraphNodeOpts, GraphOptions, LocalAsyncDriver,
    OutputStatus, RestoreGraphOptions,
};
use serde_json::{json, Value};

type Sleeper = (Rc<Cell<bool>>, Option<Box<dyn FnOnce()>>);
type Ticker = (Rc<Cell<bool>>, Rc<dyn Fn()>);

/// A local async driver the test fires by hand.
#[derive(Default)]
struct Hand {
    sleepers: RefCell<Vec<Sleeper>>,
    intervals: RefCell<Vec<Ticker>>,
}

impl Hand {
    /// Ticks every live interval once.
    fn tick(&self) {
        let intervals: Vec<_> = self.intervals.borrow().clone();
        for (active, callback) in intervals {
            if active.get() {
                callback();
            }
        }
    }

    /// Fires the oldest live sleeper.
    fn wake_first(&self) {
        let next = {
            let mut sleepers = self.sleepers.borrow_mut();
            let i = sleepers
                .iter()
                .position(|(a, _)| a.get())
                .expect("a sleeper");
            sleepers.remove(i).1
        };
        (next.expect("one shot"))();
    }

    fn live_sleepers(&self) -> usize {
        self.sleepers
            .borrow()
            .iter()
            .filter(|(a, _)| a.get())
            .count()
    }
}

impl LocalAsyncDriver for Hand {
    fn sleep(&self, _: Duration, callback: Box<dyn FnOnce()>) -> DriverCancel {
        let active = Rc::new(Cell::new(true));
        self.sleepers
            .borrow_mut()
            .push((active.clone(), Some(callback)));
        Box::new(move || active.set(false))
    }

    fn interval(&self, _: Duration, callback: Rc<dyn Fn()>) -> DriverCancel {
        let active = Rc::new(Cell::new(true));
        self.intervals.borrow_mut().push((active.clone(), callback));
        Box::new(move || active.set(false))
    }

    fn spawn_local(&self, _: Pin<Box<dyn Future<Output = ()> + 'static>>) -> DriverCancel {
        Box::new(|| {})
    }
}

fn timed_graph(driver: &Rc<Hand>) -> GraphOptions {
    GraphOptions {
        environment: EnvironmentDrivers::new().with_local_async(driver.clone()),
        ..GraphOptions::default()
    }
}

fn restore_with(checkpoint: GraphCheckpoint, graph: GraphOptions) -> Graph {
    let mut options = RestoreGraphOptions::new(default_restore_registry());
    options.graph = graph;
    restore_graph(checkpoint, options).expect("the default registry rebuilds it")
}

fn saved<'a>(checkpoint: &'a GraphCheckpoint, id: &str) -> &'a GraphCheckpointNode {
    checkpoint
        .nodes
        .iter()
        .find(|n| n.id == id)
        .unwrap_or_else(|| panic!("{id} is saved"))
}

fn recipe(checkpoint: &GraphCheckpoint, id: &str) -> (String, Option<Value>) {
    match &saved(checkpoint, id).factory {
        GraphCheckpointFactory::RegistryRef { ref_, config } => (ref_.clone(), config.clone()),
    }
}

fn record(node: &graphrefly::Node<Value>) -> (Rc<RefCell<Vec<Value>>>, impl Drop) {
    let seen: Rc<RefCell<Vec<Value>>> = Rc::default();
    let sink = seen.clone();
    let unsub = node.subscribe(move |msgs| {
        for m in msgs {
            if let graphrefly::Message::Data(v) = m {
                if let Ok(v) = v.clone().downcast::<Value>() {
                    sink.borrow_mut().push((*v).clone());
                }
            }
        }
    });
    (seen, unsub)
}

/// graphrefly-rs:D25 (1): timer and fromTimer carry `{ ms }`. One restored before it
/// fired waits again from its activation and then sends its tick over JSON; one
/// restored after it fired is restored ended and starts no sleep.
#[test]
fn timer_and_from_timer_restore_from_their_recipe() {
    let hand = Rc::new(Hand::default());
    let g = graphrefly::graph_opts(timed_graph(&hand));
    let fired = g.init_node(from_timer(10), vec![], GraphNodeOpts::named("fired"));
    let waiting = g.init_node(timer(40), vec![], GraphNodeOpts::named("waiting"));
    let _u = (fired.subscribe(|_| {}), waiting.subscribe(|_| {}));
    hand.wake_first();
    assert_eq!(fired.status().output, OutputStatus::Completed);
    assert_eq!(waiting.status().output, OutputStatus::Open);
    let cp = g.checkpoint().expect("timers are captured");
    assert_eq!(
        recipe(&cp, "fired"),
        ("fromTimer".to_owned(), Some(json!({ "ms": 10 })))
    );
    assert_eq!(
        recipe(&cp, "waiting"),
        ("timer".to_owned(), Some(json!({ "ms": 40 })))
    );

    let hand2 = Rc::new(Hand::default());
    let r = restore_with(cp, timed_graph(&hand2));
    let f = r.find("fired").unwrap().as_node::<Value>();
    let w = r.find("waiting").unwrap().as_node::<Value>();
    let _uf = f.subscribe(|_| {});
    assert_eq!(f.status().output, OutputStatus::Completed, "restored ended");
    assert_eq!(hand2.live_sleepers(), 0, "an ended timer starts no sleep");
    let (seen, _uw) = record(&w);
    assert_eq!(
        hand2.live_sleepers(),
        1,
        "it waits again from its activation"
    );
    hand2.wake_first();
    assert_eq!(*seen.borrow(), vec![json!(0)], "its tick is JSON");
    assert_eq!(w.status().output, OutputStatus::Completed);
}

/// graphrefly-rs:D25 (1): interval keeps the next tick's number in private state and
/// carries `{ ms }`; restored, it counts on from the saved number.
#[test]
fn interval_counts_on_from_its_saved_number() {
    let hand = Rc::new(Hand::default());
    let g = graphrefly::graph_opts(timed_graph(&hand));
    let ticks = g.init_node(interval(5), vec![], GraphNodeOpts::named("ticks"));
    let seen: Rc<RefCell<Vec<u64>>> = Rc::default();
    let sink = seen.clone();
    let _u = ticks.subscribe(move |msgs| {
        for m in msgs {
            if let graphrefly::Message::Data(v) = m {
                sink.borrow_mut()
                    .push(*v.clone().downcast::<u64>().unwrap());
            }
        }
    });
    hand.tick();
    hand.tick();
    hand.tick();
    assert_eq!(*seen.borrow(), vec![0, 1, 2]);
    let cp = g.checkpoint().expect("an interval is captured");
    assert_eq!(
        recipe(&cp, "ticks"),
        ("interval".to_owned(), Some(json!({ "ms": 5 })))
    );
    assert_eq!(saved(&cp, "ticks").private_state, Some(json!(3)));

    let hand2 = Rc::new(Hand::default());
    let r = restore_with(cp, timed_graph(&hand2));
    let t = r.find("ticks").unwrap().as_node::<Value>();
    let (seen2, _ut) = record(&t);
    assert_eq!(*seen2.borrow(), vec![json!(2)], "its saved value first");
    hand2.tick();
    hand2.tick();
    assert_eq!(*seen2.borrow(), vec![json!(2), json!(3), json!(4)]);
}

/// graphrefly-rs:D25 (1): empty, never and throwError round-trip through their
/// recipes: empty and throwError restored ended, never restored waiting.
#[test]
fn empty_never_and_throw_error_restore_from_their_recipes() {
    let g = graphrefly::graph();
    let e = g.init_node(empty::<Value>(), vec![], GraphNodeOpts::named("e"));
    let n = g.init_node(never::<Value>(), vec![], GraphNodeOpts::named("n"));
    let t = g.init_node(
        throw_error::<Value>(json!({ "code": 7 })),
        vec![],
        GraphNodeOpts::named("t"),
    );
    let _u = (
        e.subscribe(|_| {}),
        n.subscribe(|_| {}),
        t.subscribe(|_| {}),
    );
    let cp = g.checkpoint().expect("captured");
    assert_eq!(recipe(&cp, "e").0, "empty");
    assert_eq!(recipe(&cp, "n").0, "never");
    assert_eq!(
        recipe(&cp, "t"),
        (
            "throwError".to_owned(),
            Some(json!({ "error": { "code": 7 } }))
        )
    );
    let r = restore_with(cp, GraphOptions::default());
    let re = r.find("e").unwrap().as_node::<Value>();
    let rn = r.find("n").unwrap().as_node::<Value>();
    let rt = r.find("t").unwrap().as_node::<Value>();
    let _r = (
        re.subscribe(|_| {}),
        rn.subscribe(|_| {}),
        rt.subscribe(|_| {}),
    );
    assert_eq!(re.status().output, OutputStatus::Completed);
    assert_eq!(rn.status().output, OutputStatus::Open);
    assert_eq!(rt.status().output, OutputStatus::Errored);
}

/// graphrefly-rs:D25 (1): a collection's items are saved through the registered
/// checkpoint encoders, as every other saved value is; an item type with none is still
/// refused.
#[test]
fn collection_items_are_saved_through_registered_encoders() {
    use graphrefly::{reactive_list, ReactiveListOptions};

    #[derive(Clone)]
    struct Celsius(i32);
    graphrefly::__binding_private::register_checkpoint_json_encoder::<Celsius>(|c, _| {
        Ok(json!({ "c": c.0 }))
    });
    let g = graphrefly::graph();
    let list = reactive_list::<Celsius>(&g, vec![Celsius(1)], ReactiveListOptions::named("temps"));
    list.append(Celsius(2));
    let _u = list.snapshot.subscribe(|_| {});
    let cp = g.checkpoint().expect("encoded items are saved");
    assert_eq!(
        saved(&cp, "temps/delta").private_state,
        Some(json!([{ "c": 1 }, { "c": 2 }]))
    );

    #[derive(Clone)]
    struct Unregistered;
    let g = graphrefly::graph();
    let _list =
        reactive_list::<Unregistered>(&g, vec![Unregistered], ReactiveListOptions::named("raw"));
    assert_eq!(
        g.checkpoint().unwrap_err().to_string(),
        "not restorable: raw/delta: its private state is not JSON"
    );
}

/// The refusal, as capture gives it: `not restorable: <id>: <reason>`.
fn refusal(g: &Graph) -> String {
    g.checkpoint()
        .expect_err("capture refuses the graph")
        .to_string()
}

/// graphrefly-rs:D25 (4): a transport source is refused as a live connection, and gets
/// no recipe, so nothing of its request reaches a checkpoint.
#[test]
fn a_transport_source_is_refused_as_a_live_connection() {
    let g = graphrefly::graph();
    let h = g.init_node(
        graphrefly::from_http("https://example.invalid/secret"),
        vec![],
        GraphNodeOpts::named("h"),
    );
    // The refusal is no recipe (graphrefly-rs:D27): the definition shows none.
    assert!(h.definition().recipe.is_none());
    assert_eq!(
        refusal(&g),
        "not restorable: h: a live connection is not restored"
    );
}

/// The panic message of `build`, which must panic.
fn build_panic(build: impl FnOnce()) -> String {
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(build))
        .expect_err("building the node panics");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

/// graphrefly-rs:D27: a source built as not restorable has no recipe, so a graph that
/// requires one refuses it when it is built, as graphrefly-ts and graphrefly-py do.
#[test]
fn a_graph_requiring_recipes_refuses_a_transport_source_when_it_is_built() {
    let requiring = || {
        graphrefly::graph_opts(GraphOptions {
            require_recipe: true,
            ..GraphOptions::default()
        })
    };
    let required = "this graph requires a recipe on every computed node";

    let g = requiring();
    let message = build_panic(|| {
        g.init_node(
            graphrefly::from_http("https://example.invalid/"),
            vec![],
            GraphNodeOpts::named("h"),
        );
    });
    assert!(message.contains(required), "{message}");
    assert!(g.find("h").is_none());

    let g = requiring();
    let message = build_panic(|| {
        graphrefly::frame_source(&g, "frames", |_deliver| Box::new(|| {}));
    });
    assert!(message.contains(required), "{message}");

    let g = requiring();
    let s = g.state_empty_opts::<String>(GraphNodeOpts::named("s"));
    let message = build_panic(|| {
        graphrefly::to_http(&g, &s, |url: &String| {
            graphrefly::HttpRequest::new("GET", url.clone())
        });
    });
    assert!(message.contains(required), "{message}");

    // A caller's recipe is a recipe: the requiring graph builds the source.
    let g = requiring();
    let _h = g.init_node(
        graphrefly::from_http("https://example.invalid/"),
        vec![],
        GraphNodeOpts {
            restore: Some(graphrefly::RestoreFactoryMeta::registry_ref("host:feed")),
            ..GraphNodeOpts::named("h")
        },
    );
    assert!(g.find("h").is_some());
}

/// graphrefly-rs:D25 (4): a frame source, the transport end of a wire edge group, is
/// refused as a live connection too.
#[test]
fn a_frame_source_is_refused_as_a_live_connection() {
    let g = graphrefly::graph();
    let _f = graphrefly::frame_source(&g, "frames", |_deliver| Box::new(|| {}));
    assert_eq!(
        refusal(&g),
        "not restorable: frames: a live connection is not restored"
    );
}

/// graphrefly-rs:D25 (4): cron, fs watch and git hook sources keep their watch state in
/// closures this round, and are refused for it.
#[test]
fn a_watch_source_is_refused_for_its_state_outside_the_graph() {
    let g = graphrefly::graph();
    let _c = g.init_node(
        graphrefly::from_cron("*/5 * * * *"),
        vec![],
        GraphNodeOpts::named("cron"),
    );
    assert_eq!(
        refusal(&g),
        "not restorable: cron: its watch state is held outside the graph"
    );
}

/// A caller that gives a refused source a recipe of its own is taking its restore on:
/// the recipe is saved (graphrefly-rs:D19 (5)).
#[test]
fn a_caller_recipe_wins_over_a_built_in_refusal() {
    let g = graphrefly::graph();
    let _h = g.init_node(
        graphrefly::from_http("https://example.invalid/"),
        vec![],
        GraphNodeOpts {
            restore: Some(graphrefly::RestoreFactoryMeta::registry_ref("host:feed")),
            ..GraphNodeOpts::named("h")
        },
    );
    let cp = g.checkpoint().expect("the caller's recipe is saved");
    assert_eq!(recipe(&cp, "h"), ("host:feed".to_owned(), None));
}

/// A callback operator with no recipe from its caller is local-only (graphrefly-rs:D19
/// (5)): the registry cannot hold the caller's function.
#[test]
fn a_callback_operator_without_a_caller_recipe_is_local_only() {
    let g = graphrefly::graph();
    let s = g.state_opts(json!(1), GraphNodeOpts::named("s"));
    let _m = g.init_node(
        graphrefly::map(|v: &Value| v.clone()),
        vec![s.erased()],
        GraphNodeOpts::named("m"),
    );
    assert_eq!(
        refusal(&g),
        "not restorable: m: local-only, built or replaced without a recipe"
    );
}

/// graphrefly-rs:D25 (1): a bundle whose values are Rust structs is refused for them
/// once it holds one (here the resilience retry status; the patterns, solutions and
/// cascading cache bundles are of the same class this round).
#[test]
fn a_bundle_with_rust_struct_values_is_refused_for_them() {
    use graphrefly::{retry_status_node, BackoffPolicy, RetryEvent, RetryPolicy};
    let g = graphrefly::graph();
    let events = g.state_empty_opts::<RetryEvent>(GraphNodeOpts::named("events"));
    let status = retry_status_node(
        &g,
        &events,
        RetryPolicy::new(2, BackoffPolicy::None),
        "retry",
    );
    let _u = status.subscribe(|_| {});
    assert_eq!(
        refusal(&g),
        "not restorable: retry/status: its retained values are not JSON"
    );
}

/// graphrefly-rs:D25 (4): worker_derived is refused, since a running worker is not
/// restored.
#[cfg(feature = "tokio-worker")]
#[test]
fn a_worker_derived_node_is_refused_as_a_running_worker() {
    let g = graphrefly::graph();
    let s = g.state_opts(1i32, GraphNodeOpts::named("s"));
    let _w = graphrefly::worker_derived(
        &g,
        vec![s.erased()],
        |ctx| ctx.dep(0).value::<i32>().map(|v| *v),
        |v: i32| Ok::<i32, String>(v * 2),
        GraphNodeOpts::named("w"),
    );
    assert_eq!(
        refusal(&g),
        "not restorable: w: a running worker is not restored"
    );
}

/// graphrefly-rs:D25 (4): the outbound adapters and the websocket session are refused as
/// live connections at their events node, each marked in its own code.
#[test]
fn outbound_adapters_and_the_websocket_session_are_refused_as_live_connections() {
    use graphrefly::{to_http, websocket_session, HttpRequest, WebSocketRequest};
    let g = graphrefly::graph();
    let s = g.state_empty_opts::<String>(GraphNodeOpts::named("s"));
    let out = to_http(&g, &s, |url: &String| HttpRequest::new("GET", url.clone()));
    let _u = out.events.subscribe(|_| {});
    assert_eq!(
        refusal(&g),
        "not restorable: toHttp: a live connection is not restored"
    );

    let g = graphrefly::graph();
    let _ws = websocket_session(&g, WebSocketRequest::new("wss://example.invalid/"));
    assert_eq!(
        refusal(&g),
        "not restorable: webSocketSession/events: a live connection is not restored"
    );
}
