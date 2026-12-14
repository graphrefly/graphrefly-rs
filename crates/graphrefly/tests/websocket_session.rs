//! A WebSocket session whose driver calls back from inside its own calls (graphrefly-rs:D44).

use graphrefly::{
    graph_opts, websocket_session_with_options, BackoffPolicy, DriverCancel, EnvironmentDrivers,
    Graph, GraphError, GraphOptions, LocalAsyncDriver, LocalWebSocketDriver, LocalWebSocketSession,
    Message, Node, RetryPolicy, State, WebSocketDriverEvent, WebSocketEvent, WebSocketRequest,
    WebSocketSend, WebSocketSendResult, WebSocketSessionCommand, WebSocketSessionInbound,
    WebSocketSessionLifecycle, WebSocketSessionOptions, WebSocketSessionOutbound,
    WebSocketSessionSendPolicy,
};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

type Callback = Rc<dyn Fn(WebSocketDriverEvent)>;
type Log = Rc<RefCell<Vec<String>>>;
type Answer = Box<dyn FnOnce(Result<WebSocketSendResult, GraphError>)>;
/// Commands given once each, from the first notice of that name.
type Acts = Vec<(&'static str, Vec<WebSocketSessionCommand>)>;

/// The reconnect delays that wait. A cancel is logged, and leaves the delay to fire late.
#[derive(Default)]
struct Delays {
    log: Log,
    waiting: RefCell<Vec<Box<dyn FnOnce()>>>,
}

impl LocalAsyncDriver for Delays {
    fn sleep(&self, _: Duration, callback: Box<dyn FnOnce()>) -> DriverCancel {
        self.log.borrow_mut().push("sleep".to_owned());
        self.waiting.borrow_mut().push(callback);
        let log = self.log.clone();
        Box::new(move || log.borrow_mut().push("cancelSleep".to_owned()))
    }

    fn interval(&self, _: Duration, _: Rc<dyn Fn()>) -> DriverCancel {
        unreachable!("a session sets no interval")
    }

    fn spawn_local(&self, _: Pin<Box<dyn Future<Output = ()> + 'static>>) -> DriverCancel {
        unreachable!("a session spawns no future")
    }
}

/// What a connection reports inside `connect_session`, and whether it gives a handle.
struct Connect {
    inside: Vec<WebSocketDriverEvent>,
    handle: bool,
}

/// What a send does inside the call.
#[derive(Clone, Copy, PartialEq)]
enum Sends {
    Wait,
    Drop,
    DropThenAnswer,
}

struct Driver {
    log: Log,
    connects: RefCell<VecDeque<Connect>>,
    sends: Sends,
    callbacks: Rc<RefCell<Vec<Callback>>>,
    answers: Rc<RefCell<Vec<Answer>>>,
}

struct Session {
    log: Log,
    n: usize,
    sends: Sends,
    callback: Callback,
    answers: Rc<RefCell<Vec<Answer>>>,
}

impl LocalWebSocketDriver for Driver {
    fn connect(&self, _: WebSocketRequest, _: Callback) -> DriverCancel {
        Box::new(|| {})
    }

    fn connect_session(
        &self,
        _: WebSocketRequest,
        callback: Callback,
    ) -> Option<Rc<dyn LocalWebSocketSession>> {
        self.callbacks.borrow_mut().push(callback.clone());
        let n = self.callbacks.borrow().len();
        self.log.borrow_mut().push(format!("connect{n}"));
        let connect = self.connects.borrow_mut().pop_front().unwrap_or(QUIET);
        for event in connect.inside {
            callback(event);
        }
        connect.handle.then(|| {
            Rc::new(Session {
                log: self.log.clone(),
                n,
                sends: self.sends,
                callback,
                answers: self.answers.clone(),
            }) as Rc<dyn LocalWebSocketSession>
        })
    }
}

impl LocalWebSocketSession for Session {
    fn send(&self, _: WebSocketSend, done: Answer) -> DriverCancel {
        self.log.borrow_mut().push(format!("send{}", self.n));
        if self.sends != Sends::Wait {
            (self.callback)(close(1006));
        }
        if self.sends == Sends::DropThenAnswer {
            done(Err(GraphError::from("late")));
        } else {
            self.answers.borrow_mut().push(done);
        }
        let (log, n) = (self.log.clone(), self.n);
        Box::new(move || log.borrow_mut().push(format!("cancelSend{n}")))
    }

    fn close(&self, _: Option<u16>, _: Option<String>) {
        self.log.borrow_mut().push(format!("close{}", self.n));
    }

    fn cancel(&self) {
        self.log.borrow_mut().push(format!("cancel{}", self.n));
    }
}

const QUIET: Connect = Connect {
    inside: Vec::new(),
    handle: true,
};

const OPEN: WebSocketDriverEvent = WebSocketDriverEvent::Event(WebSocketEvent::Open);

fn close(code: u16) -> WebSocketDriverEvent {
    WebSocketDriverEvent::Event(WebSocketEvent::Close {
        code: Some(code),
        reason: None,
    })
}

fn text(text: &str) -> WebSocketDriverEvent {
    WebSocketDriverEvent::Event(WebSocketEvent::Text(text.to_owned()))
}

fn inside(events: Vec<WebSocketDriverEvent>) -> Connect {
    Connect {
        inside: events,
        handle: true,
    }
}

struct Host {
    _graph: Graph,
    command: State<WebSocketSessionCommand>,
    log: Log,
    callbacks: Rc<RefCell<Vec<Callback>>>,
    answers: Rc<RefCell<Vec<Answer>>>,
    delays: Rc<Delays>,
}

impl Host {
    fn send(&self, command: WebSocketSessionCommand) {
        self.command.set(command);
    }

    fn driver(&self, connection: usize, event: WebSocketDriverEvent) {
        let callback = self.callbacks.borrow()[connection - 1].clone();
        callback(event);
    }

    fn answer(&self, result: Result<WebSocketSendResult, GraphError>) {
        let answer = self.answers.borrow_mut().remove(0);
        answer(result);
    }

    fn wake(&self) {
        let waiting = self.delays.waiting.take();
        waiting.into_iter().for_each(|callback| callback());
    }

    fn take(&self) -> Vec<String> {
        self.log.borrow_mut().drain(..).collect()
    }
}

fn message(text: &str) -> WebSocketSessionCommand {
    WebSocketSessionCommand::Send(WebSocketSend::text(text))
}

fn watch<T: 'static>(node: &Node<T>, each: impl Fn(&T) + 'static) {
    let _ = node.subscribe(move |messages| {
        for message in messages {
            if let Message::Data(value) = message {
                each(value.downcast_ref::<T>().expect("the node's own type"));
            }
        }
    });
}

const RETRY: RetryPolicy = RetryPolicy {
    max_attempts: 3,
    backoff: BackoffPolicy::None,
};

/// A session with its notices and its driver's calls in one log. Starting, Retrying and error
/// notices are not logged; `acts` may name them.
fn host(
    connects: Vec<Connect>,
    sends: Sends,
    send_policy: WebSocketSessionSendPolicy,
    acts: Acts,
) -> Host {
    host_retrying(connects, sends, send_policy, acts, RETRY)
}

fn host_retrying(
    connects: Vec<Connect>,
    sends: Sends,
    send_policy: WebSocketSessionSendPolicy,
    acts: Acts,
    retry: RetryPolicy,
) -> Host {
    let log = Log::default();
    let callbacks = Rc::default();
    let answers = Rc::default();
    let delays = Rc::new(Delays {
        log: log.clone(),
        ..Delays::default()
    });
    let driver = Rc::new(Driver {
        log: log.clone(),
        connects: RefCell::new(connects.into()),
        sends,
        callbacks: Rc::clone(&callbacks),
        answers: Rc::clone(&answers),
    });
    let g = graph_opts(GraphOptions {
        environment: EnvironmentDrivers::new()
            .with_websocket(driver)
            .with_local_async(delays.clone()),
        ..GraphOptions::default()
    });
    let session = websocket_session_with_options(
        &g,
        WebSocketRequest::new("wss://example.invalid/"),
        WebSocketSessionOptions {
            name: Some("ws".to_owned()),
            retry,
            send_policy,
        },
    );
    let command = g
        .find("ws/command")
        .and_then(|node| node.as_state::<WebSocketSessionCommand>())
        .expect("the session's command state");
    let (act, acts) = (command.clone(), RefCell::new(acts));
    let acted = Rc::new(move |notice: &str| {
        let found = acts.borrow().iter().position(|(name, _)| *name == notice);
        let commands = found.map(|index| acts.borrow_mut().remove(index).1);
        for command in commands.into_iter().flatten() {
            act.set(command);
        }
    });
    let seen = log.clone();
    let heard = acted.clone();
    let noticed = Rc::new(move |notice: &str| {
        seen.borrow_mut().push(notice.to_owned());
        heard(notice);
    });
    let notice = noticed.clone();
    watch(&session.outbound, move |fact| {
        let (kind, seq) = match fact {
            WebSocketSessionOutbound::Queued { seq, .. } => ("queued", seq),
            WebSocketSessionOutbound::Sending { seq, .. } => ("sending", seq),
            WebSocketSessionOutbound::Sent { seq, .. } => ("sent", seq),
            WebSocketSessionOutbound::Canceled { seq, .. } => ("canceled", seq),
            WebSocketSessionOutbound::Rejected { seq, .. } => ("rejected", seq),
        };
        notice(&format!("{kind} {seq}"));
    });
    let notice = noticed.clone();
    watch(&session.inbound, move |message| {
        if let WebSocketSessionInbound::Text(text) = message {
            notice(&format!("got {text}"));
        }
    });
    let (notice, quiet) = (noticed, acted.clone());
    watch(&session.lifecycle, move |event| match event {
        WebSocketSessionLifecycle::Starting { attempt, .. } => {
            quiet(&format!("Starting {attempt}"))
        }
        WebSocketSessionLifecycle::Open { .. } => notice("Open"),
        WebSocketSessionLifecycle::Sent { .. } => notice("Sent"),
        WebSocketSessionLifecycle::Closed { .. } => notice("Closed"),
        WebSocketSessionLifecycle::Retrying { .. } => quiet("Retrying"),
        WebSocketSessionLifecycle::Exhausted { .. } => notice("Exhausted"),
        WebSocketSessionLifecycle::Closing { .. } => {}
    });
    watch(&session.errors, move |_| acted("error"));
    Host {
        _graph: g,
        command,
        log,
        callbacks,
        answers,
        delays,
    }
}

const CLOSE: WebSocketSessionCommand = WebSocketSessionCommand::Close {
    code: Some(1000),
    reason: None,
};

const BUFFER: WebSocketSessionSendPolicy = WebSocketSessionSendPolicy::Buffer { max_pending: 5 };
const REJECT: WebSocketSessionSendPolicy = WebSocketSessionSendPolicy::Reject;

#[test]
fn a_connection_that_opens_inside_connect_session_sends_its_queue() {
    let host = host(vec![inside(vec![OPEN])], Sends::Wait, BUFFER, vec![]);
    host.send(message("a"));
    host.send(WebSocketSessionCommand::Start);
    assert_eq!(
        host.take(),
        ["queued 0", "connect1", "send1", "Open", "sending 0"]
    );
}

#[test]
fn a_send_made_on_the_open_notice_goes_out_on_the_connection_that_opened() {
    for policy in [REJECT, BUFFER] {
        let acts = vec![("Open", vec![message("on open")])];
        let host = host(vec![QUIET, inside(vec![OPEN])], Sends::Wait, policy, acts);
        host.send(WebSocketSessionCommand::Start);
        host.driver(1, close(1006));
        assert_eq!(
            host.take(),
            [
                "connect1",
                "Closed",
                "connect2",
                "Open",
                "send2",
                "sending 0"
            ]
        );
    }
}

#[test]
fn messages_reported_before_the_handle_follow_the_open_notice() {
    let connect = inside(vec![OPEN, text("x"), text("y")]);
    let host = host(vec![connect], Sends::Wait, REJECT, vec![]);
    host.send(WebSocketSessionCommand::Start);
    host.driver(1, text("z"));
    assert_eq!(host.take(), ["connect1", "Open", "got x", "got y", "got z"]);
}

#[test]
fn a_connection_that_ends_before_its_handle_is_never_open() {
    let connect = inside(vec![OPEN, text("x"), close(1000)]);
    let acts = vec![("Open", vec![message("on open")])];
    let host = host(vec![connect], Sends::Wait, BUFFER, acts);
    host.send(message("a"));
    host.send(WebSocketSessionCommand::Start);
    assert_eq!(
        host.take(),
        [
            "queued 0",
            "connect1",
            "cancel1",
            "got x",
            "Closed",
            "canceled 0"
        ]
    );
}

#[test]
fn a_connection_that_ends_and_gives_no_handle_leaves_its_retry_alone() {
    let failed = Connect {
        inside: vec![WebSocketDriverEvent::Error(GraphError::from("refused"))],
        handle: false,
    };
    let host = host(vec![failed], Sends::Wait, REJECT, vec![]);
    host.send(WebSocketSessionCommand::Start);
    host.driver(2, OPEN);
    host.send(message("a"));
    assert_eq!(
        host.take(),
        ["connect1", "connect2", "Open", "send2", "sending 0"]
    );
}

#[test]
fn a_connection_that_ends_inside_a_send_runs_the_cancel_the_send_returns() {
    for sends in [Sends::Drop, Sends::DropThenAnswer] {
        let host = host(vec![], sends, REJECT, vec![]);
        host.send(WebSocketSessionCommand::Start);
        host.driver(1, OPEN);
        host.send(message("a"));
        assert_eq!(
            host.take(),
            [
                "connect1",
                "Open",
                "send1",
                "connect2",
                "cancelSend1",
                "sending 0",
                "canceled 0",
                "Closed"
            ]
        );
        host.send(CLOSE);
        assert_eq!(host.take(), ["close2", "Closed"]);
    }
}

#[test]
fn a_late_callback_of_a_closed_connection_is_not_the_next_ones() {
    let host = host(vec![], Sends::Wait, REJECT, vec![]);
    for command in [
        WebSocketSessionCommand::Start,
        CLOSE,
        WebSocketSessionCommand::Start,
    ] {
        host.send(command);
    }
    assert_eq!(host.take(), ["connect1", "close1", "Closed", "connect2"]);
    for event in [
        OPEN,
        text("late"),
        close(1006),
        WebSocketDriverEvent::Error(GraphError::from("late")),
        WebSocketDriverEvent::Complete,
    ] {
        host.driver(1, event);
    }
    assert_eq!(host.take(), [""; 0]);
    host.driver(2, OPEN);
    host.driver(2, text("x"));
    assert_eq!(host.take(), ["Open", "got x"]);
}

#[test]
fn a_send_canceled_in_its_sending_notice_is_not_made() {
    let acts = vec![("sending 0", vec![CLOSE])];
    let host = host(vec![], Sends::Wait, BUFFER, acts);
    host.send(message("a"));
    host.send(message("b"));
    host.send(WebSocketSessionCommand::Start);
    host.take();
    host.driver(1, OPEN);
    assert_eq!(
        host.take(),
        [
            "Open",
            "sending 0",
            "close1",
            "canceled 0",
            "Closed",
            "canceled 1"
        ]
    );
}

#[test]
fn a_queue_is_not_sent_on_the_connection_after_its_own() {
    let acts = vec![("sending 0", vec![CLOSE, WebSocketSessionCommand::Start])];
    let connects = vec![QUIET, inside(vec![OPEN])];
    let host = host(connects, Sends::Wait, BUFFER, acts);
    host.send(message("a"));
    host.send(message("b"));
    host.send(WebSocketSessionCommand::Start);
    host.take();
    host.driver(1, OPEN);
    assert_eq!(
        host.take(),
        [
            "Open",
            "sending 0",
            "close1",
            "connect2",
            "canceled 0",
            "Closed",
            "Open",
            "canceled 1"
        ]
    );
}

fn delayed() -> RetryPolicy {
    RetryPolicy::new(3, BackoffPolicy::Constant { delay_ms: 10 })
}

#[test]
fn a_close_made_in_a_notice_of_a_reconnect_stops_it() {
    for retry in [RETRY, delayed()] {
        for notice in ["Closed", "Retrying"] {
            let acts = vec![(notice, vec![CLOSE])];
            let host = host_retrying(vec![], Sends::Wait, REJECT, acts, retry.clone());
            host.send(WebSocketSessionCommand::Start);
            host.driver(1, close(1006));
            host.wake();
            assert_eq!(host.take(), ["connect1", "Closed", "Closed"], "{notice}");
        }
    }
    let acts = vec![("Starting 2", vec![CLOSE])];
    let host = host(vec![], Sends::Wait, REJECT, acts);
    host.send(WebSocketSessionCommand::Start);
    host.driver(1, close(1006));
    assert_eq!(host.take(), ["connect1", "Closed", "Closed"]);
}

#[test]
fn a_delay_that_fires_after_a_close_does_not_reconnect() {
    let host = host_retrying(vec![], Sends::Wait, REJECT, vec![], delayed());
    host.send(WebSocketSessionCommand::Start);
    host.driver(1, close(1006));
    host.send(CLOSE);
    host.wake();
    assert_eq!(
        host.take(),
        ["connect1", "Closed", "sleep", "cancelSleep", "Closed"]
    );
}

#[test]
fn a_start_made_in_a_notice_of_a_reconnect_connects_once() {
    for retry in [RETRY, delayed()] {
        let acts = vec![("Closed", vec![WebSocketSessionCommand::Start])];
        let host = host_retrying(vec![], Sends::Wait, REJECT, acts, retry);
        host.send(WebSocketSessionCommand::Start);
        host.driver(1, close(1006));
        host.wake();
        assert_eq!(host.take(), ["connect1", "Closed", "connect2"]);
        host.driver(2, OPEN);
        assert_eq!(host.take(), ["Open"]);
    }
    // While a reconnect waits, a start adds nothing to it.
    let acts = vec![("Retrying", vec![WebSocketSessionCommand::Start])];
    let host = host_retrying(vec![], Sends::Wait, REJECT, acts, delayed());
    host.send(WebSocketSessionCommand::Start);
    host.driver(1, close(1006));
    assert_eq!(host.take(), ["connect1", "Closed", "sleep"]);
    host.wake();
    assert_eq!(host.take(), ["connect2"]);
}

#[test]
fn what_is_sent_after_a_start_in_an_ending_notice_is_the_next_connections() {
    let again = || vec![WebSocketSessionCommand::Start, message("b")];
    let host_ending = |notice, end| {
        let retry = RetryPolicy::new(1, BackoffPolicy::None);
        let host = host_retrying(vec![], Sends::Wait, BUFFER, vec![(notice, again())], retry);
        host.send(message("a"));
        host.send(WebSocketSessionCommand::Start);
        host.take();
        host.driver(1, end);
        let ended = host.take();
        host.driver(2, OPEN);
        (ended, host.take())
    };
    let next = || ["Open", "sending 1", "send2"].map(str::to_owned).to_vec();
    let (ended, opened) = host_ending("Closed", close(1000));
    assert_eq!(ended, ["Closed", "connect2", "queued 1", "canceled 0"]);
    assert_eq!(opened, next());
    let failed = WebSocketDriverEvent::Error(GraphError::from("failed"));
    let (ended, opened) = host_ending("rejected 0", failed);
    assert_eq!(ended, ["cancel1", "rejected 0", "connect2", "queued 1"]);
    assert_eq!(opened, next());
}

#[test]
fn a_start_made_in_the_canceled_notice_of_a_send_is_the_sessions_only_connection() {
    for end in [close(1006), WebSocketDriverEvent::Complete] {
        let acts = vec![
            ("canceled 0", vec![WebSocketSessionCommand::Start]),
            ("Retrying", vec![message("no reconnect is under way")]),
        ];
        let host = host(vec![], Sends::Wait, REJECT, acts);
        host.send(WebSocketSessionCommand::Start);
        host.driver(1, OPEN);
        host.send(message("a"));
        host.take();
        host.driver(1, end);
        let mut ended = host.take();
        ended.retain(|entry| !entry.starts_with("cancel") || entry == "canceled 0");
        assert_eq!(ended, ["canceled 0", "connect2"]);
        host.driver(2, OPEN);
        assert_eq!(host.take(), ["Open"]);
    }
}

#[test]
fn what_is_queued_after_a_restart_in_the_open_notice_waits_for_its_own_open() {
    let again = vec![CLOSE, WebSocketSessionCommand::Start, message("a")];
    let host = host(vec![], Sends::Wait, BUFFER, vec![("Open", again)]);
    host.send(WebSocketSessionCommand::Start);
    host.driver(1, OPEN);
    assert_eq!(
        host.take(),
        ["connect1", "Open", "close1", "connect2", "Closed", "queued 0"]
    );
    host.driver(2, OPEN);
    assert_eq!(host.take(), ["Open", "sending 0", "send2"]);
}

#[test]
fn nothing_of_a_send_follows_a_close_made_in_the_notice_of_its_answer() {
    let cases: [(&str, Result<WebSocketSendResult, GraphError>); 2] = [
        ("sent 0", Ok(WebSocketSendResult { sent: true })),
        ("rejected 0", Err(GraphError::from("failed"))),
    ];
    for (notice, result) in cases {
        let acts = vec![(notice, vec![CLOSE]), ("error", vec![message("after")])];
        let host = host(vec![], Sends::Wait, BUFFER, acts);
        host.send(WebSocketSessionCommand::Start);
        host.driver(1, OPEN);
        host.send(message("a"));
        host.take();
        host.answer(result);
        assert_eq!(host.take(), [notice, "close1", "Closed"]);
    }
}

#[test]
fn a_close_may_be_made_in_the_error_notice_of_a_send() {
    let acts = vec![("error", vec![CLOSE])];
    let host = host(vec![], Sends::Wait, REJECT, acts);
    host.send(WebSocketSessionCommand::Start);
    host.driver(1, OPEN);
    host.send(message("a"));
    host.take();
    host.answer(Err(GraphError::from("failed")));
    assert_eq!(host.take(), ["rejected 0", "close1", "Closed"]);
}
