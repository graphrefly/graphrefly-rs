//! The pause, history, demand and restart modules (R-pause@2, R-history@1, R-demand@1,
//! R-restart@3), ported from the root reference modules; their Rust shapes are
//! graphrefly-rs:D17 (1)-(3), (7), (10) and (11).
//!
//! Each module places ordinary nodes in a [`Graph`], every one with its
//! recipe, so a graph built with them can be captured and restored (R-checkpoint@3):
//! [`default_restore_registry`](crate::default_restore_registry) holds the modules'
//! recipes, and a module's `*_of` function rebuilds its handle by name after a
//! restore. A control (locks, demand, restart request) is a plain state node the
//! module's node declares as a dependency; its value is JSON (`serde_json::Value`), so
//! the same handle works over a fresh graph and a restored one.
//!
//! Default names are `pausable`, `pullable`, `restartable` and `history`, made free in
//! the graph, with the roles `/locks`, `/demand`, `/restart` and `/inner`
//! (graphrefly-rs:D17 (2)).

pub mod demand;
pub mod history;
pub mod pause;
pub mod restart;

pub use demand::{pullable, pullable_of, Pullable, PullableOpts};
pub use history::{history, HistoryOpts};
pub use pause::{
    is_paused, pausable, pausable_of, pause_locks, Pausable, PausableOpts, PauseLocks,
};
pub use restart::{restartable, restartable_of, RestartRetry, Restartable, RestartableOpts};

use std::rc::Rc;

use serde_json::Value;

use crate::checkpoint::{GraphCheckpointJson, GraphRestoreResult};
use crate::ctx::DepTerminal;
use crate::graph::Graph;
use crate::node::Core;
use crate::protocol::{AnyValue, Message, Wave};

/// The terminal a dependency ended with, as a message to send on.
pub(crate) fn terminal_msg(t: &DepTerminal) -> Message<AnyValue> {
    match t {
        DepTerminal::Complete => Message::Complete,
        DepTerminal::Error(e) => Message::Error(e.clone()),
    }
}

/// One array of DATA, one message per value, in order.
pub(crate) fn data_of(values: &[AnyValue]) -> Wave<AnyValue> {
    values.iter().cloned().map(Message::Data).collect()
}

/// The terminal `core` has ended with, if any.
pub(crate) fn ended_of(core: &Core) -> Option<DepTerminal> {
    let k = core.try_kernel()?;
    let node = k.node(core.idx);
    let d = node.d.borrow();
    d.ended.as_ref().map(|m| match m {
        Message::Error(e) => DepTerminal::Error(e.clone()),
        _ => DepTerminal::Complete,
    })
}

/// The node `id` of `g`.
///
/// # Panics
///
/// Panics when `g` has no node `id`.
#[track_caller]
pub(crate) fn core_named(g: &Graph, id: &str, module: &str) -> Core {
    g.find(id)
        .unwrap_or_else(|| panic!("{module}: no node {id}"))
        .core()
}

/// Arrays of values as JSON, each value through the checkpoint's encoders.
pub(crate) fn arrays_json(
    arrays: &[Vec<AnyValue>],
    path: &str,
) -> GraphRestoreResult<GraphCheckpointJson> {
    arrays
        .iter()
        .enumerate()
        .map(|(i, array)| {
            array
                .iter()
                .enumerate()
                .map(|(j, v)| {
                    crate::checkpoint::value_json(v.as_ref(), &format!("{path}[{i}][{j}]"))
                })
                .collect::<GraphRestoreResult<Vec<_>>>()
                .map(Value::Array)
        })
        .collect::<GraphRestoreResult<Vec<_>>>()
        .map(Value::Array)
}

/// Arrays saved as JSON, read back with each value a `serde_json::Value` (a restored
/// graph's values are JSON, R-checkpoint@3); anything else reads as no arrays.
pub(crate) fn arrays_from_json(saved: &Value) -> Vec<Vec<AnyValue>> {
    saved
        .as_array()
        .map(|arrays| {
            arrays
                .iter()
                .map(|array| {
                    array
                        .as_array()
                        .map(|values| {
                            values
                                .iter()
                                .map(|v| Rc::new(v.clone()) as AnyValue)
                                .collect()
                        })
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// A recipe `{ ref, config }` as a node carries it (R-node).
pub(crate) fn recipe(ref_: &str, config: Value) -> Value {
    serde_json::json!({ "ref": ref_, "config": config })
}

#[cfg(test)]
pub(crate) mod test_support {
    //! A trace of what sinks receive, written as the reference's tests write it:
    //! `s <- p: [PENDING, DATA(1)]`.

    use std::cell::RefCell;
    use std::rc::Rc;

    use serde_json::Value;

    use crate::node::Node;
    use crate::protocol::{AnyValue, Message};

    /// A subscription's release.
    pub(crate) type Unsub = Box<dyn FnOnce()>;

    /// Every array the trace's sinks received, in order.
    #[derive(Clone, Default)]
    pub(crate) struct Trace(Rc<RefCell<Vec<String>>>);

    impl Trace {
        pub(crate) fn new() -> Self {
            Self::default()
        }

        /// Subscribes a sink called `sink` to `node`, named `id` in the trace.
        pub(crate) fn sub<T: 'static>(
            &self,
            sink: &str,
            id: &str,
            node: &Node<T>,
        ) -> Box<dyn FnOnce()> {
            let log = self.0.clone();
            let line = format!("{sink} <- {id}: ");
            node.subscribe(move |msgs: &[Message<AnyValue>]| {
                let shown: Vec<String> = msgs.iter().map(show_msg).collect();
                log.borrow_mut()
                    .push(format!("{line}[{}]", shown.join(", ")));
            })
        }

        /// What arrived while `body` ran.
        pub(crate) fn during(&self, body: impl FnOnce()) -> Vec<String> {
            let start = self.0.borrow().len();
            body();
            self.0.borrow()[start..].to_vec()
        }

        /// Every line so far.
        pub(crate) fn all(&self) -> Vec<String> {
            self.0.borrow().clone()
        }

        /// The DATA payloads one sink received, shown.
        pub(crate) fn data(&self, sink: &str) -> Vec<String> {
            let prefix = format!("{sink} <- ");
            self.0
                .borrow()
                .iter()
                .filter(|l| l.starts_with(&prefix))
                .flat_map(|l| {
                    l.split("DATA(")
                        .skip(1)
                        .map(|rest| {
                            let mut depth = 1;
                            let mut out = String::new();
                            for c in rest.chars() {
                                match c {
                                    '(' => depth += 1,
                                    ')' => {
                                        depth -= 1;
                                        if depth == 0 {
                                            break;
                                        }
                                    }
                                    _ => {}
                                }
                                out.push(c);
                            }
                            out
                        })
                        .collect::<Vec<_>>()
                })
                .collect()
        }
    }

    pub(crate) fn show_msg(m: &Message<AnyValue>) -> String {
        match m {
            Message::Start => "START".into(),
            Message::Pending => "PENDING".into(),
            Message::Data(v) => format!("DATA({})", show(v)),
            Message::Resolved => "RESOLVED".into(),
            Message::Invalidate => "INVALIDATE".into(),
            Message::Complete => "COMPLETE".into(),
            Message::Error(crate::protocol::ErrorPayload::Json(e)) => format!("ERROR({e})"),
            Message::Error(crate::protocol::ErrorPayload::Bytes(b)) => format!("ERROR({b:?})"),
        }
    }

    /// A payload as JSON, for the types the tests send.
    pub(crate) fn show(v: &AnyValue) -> String {
        if let Some(v) = v.downcast_ref::<i32>() {
            return v.to_string();
        }
        if let Some(v) = v.downcast_ref::<String>() {
            return format!("{v:?}");
        }
        if let Some(v) = v.downcast_ref::<&str>() {
            return format!("{v:?}");
        }
        if let Some(v) = v.downcast_ref::<Value>() {
            return v.to_string();
        }
        if let Some(v) = v.downcast_ref::<Vec<Vec<Vec<i32>>>>() {
            return serde_json::to_string(v).unwrap();
        }
        if let Some(v) = v.downcast_ref::<Vec<Vec<Vec<String>>>>() {
            return serde_json::to_string(v).unwrap();
        }
        if let Some(v) = v.downcast_ref::<Vec<Vec<Vec<Value>>>>() {
            return serde_json::to_string(v).unwrap();
        }
        "<?>".into()
    }
}
