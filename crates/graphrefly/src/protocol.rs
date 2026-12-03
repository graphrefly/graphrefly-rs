//! Wave-protocol data types — the decision-locked, language-neutral core.
//!
//! These types are pinned by the spec and the D# log, so they are concrete Rust
//! representations of the current protocol surface.
//! Representation is per-language (D11: in-process tuple vs wire protobuf are
//! decoupled); the *semantics* below match `~/src/graphrefly/spec/rules.jsonl`.

use std::rc::Rc;

/// The erased in-process value type — the Rust analogue of TS's `unknown`
/// (value representation decision, per-language impl, see `CLEAN-SLATE.md`).
///
/// `Rc<dyn Any>` so one DATA payload fans out to N sinks + the node cache +
/// `prev_data` sharing a single allocation via refcount (single-thread D22 ⇒
/// `Rc`, not `Arc`; `dyn Any`, not `dyn Any + Send + Sync`). The substrate moves
/// values erased; the user fn downcasts. A typed `Node<T>` facade re-types the
/// boundary.
pub type AnyValue = Rc<dyn std::any::Any>;

/// The cross-language "top" error type — error is **unknown** (D31).
///
/// `Node<T>` carries a single value generic; the error channel is untyped to
/// avoid a type-combinatorial explosion. The cross-language analogue is
/// `Box<dyn Error>` / `Exception`. Single-thread (D22) ⇒ no `Send + Sync` bound.
pub type GraphError = Box<dyn std::error::Error + 'static>;

/// What an ERROR carries (R-messages, graphrefly:D814, graphrefly-rs:D23): a closed
/// type, JSON or bytes.
///
/// - `Json` is a diagnostic value: a string, number, record, array or JSON null. A
///   boolean is not a payload (graphrefly:D814 (2)): in node output it is an invalid
///   output array, so a panic and the node's ERROR; at a host write it is not
///   written and the write fails.
/// - `Bytes` is what an ERROR crosses a bridge as (R-bridge@2); the application
///   encodes it. A checkpoint refuses it, since its content is not JSON.
///
/// A panic gives `Json(String)` of its message for a `&str` or `String` payload and
/// `Json("")` otherwise. Payloads compare by this type's equality.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ErrorPayload {
    /// A JSON diagnostic value (any JSON value but a boolean).
    Json(serde_json::Value),
    /// Bytes, as an ERROR crosses a bridge (R-bridge@2).
    Bytes(Vec<u8>),
}

impl ErrorPayload {
    /// The payload of a thrown value: a boolean is no payload, so it gives the empty
    /// string, as a throw of one does (R-failure@5, graphrefly:D814 (3)). The library's
    /// async adapters send a job's `Err` through this, so a boolean cannot strand the
    /// node without a terminal.
    #[must_use]
    pub(crate) fn thrown(self) -> Self {
        match self {
            ErrorPayload::Json(serde_json::Value::Bool(_)) => ErrorPayload::Json("".into()),
            other => other,
        }
    }
}

impl ErrorPayload {
    /// The text of a `Json` string payload; `None` for any other payload.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            ErrorPayload::Json(serde_json::Value::String(s)) => Some(s),
            _ => None,
        }
    }

    /// Whether this payload is refused by graphrefly:D814 (2): a JSON boolean.
    pub(crate) fn is_boolean(&self) -> bool {
        matches!(self, ErrorPayload::Json(serde_json::Value::Bool(_)))
    }
}

impl From<&str> for ErrorPayload {
    fn from(text: &str) -> Self {
        ErrorPayload::Json(serde_json::Value::String(text.to_owned()))
    }
}

impl From<String> for ErrorPayload {
    fn from(text: String) -> Self {
        ErrorPayload::Json(serde_json::Value::String(text))
    }
}

impl From<serde_json::Value> for ErrorPayload {
    fn from(value: serde_json::Value) -> Self {
        ErrorPayload::Json(value)
    }
}

impl From<Vec<u8>> for ErrorPayload {
    fn from(bytes: Vec<u8>) -> Self {
        ErrorPayload::Bytes(bytes)
    }
}

/// One protocol message (R-messages). The type set is closed: START, PENDING,
/// DATA, RESOLVED, INVALIDATE, COMPLETE and ERROR (graphrefly:D797, active by
/// graphrefly:D798). Messages travel only downstream; there is no upward channel
/// and no control message: pausing, demand or restart is a write to a state node
/// the target declares as a dependency (R-no-imperative). TEARDOWN, PAUSE, RESUME
/// and PULL are not representable.
///
/// `Debug` is hand-written to print only the **kind tag** (not the payload), so
/// `Message<AnyValue>` — whose payload `Rc<dyn Any>` is not `Debug` — stays
/// assertable: tests compare array *shapes* like `["PENDING", "DATA"]`.
pub enum Message<T> {
    /// Subscribe handshake, followed by the node's snapshot (R-subscription).
    Start,
    /// Kernel-only first message of each settling array (R-wave).
    /// Node output containing PENDING is rejected.
    Pending,
    /// A real value. Absence of DATA is the SENTINEL (`None` per D16), represented
    /// at the node's per-dependency record, not as a message.
    Data(T),
    /// Settles a pending node that sent nothing (R-wave). Kernel-only: node output
    /// containing RESOLVED is rejected (graphrefly:D799).
    Resolved,
    /// Removes the retained value of a node that has one (R-invalidation).
    Invalidate,
    /// Clean end of the node's current instance (R-terminals).
    Complete,
    /// Error end of the node's current instance, carrying an [`ErrorPayload`]
    /// (R-messages, graphrefly:D814, graphrefly-rs:D23).
    Error(ErrorPayload),
}

impl<T: Clone> Clone for Message<T> {
    fn clone(&self) -> Self {
        match self {
            Message::Start => Message::Start,
            Message::Pending => Message::Pending,
            Message::Data(v) => Message::Data(v.clone()),
            Message::Resolved => Message::Resolved,
            Message::Invalidate => Message::Invalidate,
            Message::Complete => Message::Complete,
            Message::Error(e) => Message::Error(e.clone()),
        }
    }
}

impl<T> Message<T> {
    /// An ERROR carrying `payload`: text, a JSON value or bytes (graphrefly-rs:D23).
    pub fn error(payload: impl Into<ErrorPayload>) -> Self {
        Message::Error(payload.into())
    }

    /// Whether this message is COMPLETE or ERROR.
    #[inline]
    pub fn is_terminal(&self) -> bool {
        matches!(self, Message::Complete | Message::Error(_))
    }

    /// Whether only the kernel may send this message: START (R-subscription), PENDING
    /// and RESOLVED (R-wave).
    #[inline]
    pub fn is_kernel_only(&self) -> bool {
        matches!(self, Message::Start | Message::Pending | Message::Resolved)
    }
}

impl<T> std::fmt::Debug for Message<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Message::Start => "START",
            Message::Pending => "PENDING",
            Message::Data(_) => "DATA",
            Message::Resolved => "RESOLVED",
            Message::Invalidate => "INVALIDATE",
            Message::Complete => "COMPLETE",
            Message::Error(_) => "ERROR",
        })
    }
}

/// One array of messages delivered by one call (R-wave).
pub type Wave<T> = Vec<Message<T>>;

/// `values` as one array of DATA, in order, for a single `ctx.down`; an empty
/// array sends nothing.
pub(crate) fn data_wave<T: 'static>(values: impl IntoIterator<Item = T>) -> Wave<AnyValue> {
    values
        .into_iter()
        .map(|v| Message::Data(Rc::new(v) as AnyValue))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // R-subscription, R-wave: START, PENDING and RESOLVED are kernel-only.
    #[test]
    fn kernel_only_messages_are_pending_and_resolved() {
        assert!(Message::<i32>::Start.is_kernel_only());
        assert!(Message::<i32>::Pending.is_kernel_only());
        assert!(Message::<i32>::Resolved.is_kernel_only());
        assert!(!Message::Data(1).is_kernel_only());
        assert!(!Message::<i32>::Invalidate.is_kernel_only());
        assert!(!Message::<i32>::Complete.is_kernel_only());
    }

    // R-failure@5, graphrefly:D814 (3): a thrown boolean is no payload; it gives "".
    #[test]
    fn a_thrown_boolean_gives_the_empty_string() {
        assert_eq!(
            ErrorPayload::from(serde_json::json!(true)).thrown(),
            ErrorPayload::from("")
        );
        assert_eq!(
            ErrorPayload::from(serde_json::json!(0)).thrown(),
            ErrorPayload::from(serde_json::json!(0))
        );
        assert_eq!(
            ErrorPayload::from(serde_json::json!(false)).thrown(),
            ErrorPayload::from("")
        );
        assert_eq!(
            ErrorPayload::from(vec![1u8, 2]).thrown(),
            ErrorPayload::Bytes(vec![1, 2])
        );
    }
}
