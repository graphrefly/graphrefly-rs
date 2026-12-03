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
    /// Error end of the node's current instance. Its payload is a string
    /// (R-messages, graphrefly:D814, graphrefly-rs:D15 (6)).
    Error(Rc<str>),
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
    /// An ERROR whose payload is `error`'s message.
    pub fn error(error: impl std::fmt::Display) -> Self {
        Message::Error(Rc::from(error.to_string()))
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
}
