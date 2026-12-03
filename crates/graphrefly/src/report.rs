//! The host reporter (R-failure@3): a callback that receives failures with no caller
//! and no node to end, such as a sink that panics during a fanout. The kernel keeps
//! no failure history. Without a reporter such a failure is written to standard
//! error; with one, it goes to the reporter only.
//!
//! The reporter belongs to the graph, the concurrency domain (R-graph-domain@2): it
//! is the `report` option of [`crate::GraphOptions`], as the reference's
//! `createGraph({ report })` (graphrefly-rs:D6). Every node belongs to a graph,
//! so every failure has a graph whose option decides where it goes.
//!
//! A failure's text is the panic's message. Where an [`ErrorPayload`] is shown as text
//! (a bridge diagnostic, a sync collector's error), a JSON string is as it is, any
//! other JSON value its JSON text, and bytes `<n bytes>` (graphrefly-rs:D23); that text
//! is for the host only and never goes back into the graph.

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;

use crate::protocol::ErrorPayload;

/// One failure handed to the host reporter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostFailure {
    /// What failed, for example `"sink"`.
    pub source: String,
    /// The failure's message.
    pub error: String,
}

/// The host reporter callback.
pub type HostReporter = Rc<dyn Fn(&HostFailure)>;

/// Hands a failure to the domain's host reporter, or writes it to standard error when
/// the graph has none. A reporter that panics is ignored, so it cannot
/// break the wave it reports.
pub(crate) fn report(reporter: Option<&HostReporter>, source: &str, payload: &(dyn Any + Send)) {
    let failure = HostFailure {
        source: source.to_owned(),
        error: panic_message(payload),
    };
    match reporter {
        Some(reporter) => {
            let _ = catch_unwind(AssertUnwindSafe(|| reporter(&failure)));
        }
        None => eprintln!("graphrefly: {} failed: {}", failure.source, failure.error),
    }
}

pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "panicked".to_owned())
}

/// An ERROR payload as host-facing text (graphrefly-rs:D23): a JSON string as it is,
/// any other JSON value as its JSON text, bytes as `<n bytes>`. For reporting only.
pub(crate) fn error_text(payload: &ErrorPayload) -> String {
    match payload {
        ErrorPayload::Json(serde_json::Value::String(text)) => text.clone(),
        ErrorPayload::Json(value) => value.to_string(),
        ErrorPayload::Bytes(bytes) => format!("<{} bytes>", bytes.len()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // graphrefly-rs:D23: the reporter's text of an ERROR payload.
    #[test]
    fn an_error_payload_is_reported_as_its_text() {
        assert_eq!(error_text(&ErrorPayload::from("boom")), "boom");
        assert_eq!(
            error_text(&ErrorPayload::from(json!({ "code": 7 }))),
            r#"{"code":7}"#
        );
        assert_eq!(error_text(&ErrorPayload::from(json!(42))), "42");
        assert_eq!(error_text(&ErrorPayload::from(json!(null))), "null");
        assert_eq!(
            error_text(&ErrorPayload::from(vec![1u8, 2, 3])),
            "<3 bytes>"
        );
    }
}
