//! Graph capture and restore (R-checkpoint@3, graphrefly:D802).
//!
//! [`Graph::checkpoint`] is taken only at a wave boundary and saves, for each node in
//! creation order, its declared dependencies, its current instance's recipe (a
//! registered factory reference and JSON configuration; a node whose instance has no
//! recipe is local-only), the values of its last array and its terminal; for a
//! computed node with a lifetime also its private state, what it received from each
//! dependency and its lifetime's dependencies when a ctx.rewire changed them. Every
//! saved value must be JSON. [`restore_graph`] builds a new graph with no subscribers,
//! each node after its declared dependencies, and runs no recipe function: each node
//! gets its saved state as a seed, and at its first activation its setup runs and its
//! function runs once only if a dependency no longer holds what it had received. The
//! layout is graphrefly-rs's own (graphrefly:D802), tagged
//! `graphrefly-rs/checkpoint@2`; it carries no version evidence, and a checkpoint
//! with any other tag, another package's included, is refused.
//!
//! Restored values and private state are `serde_json::Value`, whatever type the
//! saved graph used: the checkpoint carries JSON, not Rust types, and restore runs no
//! recipe that could decode it. Read a restored node as `serde_json::Value`
//! ([`crate::GraphNode::as_node::<serde_json::Value>()`](crate::GraphNode::as_node));
//! reading it as the original `T` gives `None`. A graph that is meant to round-trip
//! is therefore written over `serde_json::Value` (graphrefly-rs:D9).
//!
//! Checkpoint-owned storage integration is deliberately absent here: callers
//! load/decode checkpoint JSON outside the sync core, then pass the already-loaded
//! value to [`restore_graph`].

use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::rc::Rc;
use std::sync::{Arc, Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};

use crate::ctx::Ctx;
use crate::ctx::DepTerminal;
use crate::graph::{Graph, GraphNodeOpts, GraphOptions, RestoreFactoryMeta};
use crate::json::validate_strict_json_value;
use crate::node::NodeFn;
use crate::node::{Core, NodeSeed, Policy};
use crate::protocol::{AnyValue, ErrorPayload};

/// The tag of this package's checkpoint layout (R-checkpoint@3, graphrefly:D802):
/// each package defines its own layout, so the tag names the package. The layout:
/// each node's last-array values, terminal (an ERROR payload included), private state,
/// received inputs and lifetime dependencies; no status, lifecycle or version
/// evidence. A checkpoint with any other tag is refused.
pub const GRAPH_CHECKPOINT_VERSION: &str = "graphrefly-rs/checkpoint@2";

pub type GraphCheckpointJson = Value;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind")]
pub enum GraphCheckpointTerminal {
    #[serde(rename = "none")]
    None,
    #[serde(rename = "COMPLETE")]
    Complete,
    #[serde(rename = "ERROR")]
    Error { error: GraphCheckpointJson },
}

impl<'de> Deserialize<'de> for GraphCheckpointTerminal {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Empty struct variants reject payload fields; serde's unit variants ignore
        // them even with deny_unknown_fields on an internally tagged enum.
        #[derive(Deserialize)]
        #[serde(tag = "kind", deny_unknown_fields)]
        enum Terminal {
            #[serde(rename = "none")]
            None {},
            #[serde(rename = "COMPLETE")]
            Complete {},
            #[serde(rename = "ERROR")]
            Error { error: GraphCheckpointJson },
        }
        Ok(match Terminal::deserialize(deserializer)? {
            Terminal::None {} => Self::None,
            Terminal::Complete {} => Self::Complete,
            Terminal::Error { error } => Self::Error { error },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum GraphCheckpointFactory {
    #[serde(rename = "registry-ref")]
    RegistryRef {
        #[serde(rename = "ref")]
        ref_: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        config: Option<GraphCheckpointJson>,
    },
}

/// The kernel identity needed to admit lifetime data before invoking a recipe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GraphCheckpointNodeKind {
    State,
    Computed,
}

/// The node-owned policies captured independently of its recipe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphCheckpointPolicies {
    pub quiet: bool,
    pub complete: Policy,
    pub error: Policy,
    pub invalidate: Policy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// One node of a checkpoint (R-checkpoint@1).
pub struct GraphCheckpointNode {
    /// The node's id.
    pub id: String,
    /// Captured from the kernel, never inferred from recipe or diagnostic metadata.
    pub kind: GraphCheckpointNodeKind,
    /// The node's display name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The current instance's recipe, or local-only.
    pub factory: GraphCheckpointFactory,
    /// The actual node policies, restored independently of factory defaults.
    pub policies: GraphCheckpointPolicies,
    /// The declared dependencies.
    pub deps: Vec<String>,
    /// The current lifetime's dependencies, when a ctx.rewire changed them.
    #[serde(rename = "lifetimeDeps", skip_serializing_if = "Option::is_none")]
    pub lifetime_deps: Option<Vec<String>>,
    /// The values of the node's last array.
    pub values: Vec<GraphCheckpointJson>,
    /// The node's terminal, with an ERROR payload.
    pub terminal: GraphCheckpointTerminal,
    /// A computed node's private state; for a collection's delta node, the
    /// collection's backend (a collection is a node whose backend is its private
    /// state, graphrefly:D802).
    #[serde(rename = "privateState", deserialize_with = "required_private_state")]
    pub private_state: Option<GraphCheckpointJson>,
    /// What a computed node with a lifetime received from each current dependency.
    // Explicit null is cold; an absent field is a truncated/older checkpoint.
    #[serde(deserialize_with = "required_received")]
    pub received: Option<Vec<GraphCheckpointInput>>,
    /// The node's graph metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meta: Option<BTreeMap<String, GraphCheckpointJson>>,
}

fn required_private_state<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<GraphCheckpointJson>, D::Error> {
    Option::<GraphCheckpointJson>::deserialize(deserializer)
}

fn required_received<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<GraphCheckpointInput>>, D::Error> {
    Option::<Vec<GraphCheckpointInput>>::deserialize(deserializer)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// What a node received from one dependency: the values of the dependency's last
/// array and its terminal (R-checkpoint@1).
pub struct GraphCheckpointInput {
    /// The values of the dependency's last array.
    pub values: Vec<GraphCheckpointJson>,
    /// The dependency's terminal.
    pub terminal: GraphCheckpointTerminal,
    /// The dependency got a new instance and the node's function was not told yet
    /// (R-checkpoint@3): a restored node counts it as changed at its first run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replaced: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphCheckpointMount {
    pub at: String,
    pub checkpoint: GraphCheckpoint,
}

/// A graph snapshot whose dependency edges are derived from each node's `deps`.
/// Records with removed or unknown fields are refused, including mounted snapshots.
///
/// ```compile_fail
/// use graphrefly::GraphCheckpointEdge;
/// ```
///
/// ```compile_fail
/// use graphrefly::checkpoint::GraphCheckpointEdge;
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphCheckpoint {
    pub version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub nodes: Vec<GraphCheckpointNode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mounts: Option<Vec<GraphCheckpointMount>>,
}

#[derive(Clone)]
pub(crate) struct CheckpointEntry {
    pub id: String,
    pub name: Option<String>,
    pub meta: BTreeMap<String, String>,
    pub core: Core,
}

#[derive(Debug, Clone)]
pub struct GraphRestoreError(String);

impl GraphRestoreError {
    pub fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

impl fmt::Display for GraphRestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for GraphRestoreError {}

pub type GraphRestoreResult<T> = Result<T, GraphRestoreError>;
type RestoreResult<T> = GraphRestoreResult<T>;
type JsonDefinitionFn = dyn Fn(&GraphCheckpointJson) -> RestoreResult<GraphCheckpointJson>;
type BackendStateContributor = dyn Fn(&str) -> Result<GraphCheckpointJson, String>;
type CustomRestoreFn = dyn Fn(&Graph) -> RestoreResult<Core>;
type CheckpointJsonEncoder =
    dyn Fn(&dyn Any, &str) -> RestoreResult<GraphCheckpointJson> + Send + Sync;

static CHECKPOINT_JSON_ENCODERS: OnceLock<Mutex<HashMap<TypeId, Arc<CheckpointJsonEncoder>>>> =
    OnceLock::new();

#[derive(Default)]
struct CollectionCheckpoint {
    backend: Option<Rc<BackendStateContributor>>,
    helper: bool,
}

thread_local! {
    static BACKEND_STATE_CONTRIBUTORS: RefCell<HashMap<(usize, usize, u64), CollectionCheckpoint>> =
        RefCell::new(HashMap::new());
}

/// Register a host-owned strict-JSON checkpoint encoder for an opaque DATA type.
///
/// This keeps host-language values out of the Rust core while letting a binding
/// such as PyO3 make its own payload wrapper checkpointable under D90.
#[doc(hidden)]
pub fn register_checkpoint_json_encoder<T: 'static>(
    encoder: impl Fn(&T, &str) -> RestoreResult<GraphCheckpointJson> + Send + Sync + 'static,
) {
    let encoders = CHECKPOINT_JSON_ENCODERS.get_or_init(|| Mutex::new(HashMap::new()));
    encoders
        .lock()
        .expect("checkpoint JSON encoder registry poisoned")
        .insert(
            TypeId::of::<T>(),
            Arc::new(move |value, path| {
                let typed = value.downcast_ref::<T>().ok_or_else(|| {
                    GraphRestoreError::new(format!(
                        "checkpoint: value at {path} did not match registered checkpoint encoder type"
                    ))
                })?;
                encoder(typed, path)
            }),
        );
}

/// D160 collection-owned backend checkpoint contributor for graph checkpoint.
pub(crate) fn register_backend_state_contributor(
    core: &Core,
    contributor: Rc<BackendStateContributor>,
) {
    BACKEND_STATE_CONTRIBUTORS.with(|contributors| {
        contributors
            .borrow_mut()
            .entry(core.identity_key())
            .or_default()
            .backend = Some(contributor);
    });
}

pub(crate) fn register_collection_checkpoint_helper(core: &Core) {
    BACKEND_STATE_CONTRIBUTORS.with(|contributors| {
        contributors
            .borrow_mut()
            .entry(core.identity_key())
            .or_default()
            .helper = true;
    });
}

/// Forgets every registration of the graph at `graph`, its kernel's address, when the
/// graph is freed (graphrefly-rs:D17 (12)): its closures go, and a later graph at the
/// same address does not see them.
pub(crate) fn forget_graph_contributors(graph: usize) {
    BACKEND_STATE_CONTRIBUTORS.with(|contributors| {
        // A thread ending drops its graphs after its thread-locals; nothing is left then.
        if let Ok(mut contributors) = contributors.try_borrow_mut() {
            contributors.retain(|key, _| key.0 != graph);
        }
    });
}

pub(crate) fn unregister_backend_state_contributor_key(key: (usize, usize, u64)) {
    BACKEND_STATE_CONTRIBUTORS.with(|contributors| {
        contributors.borrow_mut().remove(&key);
    });
}

fn checkpoint_backend_state(core: &Core, path: &str) -> RestoreResult<Option<GraphCheckpointJson>> {
    let contributor = BACKEND_STATE_CONTRIBUTORS.with(|contributors| {
        contributors
            .borrow()
            .get(&core.identity_key())
            .and_then(|entry| entry.backend.clone())
    });
    contributor
        .map(|contributor| {
            let value = contributor(path).map_err(|err| {
                GraphRestoreError::new(format!("checkpoint: collection backend at {path}: {err}"))
            })?;
            validate_checkpoint_json(&value, path)?;
            Ok(value)
        })
        .transpose()
}

#[derive(Clone)]
pub struct GraphRestoreDefinition {
    pub ref_: String,
    f: Rc<JsonDefinitionFn>,
}

impl GraphRestoreDefinition {
    pub fn json(
        ref_: impl Into<String>,
        f: impl Fn(&GraphCheckpointJson) -> RestoreResult<GraphCheckpointJson> + 'static,
    ) -> Self {
        Self {
            ref_: ref_.into(),
            f: Rc::new(f),
        }
    }

    fn call(&self, value: &GraphCheckpointJson) -> RestoreResult<GraphCheckpointJson> {
        (self.f)(value)
    }
}

/// `GraphRestoreDescriptor` behavior contract.
pub trait GraphRestoreDescriptor {
    fn ref_(&self) -> &str;
    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition>;
}

#[derive(Clone)]
pub enum GraphRestoreEntry {
    Descriptor(Rc<dyn GraphRestoreDescriptor>),
    Definition(GraphRestoreDefinition),
}

impl GraphRestoreEntry {
    pub fn descriptor(d: impl GraphRestoreDescriptor + 'static) -> Self {
        Self::Descriptor(Rc::new(d))
    }

    pub fn definition(d: GraphRestoreDefinition) -> Self {
        Self::Definition(d)
    }
}

#[derive(Clone, Default)]
pub struct GraphRestoreRegistry {
    entries: BTreeMap<String, GraphRestoreEntry>,
}

impl GraphRestoreRegistry {
    pub fn try_new(entries: impl IntoIterator<Item = GraphRestoreEntry>) -> RestoreResult<Self> {
        let mut out = Self::default();
        for entry in entries {
            let key = match &entry {
                GraphRestoreEntry::Descriptor(d) => d.ref_().to_owned(),
                GraphRestoreEntry::Definition(d) => d.ref_.clone(),
            };
            if out.entries.insert(key.clone(), entry).is_some() {
                return Err(GraphRestoreError::new(format!(
                    "duplicate restore registry ref '{key}'"
                )));
            }
        }
        Ok(out)
    }

    pub fn new(entries: impl IntoIterator<Item = GraphRestoreEntry>) -> Self {
        Self::try_new(entries).expect("restore registry must not contain duplicate refs")
    }

    fn descriptor(&self, ref_: &str) -> Option<Rc<dyn GraphRestoreDescriptor>> {
        match self.entries.get(ref_) {
            Some(GraphRestoreEntry::Descriptor(d)) => Some(d.clone()),
            _ => None,
        }
    }

    fn definition(&self, ref_: &str) -> Option<GraphRestoreDefinition> {
        match self.entries.get(ref_) {
            Some(GraphRestoreEntry::Definition(d)) => Some(d.clone()),
            _ => None,
        }
    }
}

pub fn restore_registry(
    entries: impl IntoIterator<Item = GraphRestoreEntry>,
) -> GraphRestoreRegistry {
    GraphRestoreRegistry::new(entries)
}

pub fn default_restore_registry() -> GraphRestoreRegistry {
    GraphRestoreRegistry::new([
        GraphRestoreEntry::descriptor(StateRestoreDescriptor),
        GraphRestoreEntry::descriptor(MapJsonRestoreDescriptor),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("of")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("fromIter")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("empty")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("never")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("throwError")),
        // The timer sources: their recipe is `{ ms }` (graphrefly-rs:D25 (1)).
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("timer")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("fromTimer")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("interval")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("take")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("skip")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("first")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("last")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("distinctUntilChanged")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("pairwise")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("merge")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("valve")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("pause")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("withLatestFrom")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("zip")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("concat")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("race")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("sample")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("takeUntil")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("buffer")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("bufferCount")),
        // The time operators (O-debounce .. O-timeout): their recipe is `{ ms }`.
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("debounce")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("throttle")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("auditTime")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("delay")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("bufferTime")),
        GraphRestoreEntry::descriptor(OperatorRestoreDescriptor("timeout")),
        GraphRestoreEntry::descriptor(ReactiveListDeltaRestoreDescriptor),
        GraphRestoreEntry::descriptor(ReactiveListSnapshotRestoreDescriptor),
        GraphRestoreEntry::descriptor(ReactiveLogDeltaRestoreDescriptor),
        GraphRestoreEntry::descriptor(ReactiveLogSnapshotRestoreDescriptor),
        GraphRestoreEntry::descriptor(ReactiveMapDeltaRestoreDescriptor),
        GraphRestoreEntry::descriptor(ReactiveMapSnapshotRestoreDescriptor),
        GraphRestoreEntry::descriptor(ReactiveIndexDeltaRestoreDescriptor),
        GraphRestoreEntry::descriptor(ReactiveIndexSnapshotRestoreDescriptor),
        GraphRestoreEntry::descriptor(CollectionSnapshotRequestRestoreDescriptor(
            "reactiveList.snapshotRequest",
        )),
        GraphRestoreEntry::descriptor(CollectionSnapshotRequestRestoreDescriptor(
            "reactiveLog.snapshotRequest",
        )),
        GraphRestoreEntry::descriptor(CollectionSnapshotRequestRestoreDescriptor(
            "reactiveMap.snapshotRequest",
        )),
        GraphRestoreEntry::descriptor(CollectionSnapshotRequestRestoreDescriptor(
            "reactiveIndex.snapshotRequest",
        )),
        // The modules' recipes (R-pause@2, R-history@1, R-demand@1, R-restart@3).
        GraphRestoreEntry::descriptor(crate::modules::pause::PausableRestoreDescriptor),
        GraphRestoreEntry::descriptor(crate::modules::history::HistoryRestoreDescriptor),
        GraphRestoreEntry::descriptor(crate::modules::demand::HolderRestoreDescriptor),
        GraphRestoreEntry::descriptor(crate::modules::restart::OwnerRestoreDescriptor),
    ])
}

pub struct RestoreDefineCtx<'a> {
    pub id: &'a str,
    pub deps: &'a [String],
    pub config: Option<&'a GraphCheckpointJson>,
    pub checkpoint: &'a GraphCheckpointNode,
    /// The graph being restored, with the node's declared dependencies already built
    /// in it (R-checkpoint@3: a factory is given the graph being restored).
    pub graph: &'a Graph,
    registry: &'a GraphRestoreRegistry,
}

/// What [`RestoreDefineCtx::make`] gives for a registered reference: the function and
/// setup its factory builds (R-checkpoint@3, graphrefly-rs:D17 (10)).
pub struct RestoreMade {
    /// The function the reference builds.
    pub function: NodeFn,
    /// The setup the reference builds, if any.
    pub setup: Option<crate::lifetime::Setup>,
}

impl RestoreDefineCtx<'_> {
    pub fn resolve_definition(&self, ref_: &str) -> RestoreResult<GraphRestoreDefinition> {
        self.registry
            .definition(ref_)
            .ok_or_else(|| not_restorable(self.id, &format!("missing recipe {ref_}")))
    }

    /// Builds another registered recipe, for a recipe that takes one by reference
    /// (R-checkpoint@4, graphrefly-rs:D17 (10)), as the reference's registry call
    /// `registry[ref](config, { g, id, deps, make })` does: the descriptor registered
    /// under `ref_` defines the node `self.id` over its dependencies with `config`, and
    /// its function and setup are returned. A reference the registry lacks is refused as
    /// `missing recipe <ref>`; one that builds a state or a custom node gives no function
    /// and is refused.
    pub fn make(
        &self,
        ref_: &str,
        config: Option<&GraphCheckpointJson>,
    ) -> RestoreResult<RestoreMade> {
        let descriptor = self
            .registry
            .descriptor(ref_)
            .ok_or_else(|| not_restorable(self.id, &format!("missing recipe {ref_}")))?;
        // As the reference's make(ref, config): the made recipe gets the graph, the id,
        // the node's own dependencies and make.
        let definition = descriptor.define(RestoreDefineCtx {
            id: self.id,
            deps: self.deps,
            config,
            checkpoint: self.checkpoint,
            graph: self.graph,
            registry: self.registry,
        })?;
        match definition.kind {
            RestoreNodeKind::NodeJson(function) => Ok(RestoreMade {
                function,
                setup: definition.opts.node.setup,
            }),
            RestoreNodeKind::Derived(callback) => Ok(RestoreMade {
                function: Rc::new(move |ctx: &Ctx| crate::graph::run_derived(ctx, &*callback)),
                setup: None,
            }),
            RestoreNodeKind::StateJson | RestoreNodeKind::Custom(_) => Err(not_restorable(
                self.id,
                &format!("recipe {ref_} gives no function"),
            )),
        }
    }
}

pub enum RestoreNodeKind {
    StateJson,
    NodeJson(NodeFn),
    Custom(Rc<CustomRestoreFn>),
    /// A `derived` node: the registry gives the value-level callback, and restore
    /// builds the node with the same sugar and gate as [`crate::Graph::derived`]. A
    /// derived definition brings no setup, and its node has at least one dependency,
    /// each a distinct node.
    Derived(Rc<DerivedRestoreFn>),
}

/// The value-level callback a [`RestoreNodeKind::Derived`] definition gives.
pub type DerivedRestoreFn = dyn Fn(&crate::graph::Values<'_>) -> Option<GraphCheckpointJson>;

pub struct RestoreNodeDefinition {
    pub factory: String,
    pub kind: RestoreNodeKind,
    pub opts: GraphNodeOpts,
}

pub struct StateRestoreDescriptor;

impl GraphRestoreDescriptor for StateRestoreDescriptor {
    fn ref_(&self) -> &str {
        "state"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        // A state is built over no dependency (R-checkpoint@4, graphrefly:D836).
        if !ctx.deps.is_empty() {
            return Err(unbuilt_dependencies(ctx.id));
        }
        if ctx.config.is_some() {
            return Err(GraphRestoreError::new(
                "restore_graph: built-in state descriptor does not accept config",
            ));
        }
        Ok(RestoreNodeDefinition {
            factory: "state".to_owned(),
            kind: RestoreNodeKind::StateJson,
            opts: restored_opts(ctx.checkpoint)?,
        })
    }
}

/// A built-in operator or source, rebuilt over JSON values from its recipe config
/// (R-checkpoint@1): the operator supplies its function/setup; saved node policies win.
/// It refuses the dependencies building the operator refuses: a number of inputs it
/// does not take, or one given twice (O-common@2, graphrefly-rs:D31), with the reason
/// every package gives (graphrefly:D836, graphrefly-rs:D34).
pub struct OperatorRestoreDescriptor(pub &'static str);

impl OperatorRestoreDescriptor {
    fn operator(
        &self,
        ctx: &RestoreDefineCtx<'_>,
    ) -> RestoreResult<crate::operators::Operator<Value>> {
        let field = |name: &str| ctx.config.and_then(|config| config.get(name)).cloned();
        let count = |name: &str| {
            field(name)
                .and_then(|v| v.as_u64())
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(|| not_restorable(ctx.id, &format!("its recipe has no '{name}' count")))
        };
        // A time operator's `ms`, a positive integer (O-debounce .. O-timeout).
        let ms = || match count("ms")? {
            0 => Err(not_restorable(ctx.id, "its recipe's 'ms' is not positive")),
            ms => Ok(ms as u64),
        };
        Ok(match self.0 {
            "of" => crate::sources::of(
                field("value").ok_or_else(|| not_restorable(ctx.id, "its recipe has no value"))?,
            ),
            "fromIter" => crate::sources::from_iter(
                field("items")
                    .and_then(|v| v.as_array().cloned())
                    .ok_or_else(|| not_restorable(ctx.id, "its recipe has no items"))?,
            ),
            "empty" => crate::sources::empty(),
            "never" => crate::sources::never(),
            "throwError" => crate::sources::throw_error(
                field("error")
                    .filter(|v| !v.is_boolean())
                    .ok_or_else(|| not_restorable(ctx.id, "its recipe has no ERROR payload"))?,
            ),
            // Over JSON, as every restored node (graphrefly-rs:D9).
            "timer" | "fromTimer" => {
                crate::sources::timer_source_of(self.0, count("ms")? as u64, Value::from)
            }
            "interval" => crate::sources::interval_of(count("ms")? as u64, Value::from),
            "take" => crate::operators::take(count("n")?),
            "skip" => crate::operators::skip(count("n")?),
            // The built-in operators without a callback, and those given none
            // (O-common@2: a package supplies the recipes of its built-in operators).
            "first" if field("p") == Some(Value::Null) => crate::operators::first(None),
            "last" if field("p") == Some(Value::Null) => crate::operators::last(None),
            "distinctUntilChanged" if field("equal") == Some(Value::Null) => {
                crate::operators::distinct_until_changed(None)
            }
            "pairwise" => crate::operators::pairwise::<Value>().retype(),
            "merge" => crate::operators::merge(),
            "valve" => crate::operators::valve(),
            "pause" => crate::recover::pause(),
            "withLatestFrom" => crate::combinators::with_latest_from::<Value>().retype(),
            "zip" => crate::combinators::zip::<Value>().retype(),
            "concat" => {
                let sources = field("sources")
                    .and_then(|v| serde_json::from_value::<Vec<String>>(v).ok())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| not_restorable(ctx.id, "its recipe has no sources"))?;
                // Its inputs are the sources its recipe names: `concat_of` panics for
                // one named twice, and a restore refuses the node instead.
                if (1..sources.len()).any(|i| sources[..i].contains(&sources[i])) {
                    return Err(not_restorable(
                        ctx.id,
                        "concat: its inputs are distinct nodes",
                    ));
                }
                // It depends on its first source, as building it gives it (R-checkpoint@4,
                // graphrefly:D836); a saved position past it is in its private state.
                if ctx.deps != [sources[0].clone()] {
                    return Err(unbuilt_dependencies(ctx.id));
                }
                crate::combinators::concat_of(sources)
            }
            "race" => crate::combinators::race(),
            "sample" => crate::combinators::sample(),
            "takeUntil" => crate::combinators::take_until(),
            "buffer" => crate::combinators::buffer::<Value>().retype(),
            "bufferCount" => crate::combinators::buffer_count::<Value>(match count("n")? {
                0 => return Err(not_restorable(ctx.id, "its recipe's 'n' is not positive")),
                n => n,
            })
            .retype(),
            "first" | "last" | "distinctUntilChanged" => {
                return Err(not_restorable(
                    ctx.id,
                    "its recipe names a callback, which the built-in registry does not hold",
                ))
            }
            "debounce" => crate::time::debounce(ms()?),
            "throttle" => crate::time::throttle(ms()?),
            "auditTime" => crate::time::audit_time(ms()?),
            "delay" => crate::time::delay(ms()?),
            "timeout" => crate::time::timeout(ms()?),
            "bufferTime" => crate::time::buffer_time_restored(ms()?),
            other => {
                return Err(not_restorable(
                    ctx.id,
                    &format!("no built-in operator '{other}'"),
                ))
            }
        })
    }
}

impl GraphRestoreDescriptor for OperatorRestoreDescriptor {
    fn ref_(&self) -> &str {
        self.0
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        let op = self.operator(&ctx)?;
        // A restore builds the operator, so it refuses the inputs building it refuses
        // (O-common@2, graphrefly-rs:D31); only an edited checkpoint holds such a one.
        if op.refuses_inputs(ctx.deps, |a, b| a == b).is_some() {
            return Err(unbuilt_dependencies(ctx.id));
        }
        let mut opts = restored_opts(ctx.checkpoint)?;
        opts.node.setup = op.opts.setup.clone();
        Ok(RestoreNodeDefinition {
            factory: op.factory.to_owned(),
            kind: RestoreNodeKind::NodeJson(op.body.clone()),
            opts,
        })
    }
}

pub struct MapJsonRestoreDescriptor;

impl GraphRestoreDescriptor for MapJsonRestoreDescriptor {
    fn ref_(&self) -> &str {
        "map"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        // A map is built over one dependency (R-checkpoint@4, graphrefly:D836).
        if ctx.deps.len() != 1 {
            return Err(unbuilt_dependencies(ctx.id));
        }
        let config = ctx.config.and_then(Value::as_object).ok_or_else(|| {
            GraphRestoreError::new("restore_graph: 'map' descriptor requires object config")
        })?;
        let fn_ref = config.get("fn").and_then(Value::as_str).ok_or_else(|| {
            GraphRestoreError::new("restore_graph: 'map' config.fn must be a string definition ref")
        })?;
        let definition = ctx.resolve_definition(fn_ref)?;
        let body: NodeFn = Rc::new(move |ctx: &Ctx| {
            let mut emitted = Vec::new();
            for value in ctx.dep(0).values::<GraphCheckpointJson>() {
                match definition.call(value.as_ref()) {
                    Ok(out) => emitted.push(out),
                    Err(err) => panic!("{err}"),
                }
            }
            ctx.down(crate::protocol::data_wave(emitted));
        });
        Ok(RestoreNodeDefinition {
            factory: "map".to_owned(),
            kind: RestoreNodeKind::NodeJson(body),
            opts: restored_opts(ctx.checkpoint)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
struct CheckpointJsonOrd(GraphCheckpointJson);

impl Ord for CheckpointJsonOrd {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        let left = strict_canonical_json_bytes_for_ord(&self.0);
        let right = strict_canonical_json_bytes_for_ord(&other.0);
        left.cmp(&right)
    }
}

impl PartialOrd for CheckpointJsonOrd {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

fn strict_canonical_json_bytes_for_ord(value: &GraphCheckpointJson) -> Vec<u8> {
    crate::json::strict_canonical_json_bytes(value)
        .expect("CheckpointJsonOrd is constructed only after strict JSON validation")
}

fn collection_base_id(id: &str, suffix: &str, ref_: &str) -> RestoreResult<String> {
    let Some(base) = id.strip_suffix(suffix) else {
        return Err(GraphRestoreError::new(format!(
            "restore_graph: '{ref_}' node '{id}' must end with '{suffix}'"
        )));
    };
    Ok(base.to_owned())
}

fn reject_collection_config(config: Option<&GraphCheckpointJson>, ref_: &str) -> RestoreResult<()> {
    if config.is_some() {
        return Err(GraphRestoreError::new(format!(
            "restore_graph: '{ref_}' descriptor does not accept config"
        )));
    }
    Ok(())
}

fn collection_log_max_size_config(
    config: Option<&GraphCheckpointJson>,
    ref_: &str,
) -> RestoreResult<Option<usize>> {
    let Some(config) = config else {
        return Ok(None);
    };
    let GraphCheckpointJson::Object(config) = config else {
        return Err(GraphRestoreError::new(format!(
            "restore_graph: '{ref_}' descriptor requires object config"
        )));
    };
    if config.is_empty() {
        return Ok(None);
    }
    if config.len() != 1 || !config.contains_key("maxSize") {
        return Err(GraphRestoreError::new(format!(
            "restore_graph: '{ref_}' config only accepts maxSize"
        )));
    }
    let max_size = config
        .get("maxSize")
        .expect("checked")
        .as_u64()
        .ok_or_else(|| {
            GraphRestoreError::new(format!(
                "restore_graph: '{ref_}' config.maxSize must be a positive integer"
            ))
        })?;
    if max_size == 0 {
        return Err(GraphRestoreError::new(format!(
            "restore_graph: '{ref_}' config.maxSize must be a positive integer"
        )));
    }
    usize::try_from(max_size).map(Some).map_err(|_| {
        GraphRestoreError::new(format!(
            "restore_graph: '{ref_}' config.maxSize exceeds usize"
        ))
    })
}

fn backend_array(
    node: &GraphCheckpointNode,
    ref_: &str,
) -> RestoreResult<Vec<GraphCheckpointJson>> {
    let Some(GraphCheckpointJson::Array(items)) = &node.private_state else {
        return Err(GraphRestoreError::new(format!(
            "restore_graph: '{ref_}' node '{}' requires an array backend as its privateState",
            node.id
        )));
    };
    Ok(items.clone())
}

fn map_entries(
    node: &GraphCheckpointNode,
    ref_: &str,
) -> RestoreResult<Vec<(CheckpointJsonOrd, GraphCheckpointJson)>> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for (i, entry) in backend_array(node, ref_)?.into_iter().enumerate() {
        let GraphCheckpointJson::Array(pair) = entry else {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: {}.privateState[{i}] must be a [key,value] map entry",
                node.id
            )));
        };
        if pair.len() != 2 {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: {}.privateState[{i}] must be a [key,value] map entry",
                node.id
            )));
        }
        let key = CheckpointJsonOrd(pair[0].clone());
        if !seen.insert(key.clone()) {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: {}.privateState[{i}][0] duplicates an earlier map key",
                node.id
            )));
        }
        out.push((key, pair[1].clone()));
    }
    Ok(out)
}

fn index_rows(
    node: &GraphCheckpointNode,
    ref_: &str,
) -> RestoreResult<
    Vec<
        crate::data_structures::IndexRow<CheckpointJsonOrd, CheckpointJsonOrd, GraphCheckpointJson>,
    >,
> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for (i, row) in backend_array(node, ref_)?.into_iter().enumerate() {
        let GraphCheckpointJson::Object(obj) = row else {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: {}.privateState[{i}] must be an index row object",
                node.id
            )));
        };
        if obj.len() != 3
            || !obj.contains_key("primary")
            || !obj.contains_key("secondary")
            || !obj.contains_key("value")
        {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: {}.privateState[{i}] must contain primary, secondary, and value",
                node.id
            )));
        }
        let primary = CheckpointJsonOrd(obj.get("primary").expect("checked").clone());
        if !seen.insert(primary.clone()) {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: {}.privateState[{i}].primary duplicates an earlier index row",
                node.id
            )));
        }
        out.push(crate::data_structures::IndexRow {
            primary,
            secondary: CheckpointJsonOrd(obj.get("secondary").expect("checked").clone()),
            value: obj.get("value").expect("checked").clone(),
        });
    }
    Ok(out)
}

pub struct ReactiveListDeltaRestoreDescriptor;
pub struct ReactiveListSnapshotRestoreDescriptor;
pub struct ReactiveLogDeltaRestoreDescriptor;
pub struct ReactiveLogSnapshotRestoreDescriptor;
pub struct ReactiveMapDeltaRestoreDescriptor;
pub struct ReactiveMapSnapshotRestoreDescriptor;
pub struct ReactiveIndexDeltaRestoreDescriptor;
pub struct ReactiveIndexSnapshotRestoreDescriptor;

/// Restores a collection's snapshot request state, as the collection's delta planned it
/// (graphrefly-rs:D1 (1)).
struct CollectionSnapshotRequestRestoreDescriptor(&'static str);

impl GraphRestoreDescriptor for CollectionSnapshotRequestRestoreDescriptor {
    fn ref_(&self) -> &str {
        self.0
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        collection_member_definition(ctx, self.0, "/snapshotRequest")
    }
}

impl GraphRestoreDescriptor for ReactiveListDeltaRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveList.delta"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        let max_size = collection_log_max_size_config(ctx.config, self.ref_())?;
        collection_delta_definition(
            ctx,
            "reactiveList.delta",
            "/delta",
            true,
            move |graph: &Graph, base: String, node: &GraphCheckpointNode| {
                let state = backend_array(node, "reactiveList.delta")?;
                if max_size.is_some_and(|max_size| state.len() > max_size) {
                    return Err(not_restorable(
                        &node.id,
                        "its saved list exceeds its recipe's maxSize",
                    ));
                }
                let mut options = crate::data_structures::ReactiveListOptions::named(base);
                if let Some(max_size) = max_size {
                    options = options.max_size(max_size);
                }
                Ok(
                    crate::data_structures::ReactiveList::<GraphCheckpointJson>::restore(
                        graph, state, options,
                    ),
                )
            },
        )
    }
}

impl GraphRestoreDescriptor for ReactiveListSnapshotRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveList.snapshot"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        collection_member_definition(ctx, "reactiveList.snapshot", "/snapshot")
    }
}

impl GraphRestoreDescriptor for ReactiveLogDeltaRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveLog.delta"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        let max_size = collection_log_max_size_config(ctx.config, self.ref_())?;
        collection_delta_definition(
            ctx,
            "reactiveLog.delta",
            "/delta",
            true,
            move |graph: &Graph, base: String, node: &GraphCheckpointNode| {
                let state = backend_array(node, "reactiveLog.delta")?;
                if let Some(max_size) = max_size {
                    if state.len() > max_size {
                        return Err(GraphRestoreError::new(format!(
                        "restore_graph: 'reactiveLog.delta' node '{}' privateState backend exceeds config.maxSize",
                        node.id
                    )));
                    }
                }
                let mut options = crate::data_structures::ReactiveLogOptions::named(base);
                if let Some(max_size) = max_size {
                    options = options.max_size(max_size);
                }
                Ok(
                    crate::data_structures::ReactiveLog::<GraphCheckpointJson>::restore(
                        graph, state, options,
                    ),
                )
            },
        )
    }
}

impl GraphRestoreDescriptor for ReactiveLogSnapshotRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveLog.snapshot"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        collection_member_definition(ctx, "reactiveLog.snapshot", "/snapshot")
    }
}

impl GraphRestoreDescriptor for ReactiveMapDeltaRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveMap.delta"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        collection_delta_definition(
            ctx,
            "reactiveMap.delta",
            "/delta",
            false,
            |graph: &Graph, base: String, node: &GraphCheckpointNode| {
                Ok(crate::data_structures::ReactiveMap::<
                    CheckpointJsonOrd,
                    GraphCheckpointJson,
                >::restore(
                    graph,
                    map_entries(node, "reactiveMap.delta")?,
                    crate::data_structures::ReactiveMapOptions::named(base),
                ))
            },
        )
    }
}

impl GraphRestoreDescriptor for ReactiveMapSnapshotRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveMap.snapshot"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        collection_member_definition(ctx, "reactiveMap.snapshot", "/snapshot")
    }
}

impl GraphRestoreDescriptor for ReactiveIndexDeltaRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveIndex.delta"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        collection_delta_definition(
            ctx,
            "reactiveIndex.delta",
            "/delta",
            false,
            |graph: &Graph, base: String, node: &GraphCheckpointNode| {
                Ok(crate::data_structures::ReactiveIndex::<
                    CheckpointJsonOrd,
                    CheckpointJsonOrd,
                    GraphCheckpointJson,
                >::restore(
                    graph,
                    index_rows(node, "reactiveIndex.delta")?,
                    crate::data_structures::ReactiveIndexOptions::named(base),
                ))
            },
        )
    }
}

impl GraphRestoreDescriptor for ReactiveIndexSnapshotRestoreDescriptor {
    fn ref_(&self) -> &str {
        "reactiveIndex.snapshot"
    }

    fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
        collection_member_definition(ctx, "reactiveIndex.snapshot", "/snapshot")
    }
}

fn collection_delta_definition(
    ctx: RestoreDefineCtx<'_>,
    ref_: &'static str,
    suffix: &str,
    allow_config: bool,
    restore: impl Fn(&Graph, String, &GraphCheckpointNode) -> RestoreResult<Core> + 'static,
) -> RestoreResult<RestoreNodeDefinition> {
    // A collection's delta is built over no dependency (R-checkpoint@4, graphrefly:D836).
    if !ctx.deps.is_empty() {
        return Err(unbuilt_dependencies(ctx.id));
    }
    if !allow_config {
        reject_collection_config(ctx.config, ref_)?;
    }
    let base = collection_base_id(ctx.id, suffix, ref_)?;
    let checkpoint = ctx.checkpoint.clone();
    Ok(RestoreNodeDefinition {
        factory: ref_.to_owned(),
        kind: RestoreNodeKind::Custom(Rc::new(move |graph| {
            restore(graph, base.clone(), &checkpoint)
        })),
        opts: restored_opts(ctx.checkpoint)?,
    })
}

fn collection_member_definition(
    ctx: RestoreDefineCtx<'_>,
    ref_: &'static str,
    suffix: &str,
) -> RestoreResult<RestoreNodeDefinition> {
    reject_collection_config(ctx.config, ref_)?;
    let id = ctx.id.to_owned();
    let _base = collection_base_id(ctx.id, suffix, ref_)?;
    Ok(RestoreNodeDefinition {
        factory: ref_.to_owned(),
        kind: RestoreNodeKind::Custom(Rc::new(move |graph| {
            // The lookup builds it as its collection planned, unless a host's recipe has built it.
            if let Some(node) = graph.find(&id) {
                return Ok(node.core());
            }
            // Recorded with another collection's recipe, or over a node that is not built.
            let build = graph.planned_member(&id).ok_or_else(|| {
                GraphRestoreError::new(format!(
                    "restore_graph: '{ref_}' node '{id}' was not restored with its collection"
                ))
            })?;
            build(graph).ok_or_else(|| unbuilt_dependencies(&id))
        })),
        opts: restored_opts(ctx.checkpoint)?,
    })
}

#[derive(Clone)]
pub struct RestoreGraphOptions {
    pub registry: GraphRestoreRegistry,
    pub graph: GraphOptions,
}

impl RestoreGraphOptions {
    pub fn new(registry: GraphRestoreRegistry) -> Self {
        Self {
            registry,
            graph: GraphOptions::default(),
        }
    }
}

impl Graph {
    /// Captures the graph at a wave boundary (R-checkpoint@1); refused inside a wave or
    /// a batch body, and for values or private state that are not JSON.
    pub fn checkpoint(&self) -> RestoreResult<GraphCheckpoint> {
        checkpoint_graph(self)
    }
}

/// Builds a new graph from `checkpoint` (R-checkpoint@1). No recipe function runs;
/// each node gets its saved state as a seed. Restored values and private state are
/// `serde_json::Value`: a node saved as `State<i32>` reads back through
/// `as_node::<serde_json::Value>()`, and `as_state::<i32>()` gives no value (see the
/// module docs).
pub fn restore_graph(
    checkpoint: GraphCheckpoint,
    options: RestoreGraphOptions,
) -> RestoreResult<Graph> {
    let prepared = prepare_checkpoint(&checkpoint, &options.registry, "checkpoint")?;
    construct_prepared(&prepared, &options)
}

fn checkpoint_graph(graph: &Graph) -> RestoreResult<GraphCheckpoint> {
    // A checkpoint is taken only at a wave boundary (R-checkpoint@1).
    let domain = graph.domain();
    if crate::node::in_wave(&domain) {
        return Err(GraphRestoreError::new(
            "checkpoint: refused inside a wave (R-checkpoint)",
        ));
    }
    if crate::batch::collecting_batch(&domain) {
        return Err(GraphRestoreError::new(
            "checkpoint: refused inside a batch body (R-checkpoint)",
        ));
    }
    let mut entries = graph.checkpoint_entries();
    let mut i = 0;
    while i < entries.len() {
        let deps = entries[i].core.deps();
        for dep in deps {
            if entries.iter().any(|candidate| candidate.core.ptr_eq(&dep)) {
                continue;
            }
            entries.push(CheckpointEntry {
                id: graph.checkpoint_synthetic_id_for_core(&dep),
                name: None,
                meta: BTreeMap::new(),
                core: dep,
            });
        }
        i += 1;
    }
    // The topology in creation order (R-checkpoint@3): a dependency found through a
    // registered node takes its place among them.
    entries.sort_by_key(|entry| entry.core.idx);
    let mut nodes = Vec::with_capacity(entries.len());
    let id_of = |core: &Core, owner: &str| -> RestoreResult<String> {
        entries
            .iter()
            .find(|candidate| candidate.core.ptr_eq(core))
            .map(|candidate| candidate.id.clone())
            .ok_or_else(|| {
                GraphRestoreError::new(format!(
                    "checkpoint: node '{owner}' has an unregistered dep; local-only auto-discovery restore is not implemented"
                ))
            })
    };
    for entry in &entries {
        let runtime = entry.core.checkpoint_runtime();
        let dep_ids = runtime
            .declared
            .iter()
            .map(|dep| id_of(dep, &entry.id))
            .collect::<RestoreResult<Vec<_>>>()?;
        let lifetime_deps = runtime
            .lifetime_deps
            .as_ref()
            .map(|deps| {
                deps.iter()
                    .map(|dep| id_of(dep, &entry.id))
                    .collect::<RestoreResult<Vec<_>>>()
            })
            .transpose()?;
        let backend = checkpoint_backend_state(&entry.core, &format!("{}.privateState", entry.id))
            .map_err(|_| not_restorable(&entry.id, "its private state is not JSON"))?;
        let helper = is_non_authoritative_helper(&entry.core);
        let values = if helper {
            Vec::new()
        } else {
            values_to_json(&runtime.values, &format!("{}.values", entry.id))
                .map_err(|_| not_restorable(&entry.id, "its retained values are not JSON"))?
        };
        let private_state = match (backend, &runtime.private_state, helper) {
            (Some(backend), _, _) => Some(backend),
            (None, Some(state), false) => Some(
                any_to_json(state, &format!("{}.privateState", entry.id))
                    .map_err(|_| not_restorable(&entry.id, "its private state is not JSON"))?,
            ),
            _ => None,
        };
        let received = runtime
            .received
            .as_ref()
            .map(|inputs| {
                inputs
                    .iter()
                    .enumerate()
                    .map(|(i, input)| {
                        Ok(GraphCheckpointInput {
                            values: if helper {
                                Vec::new()
                            } else {
                                values_to_json(
                                    &input.values,
                                    &format!("{}.received[{i}]", entry.id),
                                )
                                .map_err(|_| {
                                    not_restorable(&entry.id, "its received values are not JSON")
                                })?
                            },
                            terminal: terminal_to_json(input.ended.as_ref(), &entry.id)?,
                            replaced: input.replaced,
                        })
                    })
                    .collect::<RestoreResult<Vec<_>>>()
            })
            .transpose()?
            // Restored and not run since: what it had received is its seed's note.
            .or_else(|| runtime.seed_note.as_ref().and_then(received_in_note));
        let (quiet, complete, error, invalidate) = entry.core.checkpoint_policies();
        let factory = checkpoint_factory(entry, runtime.is_state);
        let saved_node = GraphCheckpointNode {
            id: entry.id.clone(),
            kind: if runtime.is_state {
                GraphCheckpointNodeKind::State
            } else {
                GraphCheckpointNodeKind::Computed
            },
            name: entry.name.clone(),
            factory: factory
                .clone()
                .unwrap_or(GraphCheckpointFactory::RegistryRef {
                    ref_: String::new(),
                    config: None,
                }),
            policies: GraphCheckpointPolicies {
                quiet,
                complete,
                error,
                invalidate,
            },
            deps: dep_ids,
            lifetime_deps,
            values,
            terminal: terminal_to_json(runtime.ended.as_ref(), &entry.id)?,
            private_state,
            received,
            meta: if entry.meta.is_empty() {
                None
            } else {
                Some(
                    entry
                        .meta
                        .iter()
                        .map(|(k, v)| (k.clone(), GraphCheckpointJson::String(v.clone())))
                        .collect(),
                )
            },
        };
        validate_checkpoint_node_json(&saved_node)?;
        // A node that cannot be rebuilt is refused at capture, as this node's last
        // check (R-checkpoint@3, graphrefly:D812): what is not JSON is named first.
        if let Err(reason) = factory {
            return Err(not_restorable(&entry.id, &reason));
        }
        nodes.push(saved_node);
    }
    let mounts = graph
        .checkpoint_mounts()
        .into_iter()
        .map(|(at, child)| {
            Ok(GraphCheckpointMount {
                at,
                checkpoint: checkpoint_graph(&child)?,
            })
        })
        .collect::<RestoreResult<Vec<_>>>()?;
    Ok(GraphCheckpoint {
        version: GRAPH_CHECKPOINT_VERSION.to_owned(),
        name: crate::topology::name(graph).map(str::to_owned),
        nodes,
        mounts: if mounts.is_empty() {
            None
        } else {
            Some(mounts)
        },
    })
}

/// Nodes whose value a checkpoint does not record: collection helpers rebuilt from
/// their backend.
fn is_non_authoritative_helper(core: &Core) -> bool {
    BACKEND_STATE_CONTRIBUTORS.with(|contributors| {
        contributors
            .borrow()
            .get(&core.identity_key())
            .is_some_and(|entry| entry.helper)
    })
}

/// The node's current recipe (R-node): a state with none is rebuilt as a state; a
/// computed node with none is local-only, or gives its own reason when it was built as
/// not restorable (graphrefly-rs:D25 (4), D27); one whose recipe has no reference is
/// missing its recipe (R-checkpoint@3).
fn checkpoint_factory(
    entry: &CheckpointEntry,
    is_state: bool,
) -> Result<GraphCheckpointFactory, String> {
    match entry.core.recipe() {
        Some(recipe) => match RestoreFactoryMeta::from_recipe(&recipe) {
            Some(meta) if !meta.ref_.is_empty() => Ok(GraphCheckpointFactory::RegistryRef {
                ref_: meta.ref_,
                config: meta.config,
            }),
            // A recipe with no reference: its config is still checked first, since
            // what is not JSON is named before a missing recipe (R-checkpoint@3).
            _ => match recipe.get("config") {
                Some(config) if validate_checkpoint_json(config, "recipe.config").is_err() => {
                    Err("its recipe config is not JSON".to_owned())
                }
                _ => Err("missing recipe".to_owned()),
            },
        },
        None if entry.core.not_restorable().is_some() => {
            Err(entry.core.not_restorable().expect("a reason").to_owned())
        }
        None if is_state => Ok(GraphCheckpointFactory::RegistryRef {
            ref_: "state".to_owned(),
            config: None,
        }),
        None => Err("local-only, built or replaced without a recipe".to_owned()),
    }
}

/// The recipe key of a node a checkpoint does not carry, with its reason
/// (graphrefly-rs:D25 (4)).
/// `node`, marked as one a checkpoint does not carry, for `reason` (a live connection):
/// it has no recipe, so a graph that requires one has refused it when it was built,
/// and capture refuses it with `reason` (graphrefly-rs:D25 (4), D27).
pub(crate) fn not_restorable_node<T: 'static>(
    node: crate::node::Node<T>,
    reason: &'static str,
) -> crate::node::Node<T> {
    node.erased().set_not_restorable(reason);
    node
}

/// Whether a restore reads the node's lifetime records: a computed node that has not
/// ended (R-checkpoint@3). A state's or an ended node's other fields are not read.
fn has_lifetime_records(node: &GraphCheckpointNode) -> bool {
    node.kind == GraphCheckpointNodeKind::Computed
        && matches!(node.terminal, GraphCheckpointTerminal::None)
}

/// The refusal of a node that a checkpoint cannot carry or a restore cannot rebuild
/// (R-checkpoint@1): `not restorable: <id>: <reason>`, the same text in every package.
fn not_restorable(id: &str, reason: &str) -> GraphRestoreError {
    GraphRestoreError::new(format!("not restorable: {id}: {reason}"))
}

/// The reason a restore refuses a node over dependencies building it would not give it,
/// the same in every package (R-checkpoint@4, graphrefly:D836; the root's
/// `spec/fixtures/d797-rereview.v1.json`, `checkpointReasons.unbuiltDependencies`).
/// Building an operator over them says so in the builder's own words.
pub const UNBUILT_DEPENDENCIES: &str = "its dependencies are not those building it would give";

/// The refusal of the node `id` over dependencies building it would not give it.
pub fn unbuilt_dependencies(id: &str) -> GraphRestoreError {
    not_restorable(id, UNBUILT_DEPENDENCIES)
}

fn node_restore_error(id: &str, error: GraphRestoreError) -> GraphRestoreError {
    if error.0.starts_with("not restorable: ") {
        error
    } else {
        not_restorable(
            id,
            error.0.strip_prefix("restore_graph: ").unwrap_or(&error.0),
        )
    }
}

fn values_to_json(values: &[AnyValue], path: &str) -> RestoreResult<Vec<GraphCheckpointJson>> {
    values
        .iter()
        .enumerate()
        .map(|(i, v)| any_to_json(v, &format!("{path}[{i}]")))
        .collect()
}

/// A terminal as a checkpoint saves it: a JSON ERROR payload as it is; a bytes
/// payload is refused, as its content is not JSON (graphrefly-rs:D23).
fn terminal_to_json(
    ended: Option<&DepTerminal>,
    id: &str,
) -> RestoreResult<GraphCheckpointTerminal> {
    Ok(match ended {
        None => GraphCheckpointTerminal::None,
        Some(DepTerminal::Complete) => GraphCheckpointTerminal::Complete,
        Some(DepTerminal::Error(ErrorPayload::Json(error))) => GraphCheckpointTerminal::Error {
            error: error.clone(),
        },
        Some(DepTerminal::Error(ErrorPayload::Bytes(_))) => {
            return Err(not_restorable(id, "its ERROR payload is not JSON"))
        }
    })
}

fn terminal_from_json(terminal: &GraphCheckpointTerminal) -> Option<DepTerminal> {
    match terminal {
        GraphCheckpointTerminal::None => None,
        GraphCheckpointTerminal::Complete => Some(DepTerminal::Complete),
        GraphCheckpointTerminal::Error { error } => {
            Some(DepTerminal::Error(ErrorPayload::Json(error.clone())))
        }
    }
}

fn json_values(values: &[GraphCheckpointJson]) -> Vec<AnyValue> {
    values
        .iter()
        .map(|v| Rc::new(v.clone()) as AnyValue)
        .collect()
}

/// What a restored node had received, from its seed's note.
fn received_in_note(note: &AnyValue) -> Option<Vec<GraphCheckpointInput>> {
    let note = note.downcast_ref::<GraphCheckpointJson>()?;
    serde_json::from_value(note.clone()).ok()
}

/// A restored node's function (R-checkpoint@1): on the seeded instance's first run it
/// compares each dependency with what the node had received and runs `real` only on a
/// change, seeing only the changed dependencies (a dependency that only ended shows
/// only its end); a first run with no change sends nothing, so the node keeps its
/// saved value. Every other run is `real`.
fn restored_first_run(real: NodeFn) -> NodeFn {
    Rc::new(move |ctx: &Ctx| {
        let Some(received) = ctx.seed.as_ref().and_then(received_in_note) else {
            return real(ctx);
        };
        let mut changed = false;
        let shown = ctx
            .dep_records()
            .iter()
            .enumerate()
            .map(|(i, record)| {
                let saved = received.get(i);
                let current = record.wave_data.last().map_or(&[][..], Vec::as_slice);
                let values_same = saved.map_or(current.is_empty(), |saved| {
                    same_values(&json_values(&saved.values), current)
                });
                let ended_same = saved.map_or(record.terminal.is_none(), |saved| {
                    same_terminal(
                        terminal_from_json(&saved.terminal).as_ref(),
                        record.terminal.as_ref(),
                    )
                });
                // A dependency saved as replaced is a new input the function has not
                // been told of: it counts as changed, and the function is told
                // (R-checkpoint@3).
                let replaced = saved.is_some_and(|saved| saved.replaced);
                changed |= replaced || !(values_same && ended_same);
                let mut shown = record.clone();
                shown.replaced = replaced;
                if values_same {
                    shown.wave_data.clear();
                    if ended_same {
                        shown.terminal = None;
                        shown.prev_data = shown.latest.clone();
                    }
                }
                shown
            })
            .collect();
        if changed {
            real(&ctx.with_dep_records(shown));
        }
    })
}

fn same_terminal(a: Option<&DepTerminal>, b: Option<&DepTerminal>) -> bool {
    match (a, b) {
        (None, None) | (Some(DepTerminal::Complete), Some(DepTerminal::Complete)) => true,
        (Some(DepTerminal::Error(x)), Some(DepTerminal::Error(y))) => x == y,
        _ => false,
    }
}

/// Whether two value lists hold the same JSON.
fn same_values(a: &[AnyValue], b: &[AnyValue]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            Rc::ptr_eq(x, y)
                || matches!(
                    (any_to_json(x, "compare"), any_to_json(y, "compare")),
                    (Ok(x), Ok(y)) if x == y
                )
        })
}

/// `value` as checkpoint JSON, if it is one of the types a checkpoint carries; an
/// operator's recipe config is only made from such a value.
pub(crate) fn json_of<T: 'static>(value: &T) -> Option<GraphCheckpointJson> {
    dyn_to_json(value, "recipe").ok()
}

/// `value` as checkpoint JSON, through the registered encoders and the built-in
/// types: the modules' encoders of their private state use it for each held value.
pub(crate) fn value_json(value: &dyn Any, path: &str) -> RestoreResult<GraphCheckpointJson> {
    dyn_to_json(value, path)
}

fn any_to_json(value: &AnyValue, path: &str) -> RestoreResult<GraphCheckpointJson> {
    dyn_to_json(value.as_ref(), path)
}

fn dyn_to_json(value: &dyn std::any::Any, path: &str) -> RestoreResult<GraphCheckpointJson> {
    let encoder = CHECKPOINT_JSON_ENCODERS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .map_err(|_| GraphRestoreError::new("checkpoint JSON encoder registry poisoned"))?
        .get(&value.type_id())
        .cloned();
    if let Some(encoder) = encoder {
        let out = encoder(value, path)?;
        validate_checkpoint_json(&out, path)?;
        return Ok(out);
    }
    // A restored map's or index's keys are their JSON, with an order.
    if let Some(v) = value
        .downcast_ref::<GraphCheckpointJson>()
        .or_else(|| Some(&value.downcast_ref::<CheckpointJsonOrd>()?.0))
    {
        validate_checkpoint_json(v, path)?;
        return Ok(v.clone());
    }
    // An ERROR payload held as a value (e.g. a bundle's errors node) is JSON when it is
    // Json (graphrefly-rs:D23).
    if let Some(crate::protocol::ErrorPayload::Json(v)) =
        value.downcast_ref::<crate::protocol::ErrorPayload>()
    {
        validate_checkpoint_json(v, path)?;
        return Ok(v.clone());
    }
    if let Some(v) = value.downcast_ref::<String>() {
        return Ok(Value::String(v.clone()));
    }
    if let Some(v) = value.downcast_ref::<bool>() {
        return Ok(Value::Bool(*v));
    }
    if let Some(v) = value.downcast_ref::<i32>() {
        return Ok(Value::Number(Number::from(*v)));
    }
    if let Some(v) = value.downcast_ref::<i64>() {
        return Ok(Value::Number(Number::from(*v)));
    }
    if let Some(v) = value.downcast_ref::<u32>() {
        return Ok(Value::Number(Number::from(*v)));
    }
    if let Some(v) = value.downcast_ref::<u64>() {
        return Ok(Value::Number(Number::from(*v)));
    }
    if let Some(v) = value.downcast_ref::<usize>() {
        return Ok(Value::Number(Number::from(*v as u64)));
    }
    if let Some(v) = value.downcast_ref::<f64>() {
        if let Some(n) = Number::from_f64(*v) {
            let out = Value::Number(n);
            validate_checkpoint_json(&out, path)?;
            return Ok(out);
        }
    }
    Err(GraphRestoreError::new(format!(
        "checkpoint: value at {path} is not strict JSON compatible"
    )))
}

fn validate_checkpoint_json(value: &GraphCheckpointJson, path: &str) -> RestoreResult<()> {
    validate_strict_json_value(value, path)
        .map_err(|err| GraphRestoreError::new(format!("checkpoint: {err}")))
}

pub fn restored_opts(node: &GraphCheckpointNode) -> RestoreResult<GraphNodeOpts> {
    let meta = node
        .meta
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(|(k, v)| {
            let value = v.as_str().ok_or_else(|| {
                GraphRestoreError::new(format!(
                    "restore_graph: node '{}' meta field '{}' must be a string in Rust",
                    node.id, k
                ))
            })?;
            Ok((k, value.to_owned()))
        })
        .collect::<RestoreResult<BTreeMap<_, _>>>()?;
    let restore = match &node.factory {
        GraphCheckpointFactory::RegistryRef { ref_, config } => Some(RestoreFactoryMeta {
            ref_: ref_.clone(),
            config: config.clone(),
        }),
    };
    Ok(GraphNodeOpts {
        name: node.name.clone(),
        meta,
        restore,
        ..GraphNodeOpts::default()
    })
}

struct PreparedNode {
    checkpoint: GraphCheckpointNode,
    descriptor: Rc<dyn GraphRestoreDescriptor>,
    deps: Vec<String>,
}

struct PreparedCheckpoint {
    checkpoint: GraphCheckpoint,
    nodes: BTreeMap<String, PreparedNode>,
    mounts: Vec<(String, PreparedCheckpoint)>,
}

fn prepare_checkpoint(
    checkpoint: &GraphCheckpoint,
    registry: &GraphRestoreRegistry,
    path: &str,
) -> RestoreResult<PreparedCheckpoint> {
    if checkpoint.version != GRAPH_CHECKPOINT_VERSION {
        return Err(GraphRestoreError::new(format!(
            "restore_graph: unsupported checkpoint version at {path}"
        )));
    }
    let mut nodes = BTreeMap::new();
    for node in &checkpoint.nodes {
        if let Some(error) = crate::graph::local_name_error(&node.id).or_else(|| {
            node.name
                .as_deref()
                .and_then(crate::graph::local_name_error)
        }) {
            return Err(GraphRestoreError::new(error));
        }
        if nodes.contains_key(&node.id) {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: duplicate node id '{}'",
                node.id
            )));
        }
        let descriptor = match &node.factory {
            GraphCheckpointFactory::RegistryRef { ref_, .. } if ref_.is_empty() => {
                return Err(not_restorable(&node.id, "missing recipe"));
            }
            GraphCheckpointFactory::RegistryRef { ref_, .. } => registry
                .descriptor(ref_)
                .ok_or_else(|| not_restorable(&node.id, &format!("missing recipe {ref_}")))?,
        };
        validate_checkpoint_node_json(node).map_err(|error| node_restore_error(&node.id, error))?;
        // Only a computed node that has not ended has lifetime records; a restore reads
        // nothing else of a state's or an ended node's record (R-checkpoint@3).
        let has_lifetime = node.kind == GraphCheckpointNodeKind::Computed
            && matches!(node.terminal, GraphCheckpointTerminal::None);
        if let (true, Some(received)) = (has_lifetime, &node.received) {
            let current = node.lifetime_deps.as_ref().unwrap_or(&node.deps);
            if received.len() != current.len() {
                return Err(not_restorable(&node.id, "missing received records"));
            }
        }
        // A state is built over no dependency (R-checkpoint@4, graphrefly:D836).
        if node.kind == GraphCheckpointNodeKind::State && !node.deps.is_empty() {
            return Err(unbuilt_dependencies(&node.id));
        }
        nodes.insert(
            node.id.clone(),
            PreparedNode {
                checkpoint: node.clone(),
                descriptor,
                deps: node.deps.clone(),
            },
        );
    }
    for node in nodes.values() {
        for dep in &node.deps {
            if !nodes.contains_key(dep) {
                return Err(not_restorable(
                    &node.checkpoint.id,
                    &format!("missing dep '{dep}'"),
                ));
            }
        }
    }
    // A lifetime may hold a dependency more than once (R-request-order@5, graphrefly:D821).
    for node in nodes
        .values()
        .filter(|n| has_lifetime_records(&n.checkpoint))
    {
        for dep in node.checkpoint.lifetime_deps.iter().flatten() {
            if !nodes.contains_key(dep) {
                return Err(not_restorable(
                    &node.checkpoint.id,
                    &format!("lifetime dependency '{dep}' is missing"),
                ));
            }
        }
    }
    for item in nodes.values() {
        let node = &item.checkpoint;
        // Admission must finish for the complete tree before any descriptor runs.
        let saved_lifetime = node.private_state.is_some()
            || node.lifetime_deps.is_some()
            || (matches!(node.terminal, GraphCheckpointTerminal::None) && !node.values.is_empty());
        if has_lifetime_records(node) && saved_lifetime && node.received.is_none() {
            return Err(not_restorable(&node.id, "missing received records"));
        }
    }
    // R-request-order: acyclicity covers declared and current lifetime edges together.
    dependencies_first(
        nodes.keys().map(String::as_str),
        |id| {
            let item = &nodes[id];
            let lifetime = has_lifetime_records(&item.checkpoint)
                .then_some(&item.checkpoint.lifetime_deps)
                .and_then(Option::as_ref);
            item.deps
                .iter()
                .chain(lifetime.into_iter().flatten())
                .map(String::as_str)
                .collect()
        },
        |_| Ok(()),
    )?;
    let mut mount_paths = BTreeSet::new();
    let mut mounts = Vec::new();
    for mount in checkpoint.mounts.clone().unwrap_or_default() {
        if let Some(error) = crate::graph::local_name_error(&mount.at) {
            return Err(GraphRestoreError::new(error));
        }
        if mount.at.is_empty() {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: mount path at {path}.mounts[] must not be empty"
            )));
        }
        if !mount_paths.insert(mount.at.clone()) {
            return Err(GraphRestoreError::new(format!(
                "restore_graph: duplicate mount path '{}'",
                mount.at
            )));
        }
        mounts.push((
            mount.at.clone(),
            prepare_checkpoint(
                &mount.checkpoint,
                registry,
                &format!("{path}.mounts.{}", mount.at),
            )?,
        ));
    }
    Ok(PreparedCheckpoint {
        checkpoint: checkpoint.clone(),
        nodes,
        mounts,
    })
}

/// Visits each id after what it depends on, otherwise in the order given. On an explicit
/// stack, so the call stack does not bound a chain's length.
fn dependencies_first<'a>(
    ids: impl Iterator<Item = &'a str>,
    dependencies: impl Fn(&'a str) -> Vec<&'a str>,
    mut visit: impl FnMut(&'a str) -> RestoreResult<()>,
) -> RestoreResult<()> {
    let mut visiting = HashSet::new();
    let mut done = HashSet::new();
    let mut stack: Vec<(&str, std::vec::IntoIter<&str>)> = Vec::new();
    for root in ids {
        let mut next = Some(root);
        loop {
            if let Some(id) = next.take().filter(|id| !done.contains(id)) {
                if !visiting.insert(id) {
                    return Err(not_restorable(id, "dependency cycle"));
                }
                stack.push((id, dependencies(id).into_iter()));
            }
            let Some((id, rest)) = stack.last_mut() else {
                break;
            };
            next = rest.next();
            if next.is_none() {
                let id = *id;
                visit(id)?;
                stack.pop();
                visiting.remove(id);
                done.insert(id);
            }
        }
    }
    Ok(())
}

fn validate_checkpoint_node_json(node: &GraphCheckpointNode) -> RestoreResult<()> {
    if let GraphCheckpointFactory::RegistryRef {
        config: Some(config),
        ..
    } = &node.factory
    {
        validate_checkpoint_json(config, &format!("{}.factory.config", node.id))
            .map_err(|_| not_restorable(&node.id, "its recipe config is not JSON"))?;
    }
    for (i, value) in node.values.iter().enumerate() {
        validate_checkpoint_json(value, &format!("{}.values[{i}]", node.id))
            .map_err(|_| not_restorable(&node.id, "its retained values are not JSON"))?;
    }
    if let Some(state) = &node.private_state {
        validate_checkpoint_json(state, &format!("{}.privateState", node.id))
            .map_err(|_| not_restorable(&node.id, "its private state is not JSON"))?;
    }
    for (i, input) in node.received.iter().flatten().enumerate() {
        for value in &input.values {
            validate_checkpoint_json(value, &format!("{}.received[{i}]", node.id))
                .map_err(|_| not_restorable(&node.id, "its received values are not JSON"))?;
        }
        validate_checkpoint_terminal(
            &input.terminal,
            &node.id,
            &format!("{}.received[{i}].terminal.error", node.id),
        )?;
    }
    validate_checkpoint_terminal(
        &node.terminal,
        &node.id,
        &format!("{}.terminal.error", node.id),
    )?;
    if let Some(meta) = &node.meta {
        for (key, value) in meta {
            validate_checkpoint_json(value, &format!("{}.meta.{key}", node.id))?;
        }
    }
    Ok(())
}

fn validate_checkpoint_terminal(
    terminal: &GraphCheckpointTerminal,
    id: &str,
    path: &str,
) -> RestoreResult<()> {
    if let GraphCheckpointTerminal::Error { error } = terminal {
        validate_checkpoint_json(error, path)
            .map_err(|_| not_restorable(id, "its ERROR payload is not JSON"))?;
        if error.is_boolean() {
            return Err(not_restorable(id, "ERROR payload must not be boolean"));
        }
    }
    Ok(())
}

fn construct_prepared(
    prepared: &PreparedCheckpoint,
    options: &RestoreGraphOptions,
) -> RestoreResult<Graph> {
    let mut opts = options.graph.clone();
    opts.name = prepared.checkpoint.name.clone();
    let graph = crate::graph::graph_opts(opts);
    // No recipe function runs: each node gets its saved policies and state as a seed
    // when it is made (graphrefly-rs:D15 (5)).
    for item in prepared.nodes.values() {
        let node = &item.checkpoint;
        let seeded = node.kind != GraphCheckpointNodeKind::State
            && matches!(node.terminal, GraphCheckpointTerminal::None)
            && node.received.is_some();
        let policies = node.policies;
        // A state's or an ended node's record gives only its values and terminal.
        let lifetime = has_lifetime_records(node);
        graph.plan_restore(
            node.id.clone(),
            crate::graph::RestorePlan {
                ref_: {
                    let GraphCheckpointFactory::RegistryRef { ref_, .. } = &node.factory;
                    ref_.clone()
                },
                policies: (
                    policies.quiet,
                    policies.complete,
                    policies.error,
                    policies.invalidate,
                ),
                seed: Some(NodeSeed {
                    values: json_values(&node.values),
                    ended: terminal_from_json(&node.terminal),
                    private_state: node
                        .private_state
                        .as_ref()
                        .filter(|_| lifetime)
                        .map(|state| Rc::new(state.clone()) as AnyValue),
                    lifetime_deps: node.lifetime_deps.clone().filter(|_| lifetime),
                    // The note holds what the node had received (R-checkpoint@1).
                    note: node.received.as_ref().filter(|_| lifetime).map(|inputs| {
                        Rc::new(
                            serde_json::to_value(inputs)
                                .expect("admitted JSON received records serialize infallibly"),
                        ) as AnyValue
                    }),
                }),
                wrap: seeded
                    .then(|| Box::new(restored_first_run) as Box<dyn FnOnce(NodeFn) -> NodeFn>),
            },
        );
    }
    plan_requests(prepared, &graph);
    let mut built = BTreeMap::<String, Core>::new();
    // Each node after its declared dependencies, and otherwise in checkpoint order.
    dependencies_first(
        prepared
            .checkpoint
            .nodes
            .iter()
            .map(|node| node.id.as_str()),
        |id| prepared.nodes[id].deps.iter().map(String::as_str).collect(),
        |id| build_node(id, prepared, &options.registry, &graph, &mut built),
    )?;
    graph.forget_members();
    for (at, child) in &prepared.mounts {
        graph.mount_restored(construct_prepared(child, options)?, at.clone());
    }
    Ok(graph)
}

/// Plans each collection's request, which another node may need before the collection is built;
/// none where the checkpoint has no such collection.
fn plan_requests(prepared: &PreparedCheckpoint, graph: &Graph) {
    let recorded = |id: &str, recipe: &str| {
        prepared.nodes.get(id).is_some_and(|item| {
            let GraphCheckpointFactory::RegistryRef { ref_, .. } = &item.checkpoint.factory;
            ref_ == recipe
        })
    };
    for id in prepared.nodes.keys() {
        let Some(base) = id.strip_suffix("/snapshotRequest") else {
            continue;
        };
        for [request, delta] in crate::data_structures::REQUEST_AND_DELTA_REFS {
            if recorded(id, request) && recorded(&format!("{base}/delta"), delta) {
                crate::data_structures::plan_request(graph, base, request);
            }
        }
    }
}

fn build_node(
    id: &str,
    prepared: &PreparedCheckpoint,
    registry: &GraphRestoreRegistry,
    graph: &Graph,
    built: &mut BTreeMap<String, Core>,
) -> RestoreResult<()> {
    let item = &prepared.nodes[id];
    let deps: Vec<Core> = item.deps.iter().map(|dep| built[dep].clone()).collect();
    let GraphCheckpointFactory::RegistryRef { config, .. } = &item.checkpoint.factory;
    let config = config.as_ref();
    let definition = item
        .descriptor
        .define(RestoreDefineCtx {
            id,
            deps: &item.deps,
            config,
            checkpoint: &item.checkpoint,
            graph,
            registry,
        })
        .map_err(|error| node_restore_error(id, error))?;
    let core = match definition.kind {
        RestoreNodeKind::StateJson => graph
            .restore_state_json_with_id(id.to_owned(), definition.opts)
            .erased(),
        RestoreNodeKind::NodeJson(body) => graph
            .restore_node_with_id(
                id.to_owned(),
                definition.factory,
                deps.clone(),
                body,
                definition.opts,
            )
            .erased(),
        RestoreNodeKind::Custom(restore) => {
            restore(graph).map_err(|error| node_restore_error(id, error))?
        }
        RestoreNodeKind::Derived(callback) => {
            if definition.opts.node.setup.is_some() {
                return Err(not_restorable(
                    id,
                    "a derived definition gives a value-level callback and no setup",
                ));
            }
            // A restore builds the derived, so it refuses what `Graph::derived` refuses
            // (graphrefly:D835, O-common@2); only an edited checkpoint holds such a one.
            if item.deps.is_empty()
                || (1..item.deps.len()).any(|i| item.deps[..i].contains(&item.deps[i]))
            {
                return Err(unbuilt_dependencies(id));
            }
            let body: NodeFn = Rc::new(move |ctx: &Ctx| crate::graph::run_derived(ctx, &*callback));
            graph
                .restore_node_with_id(
                    id.to_owned(),
                    definition.factory,
                    deps.clone(),
                    body,
                    definition.opts,
                )
                .erased()
        }
    };
    if core.is_state() != (item.checkpoint.kind == GraphCheckpointNodeKind::State) {
        return Err(not_restorable(id, "recipe constructed the wrong node kind"));
    }
    // Policies belong to the saved node, never to the reconstruction recipe: they
    // were given at construction.
    let restored_deps = core.deps();
    if restored_deps.len() != deps.len()
        || restored_deps
            .iter()
            .zip(deps.iter())
            .any(|(restored, expected)| !restored.ptr_eq(expected))
    {
        // R-checkpoint@4: the shared reason, as for every other node so refused.
        return Err(unbuilt_dependencies(id));
    }
    built.insert(id.to_owned(), core);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::RestoreFactoryMeta;
    use crate::node::Node;
    use crate::protocol::Message;
    use serde_json::json;

    struct StatefulJsonDescriptor;

    impl GraphRestoreDescriptor for StatefulJsonDescriptor {
        fn ref_(&self) -> &str {
            "stateful-json"
        }

        fn define(&self, ctx: RestoreDefineCtx<'_>) -> RestoreResult<RestoreNodeDefinition> {
            assert_eq!(ctx.deps.len(), 1);
            Ok(RestoreNodeDefinition {
                factory: "stateful-json".to_owned(),
                kind: RestoreNodeKind::NodeJson(Rc::new(|ctx: &Ctx| {
                    let mut acc = ctx
                        .state_get::<GraphCheckpointJson>()
                        .and_then(|v| v.as_i64())
                        .unwrap_or(40);
                    let mut emitted = Vec::new();
                    for _ in ctx.dep(0).values::<GraphCheckpointJson>() {
                        acc += 1;
                        emitted.push(json!(acc));
                    }
                    ctx.down(crate::protocol::data_wave(emitted));
                    ctx.state_set(json!(acc));
                })),
                opts: restored_opts(ctx.checkpoint)?,
            })
        }
    }

    #[test]
    fn restore_preserves_ctx_state_for_later_runs() {
        let g = crate::graph::graph();
        let source = g.state_opts(json!(1), GraphNodeOpts::named("source"));
        let mut opts = GraphNodeOpts::named("memo");
        opts.restore = Some(RestoreFactoryMeta::registry_ref("stateful-json"));
        let memo = g.node_opts::<GraphCheckpointJson, _>(
            vec![source.erased()],
            |ctx| {
                let mut acc = ctx
                    .state_get::<GraphCheckpointJson>()
                    .and_then(|v| v.as_i64())
                    .unwrap_or(40);
                let mut emitted = Vec::new();
                for _ in ctx.dep(0).values::<GraphCheckpointJson>() {
                    acc += 1;
                    emitted.push(json!(acc));
                }
                ctx.down(crate::protocol::data_wave(emitted));
                ctx.state_set(json!(acc));
            },
            opts,
        );
        let _keep_active = memo.subscribe(|_| {});
        assert_eq!(memo.cache(), Some(json!(41)));

        let checkpoint = g.checkpoint().expect("checkpoint succeeds");
        let registry = restore_registry([
            GraphRestoreEntry::descriptor(StateRestoreDescriptor),
            GraphRestoreEntry::descriptor(StatefulJsonDescriptor),
        ]);
        let restored = restore_graph(checkpoint, RestoreGraphOptions::new(registry))
            .expect("restore succeeds");
        let restored_memo = Node::<GraphCheckpointJson>::from_core(
            restored.find("memo").expect("memo restored").core(),
        );
        let restored_source = Node::<GraphCheckpointJson>::from_core(
            restored.find("source").expect("source restored").core(),
        );

        assert_eq!(restored_memo.cache(), Some(json!(41)));
        // Captured again before anything subscribes, the seed is the saved state.
        let restored_checkpoint = restored.checkpoint().expect("re-checkpoint succeeds");
        let memo_checkpoint = restored_checkpoint
            .nodes
            .iter()
            .find(|node| node.id == "memo")
            .expect("memo checkpoint exists");
        assert_eq!(memo_checkpoint.private_state, Some(json!(41)));
        // A restored node receives nothing until it is activated.
        let _sub = restored_memo.subscribe(|_| {});
        assert_eq!(
            restored_memo.cache(),
            Some(json!(41)),
            "unchanged source: no run"
        );
        restored_source.set(json!(2));
        assert_eq!(restored_memo.cache(), Some(json!(42)));
        let runtime = restored_memo.erased().checkpoint_runtime();
        assert_eq!(
            runtime
                .private_state
                .and_then(|v| v.downcast::<GraphCheckpointJson>().ok())
                .as_deref(),
            Some(&json!(42))
        );
    }

    #[test]
    fn checkpoint_and_restore_reject_noncanonical_json_numbers() {
        let g = crate::graph::graph();
        let source = g.state_opts(-0.0_f64, GraphNodeOpts::named("source"));
        let _keep_active = source.subscribe(|_| {});
        let err = g
            .checkpoint()
            .expect_err("negative zero is not strict canonical JSON");
        assert_eq!(
            err.to_string(),
            "not restorable: source: its retained values are not JSON"
        );

        let g = crate::graph::graph();
        g.state_opts(json!(1), GraphNodeOpts::named("source"));
        let mut checkpoint = g.checkpoint().expect("checkpoint succeeds");
        checkpoint.nodes[0].values = vec![Value::Number(
            Number::from_f64(f64::MIN_POSITIVE / 2.0).unwrap(),
        )];
        let err = match restore_graph(
            checkpoint,
            RestoreGraphOptions::new(default_restore_registry()),
        ) {
            Ok(_) => panic!("subnormal checkpoint number must fail restore validation"),
            Err(err) => err,
        };
        assert_eq!(
            err.to_string(),
            "not restorable: source: its retained values are not JSON"
        );
    }

    #[test]
    fn restore_preserves_registry_metadata_for_later_checkpoints() {
        let g = crate::graph::graph();
        let source = g.state_opts(json!(3), GraphNodeOpts::named("source"));
        let mut opts = GraphNodeOpts::named("double");
        opts.restore = Some(
            RestoreFactoryMeta::registry_ref("map").with_config(json!({ "fn": "double-json" })),
        );
        let doubled = g.node_opts::<GraphCheckpointJson, _>(
            vec![source.erased()],
            |ctx| {
                let mut emitted = Vec::new();
                for value in ctx.dep(0).values::<GraphCheckpointJson>() {
                    emitted.push(json!(value.as_i64().expect("number input") * 2));
                }
                ctx.down(crate::protocol::data_wave(emitted));
            },
            opts,
        );
        let _keep_active = doubled.subscribe(|_| {});
        let checkpoint = g.checkpoint().expect("checkpoint succeeds");
        let registry = restore_registry([
            GraphRestoreEntry::descriptor(StateRestoreDescriptor),
            GraphRestoreEntry::descriptor(MapJsonRestoreDescriptor),
            GraphRestoreEntry::definition(GraphRestoreDefinition::json("double-json", |value| {
                Ok(json!(value.as_i64().expect("number input") * 2))
            })),
        ]);

        let restored = restore_graph(checkpoint, RestoreGraphOptions::new(registry))
            .expect("restore succeeds");
        let restored_checkpoint = restored.checkpoint().expect("re-checkpoint succeeds");
        let restored_node = restored_checkpoint
            .nodes
            .iter()
            .find(|node| node.id == "double")
            .expect("double checkpoint exists");

        assert_eq!(
            restored_node.factory,
            GraphCheckpointFactory::RegistryRef {
                ref_: "map".to_owned(),
                config: Some(json!({ "fn": "double-json" })),
            }
        );
    }

    #[test]
    fn restore_rejects_rust_unsupported_non_string_meta() {
        let g = crate::graph::graph();
        g.state_opts(json!(1), GraphNodeOpts::named("source"));
        let mut checkpoint = g.checkpoint().expect("checkpoint succeeds");
        checkpoint.nodes[0].meta = Some(BTreeMap::from([("json".to_owned(), json!({ "x": 1 }))]));

        let err = match restore_graph(
            checkpoint,
            RestoreGraphOptions::new(default_restore_registry()),
        ) {
            Ok(_) => panic!("Rust graph metadata is string-only"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("meta field 'json'"));
    }

    #[test]
    fn restore_rejects_empty_mount_path_without_panicking() {
        let parent = crate::graph::graph();
        let child = crate::graph::graph();
        child.state_opts(json!(1), GraphNodeOpts::named("leaf"));
        crate::topology::mount(&parent, child, "child");
        let mut checkpoint = parent.checkpoint().expect("checkpoint succeeds");
        checkpoint.mounts.as_mut().expect("mount exists")[0]
            .at
            .clear();

        let err = match restore_graph(
            checkpoint,
            RestoreGraphOptions::new(default_restore_registry()),
        ) {
            Ok(_) => panic!("empty mount path must fail validation"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("must not be empty"));
    }

    #[test]
    fn checkpoint_saves_and_restores_an_error_payload() {
        let g = crate::graph::graph();
        let source = g.state_opts(json!(1), GraphNodeOpts::named("source"));
        source.error("boom");
        let checkpoint = g.checkpoint().expect("checkpoint succeeds");
        assert_eq!(
            checkpoint.nodes[0].terminal,
            GraphCheckpointTerminal::Error {
                error: json!("boom")
            }
        );
        let restored = restore_graph(
            checkpoint,
            RestoreGraphOptions::new(default_restore_registry()),
        )
        .expect("restore succeeds");
        let node = restored.find("source").expect("source restored");
        assert_eq!(node.status().output, crate::OutputStatus::Errored);
    }

    #[test]
    fn checkpoint_is_refused_inside_a_wave_or_a_batch_body() {
        let g = crate::graph::graph();
        let source = g.state_opts(json!(1), GraphNodeOpts::named("source"));
        let in_batch = g.batch(|| g.checkpoint().map(|_| ()));
        assert!(in_batch.unwrap_err().to_string().contains("batch body"));
        let in_wave = Rc::new(RefCell::new(None));
        let _sub = {
            let (g, in_wave) = (g.clone(), in_wave.clone());
            source.subscribe(move |msgs: &[Message<AnyValue>]| {
                if msgs.iter().any(|m| matches!(m, Message::Data(_))) {
                    *in_wave.borrow_mut() = Some(g.checkpoint().map(|_| ()));
                }
            })
        };
        source.set(json!(2));
        let refused = in_wave.borrow_mut().take().expect("callback ran");
        assert!(refused.unwrap_err().to_string().contains("inside a wave"));
    }
}

#[cfg(test)]
mod freed_graph_tests {
    // graphrefly-rs:D17 (12): a freed graph's checkpoint registrations go with it, so a
    // later graph at the same address cannot see them.
    #[test]
    fn a_freed_graph_leaves_no_contributor_registered() {
        let g = crate::graph::graph();
        let list = crate::data_structures::reactive_list::<i32>(
            &g,
            vec![1],
            crate::data_structures::ReactiveListOptions::named("list"),
        );
        let key = list.delta.erased().identity_key().0;
        let registered =
            || super::BACKEND_STATE_CONTRIBUTORS.with(|c| c.borrow().keys().any(|k| k.0 == key));
        assert!(registered());
        drop(list);
        drop(g);
        assert!(!registered());
    }
}

#[cfg(test)]
mod error_payload_tests {
    use crate::checkpoint::{default_restore_registry, restore_graph, RestoreGraphOptions};
    use crate::graph::{graph, GraphNodeOpts};
    use crate::protocol::ErrorPayload;
    use serde_json::json;

    // graphrefly-rs:D23: throwError's payload round-trips through its recipe, null
    // included; a boolean or bytes one is refused when it is built.
    #[test]
    fn throw_error_round_trips_its_payload_and_refuses_one_it_cannot_save() {
        for payload in [json!("boom"), json!(null), json!({ "code": 1 })] {
            let g = graph();
            let t = g.init_node(
                crate::sources::throw_error::<i32>(payload.clone()),
                vec![],
                GraphNodeOpts::named("t"),
            );
            let _keep = t.subscribe(|_| {});
            let restored = restore_graph(
                g.checkpoint().unwrap(),
                RestoreGraphOptions::new(default_restore_registry()),
            )
            .unwrap();
            let node = restored.find("t").unwrap();
            let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
            let sink = seen.clone();
            let _stop = node.subscribe(move |msgs| {
                for m in msgs {
                    if let crate::protocol::Message::Error(e) = m {
                        *sink.borrow_mut() = Some(e.clone());
                    }
                }
            });
            assert_eq!(*seen.borrow(), Some(ErrorPayload::Json(payload)));
        }
        for bad in [
            ErrorPayload::from(json!(true)),
            ErrorPayload::Bytes(vec![1]),
        ] {
            let refused = std::panic::catch_unwind(|| {
                let _ = crate::sources::throw_error::<i32>(bad.clone());
            });
            assert!(refused.is_err());
        }
    }

    // An ERROR payload held as a DATA value is captured when it is JSON and refused
    // when it is bytes.
    #[test]
    fn an_error_payload_value_is_captured_as_json_and_bytes_are_refused() {
        let g = graph();
        let e = g.state_opts(
            ErrorPayload::from(json!({ "code": 2 })),
            GraphNodeOpts::named("e"),
        );
        let saved = g.checkpoint().unwrap();
        assert_eq!(saved.nodes[0].values, vec![json!({ "code": 2 })]);
        e.set(ErrorPayload::Bytes(vec![1]));
        let refused = g.checkpoint().unwrap_err().to_string();
        assert!(refused.contains("not JSON"), "{refused}");
    }
}
