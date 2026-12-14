//! Reactive data structures (B53 / D54 / D60), starting with `reactive_list`.
//!
//! These are per-language product surfaces (D6/D24), not conformance scenarios.
//! A snapshot is asked for by writing its request state node, which it declares
//! as a dependency (graphrefly-rs:D1 (1)); no protocol message semantics live here.

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::checkpoint::{
    register_backend_state_contributor, register_collection_checkpoint_helper,
};
use crate::graph::{Graph, GraphNodeOpts, MemberPlan, RestoreFactoryMeta, TopologyGroupOptions};
use crate::node::{Core, Node, NodeOpts, State};
use crate::operators::Operator;
use crate::protocol::Message;
use crate::request::requested;

type Disposer = Box<dyn FnOnce()>;
type DisposerSlots = Rc<RefCell<Vec<Option<Disposer>>>>;
type ViewDisposeAction = Rc<dyn Fn()>;
type ViewDisposeHook = Box<dyn FnOnce()>;
type PageView<T> = ReactiveView<LogChange<T>, Vec<T>>;
type PageMemo<T> = Rc<RefCell<Vec<(String, PageView<T>)>>>;
type IndexRangeView<K, S, V> = ReactiveView<IndexChange<K, S, V>, Vec<V>>;
type IndexRangeMemo<K, S, V> = Rc<RefCell<Vec<((K, K), IndexRangeView<K, S, V>)>>>;
type MapSelectView<K, V> = ReactiveView<MapChange<K, V>, BTreeMap<K, V>>;
type MapSelectPredicate<K, V> = Rc<dyn Fn(&V, &K) -> bool>;
type MapSelectMemo<K, V> = Rc<RefCell<Vec<(MapSelectPredicate<K, V>, MapSelectView<K, V>)>>>;

#[derive(Clone, Copy)]
struct ViewFactories {
    group: &'static str,
    delta: &'static str,
    snapshot: &'static str,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ListChange<T> {
    #[serde(rename = "append")]
    Append { value: T },
    #[serde(rename = "appendMany")]
    AppendMany { values: Vec<T> },
    #[serde(rename = "insert")]
    Insert { index: usize, value: T },
    #[serde(rename = "insertMany")]
    InsertMany { index: usize, values: Vec<T> },
    #[serde(rename = "pop")]
    Pop { index: usize, value: T },
    #[serde(rename = "trimHead")]
    TrimHead { n: usize },
    #[serde(rename = "clear")]
    Clear { count: usize },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum LogChange<T> {
    #[serde(rename = "append")]
    Append { value: T },
    #[serde(rename = "appendMany")]
    AppendMany { values: Vec<T> },
    #[serde(rename = "trimHead")]
    TrimHead { n: usize },
    #[serde(rename = "clear")]
    Clear { count: usize },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum IndexChange<K, S, V> {
    #[serde(rename = "upsert")]
    Upsert { primary: K, secondary: S, value: V },
    #[serde(rename = "delete")]
    Delete { primary: K },
    #[serde(rename = "deleteMany")]
    DeleteMany { primaries: Vec<K> },
    #[serde(rename = "clear")]
    Clear { count: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum MapChange<K, V> {
    #[serde(rename = "set")]
    Set { key: K, value: V },
    #[serde(rename = "delete")]
    Delete { key: K, previous: V },
    #[serde(rename = "clear")]
    Clear { count: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexRow<K, S, V> {
    pub primary: K,
    pub secondary: S,
    pub value: V,
}

#[derive(Clone, Default)]
pub struct ReactiveListOptions {
    pub name: Option<String>,
    pub max_size: Option<usize>,
}

impl fmt::Debug for ReactiveListOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactiveListOptions")
            .field("name", &self.name)
            .field("max_size", &self.max_size)
            .finish()
    }
}

impl ReactiveListOptions {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }

    pub fn max_size(mut self, max_size: usize) -> Self {
        self.max_size = Some(max_size);
        self
    }
}

#[derive(Clone, Default)]
pub struct ReactiveLogOptions {
    pub name: Option<String>,
    pub max_size: Option<usize>,
}

#[derive(Clone, Default)]
pub struct ReactiveIndexOptions {
    pub name: Option<String>,
}

#[derive(Clone, Default)]
pub struct ReactiveMapOptions {
    pub name: Option<String>,
}

impl fmt::Debug for ReactiveIndexOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactiveIndexOptions")
            .field("name", &self.name)
            .finish()
    }
}

impl fmt::Debug for ReactiveMapOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactiveMapOptions")
            .field("name", &self.name)
            .finish()
    }
}

impl ReactiveIndexOptions {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
        }
    }
}

impl ReactiveMapOptions {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
        }
    }
}

impl fmt::Debug for ReactiveLogOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactiveLogOptions")
            .field("name", &self.name)
            .field("max_size", &self.max_size)
            .finish()
    }
}

impl ReactiveLogOptions {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }

    pub fn max_size(mut self, max_size: usize) -> Self {
        self.max_size = Some(max_size);
        self
    }
}

#[derive(Clone)]
struct ListBackend<T> {
    buf: Rc<RefCell<Vec<T>>>,
    version: Rc<Cell<u64>>,
}

impl<T: Clone> ListBackend<T> {
    fn new(initial: Vec<T>, max_size: Option<usize>) -> Self {
        let mut initial = initial;
        trim_head_overflow(&mut initial, max_size);
        Self {
            buf: Rc::new(RefCell::new(initial)),
            version: Rc::new(Cell::new(0)),
        }
    }

    fn version(&self) -> u64 {
        self.version.get()
    }

    fn bump(&self) {
        self.version.set(self.version.get().wrapping_add(1));
    }

    fn snapshot(&self) -> Vec<T> {
        self.buf.borrow().clone()
    }

    fn len(&self) -> usize {
        self.buf.borrow().len()
    }

    fn at(&self, index: isize) -> Option<T> {
        let buf = self.buf.borrow();
        let i = normalize_read_index(index, buf.len())?;
        buf.get(i).cloned()
    }

    fn append(&self, value: T) {
        self.buf.borrow_mut().push(value);
        self.bump();
    }

    fn append_many(&self, values: &[T]) {
        if values.is_empty() {
            return;
        }
        self.buf.borrow_mut().extend_from_slice(values);
        self.bump();
    }

    fn insert(&self, index: usize, value: T) {
        let mut buf = self.buf.borrow_mut();
        assert!(
            index <= buf.len(),
            "insert: index {index} out of range [0, {}]",
            buf.len()
        );
        buf.insert(index, value);
        self.bump();
    }

    fn insert_many(&self, index: usize, values: &[T]) {
        let mut buf = self.buf.borrow_mut();
        assert!(
            index <= buf.len(),
            "insert_many: index {index} out of range [0, {}]",
            buf.len()
        );
        if values.is_empty() {
            return;
        }
        buf.splice(index..index, values.iter().cloned());
        self.bump();
    }

    fn pop(&self, index: Option<isize>) -> (usize, T) {
        let mut buf = self.buf.borrow_mut();
        assert!(!buf.is_empty(), "pop from empty list");
        let raw = index.unwrap_or(-1);
        let i = normalize_read_index(raw, buf.len())
            .unwrap_or_else(|| panic!("pop: index {raw} out of range"));
        let value = buf.remove(i);
        self.bump();
        (i, value)
    }

    fn clear(&self) -> usize {
        let mut buf = self.buf.borrow_mut();
        let n = buf.len();
        if n == 0 {
            return 0;
        }
        buf.clear();
        self.bump();
        n
    }

    fn enforce_max_size(&self, max_size: Option<usize>) -> usize {
        let mut buf = self.buf.borrow_mut();
        let removed = trim_head_overflow(&mut buf, max_size);
        if removed > 0 {
            self.bump();
        }
        removed
    }
}

#[derive(Clone)]
struct LogBackend<T> {
    buf: Rc<RefCell<Vec<T>>>,
    version: Rc<Cell<u64>>,
    max_size: Option<usize>,
}

#[derive(Clone)]
struct IndexBackend<K, S, V> {
    rows: Rc<RefCell<BTreeMap<K, (S, V)>>>,
    version: Rc<Cell<u64>>,
}

#[derive(Clone)]
struct MapBackend<K, V> {
    rows: Rc<RefCell<BTreeMap<K, V>>>,
    version: Rc<Cell<u64>>,
}

impl<K: Clone + Ord, S: Clone + Ord, V: Clone> IndexBackend<K, S, V> {
    fn new(initial: Vec<IndexRow<K, S, V>>) -> Self {
        let rows = initial
            .into_iter()
            .map(|row| (row.primary, (row.secondary, row.value)))
            .collect();
        Self {
            rows: Rc::new(RefCell::new(rows)),
            version: Rc::new(Cell::new(0)),
        }
    }

    fn version(&self) -> u64 {
        self.version.get()
    }

    fn bump(&self) {
        self.version.set(self.version.get().wrapping_add(1));
    }

    fn len(&self) -> usize {
        self.rows.borrow().len()
    }

    fn has(&self, primary: &K) -> bool {
        self.rows.borrow().contains_key(primary)
    }

    fn get(&self, primary: &K) -> Option<V> {
        self.rows
            .borrow()
            .get(primary)
            .map(|(_, value)| value.clone())
    }

    fn snapshot(&self) -> Vec<IndexRow<K, S, V>> {
        let mut rows = self
            .rows
            .borrow()
            .iter()
            .map(|(primary, (secondary, value))| IndexRow {
                primary: primary.clone(),
                secondary: secondary.clone(),
                value: value.clone(),
            })
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| {
            a.secondary
                .cmp(&b.secondary)
                .then_with(|| a.primary.cmp(&b.primary))
        });
        rows
    }

    fn range_by_primary(&self, start: &K, end: &K) -> Vec<V> {
        if start >= end {
            return Vec::new();
        }
        self.rows
            .borrow()
            .range(start.clone()..end.clone())
            .map(|(_, (_, value))| value.clone())
            .collect()
    }

    fn upsert(&self, primary: K, secondary: S, value: V) {
        self.rows.borrow_mut().insert(primary, (secondary, value));
        self.bump();
    }

    fn delete(&self, primary: &K) -> bool {
        let removed = self.rows.borrow_mut().remove(primary).is_some();
        if removed {
            self.bump();
        }
        removed
    }

    fn delete_many(&self, primaries: &[K]) -> Vec<K> {
        let mut rows = self.rows.borrow_mut();
        let mut removed = Vec::new();
        for primary in primaries {
            if rows.remove(primary).is_some() {
                removed.push(primary.clone());
            }
        }
        if !removed.is_empty() {
            drop(rows);
            self.bump();
        }
        removed
    }

    fn clear(&self) -> usize {
        let mut rows = self.rows.borrow_mut();
        let count = rows.len();
        if count == 0 {
            return 0;
        }
        rows.clear();
        self.bump();
        count
    }
}

impl<K: Clone + Ord, V: Clone> MapBackend<K, V> {
    fn new(initial: Vec<(K, V)>) -> Self {
        Self {
            rows: Rc::new(RefCell::new(initial.into_iter().collect())),
            version: Rc::new(Cell::new(0)),
        }
    }

    fn version(&self) -> u64 {
        self.version.get()
    }

    fn bump(&self) {
        self.version.set(self.version.get().wrapping_add(1));
    }

    fn len(&self) -> usize {
        self.rows.borrow().len()
    }

    fn has(&self, key: &K) -> bool {
        self.rows.borrow().contains_key(key)
    }

    fn get(&self, key: &K) -> Option<V> {
        self.rows.borrow().get(key).cloned()
    }

    fn snapshot(&self) -> BTreeMap<K, V> {
        self.rows.borrow().clone()
    }

    fn entries_snapshot(&self) -> Vec<(K, V)> {
        self.rows
            .borrow()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    fn selected_snapshot(&self, predicate: &MapSelectPredicate<K, V>) -> BTreeMap<K, V> {
        self.rows
            .borrow()
            .iter()
            .filter(|(key, value)| predicate(value, key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    fn set(&self, key: K, value: V) {
        self.rows.borrow_mut().insert(key, value);
        self.bump();
    }

    fn delete(&self, key: &K) -> Option<V> {
        let previous = self.rows.borrow_mut().remove(key);
        if previous.is_some() {
            self.bump();
        }
        previous
    }

    fn clear(&self) -> usize {
        let mut rows = self.rows.borrow_mut();
        let count = rows.len();
        if count == 0 {
            return 0;
        }
        rows.clear();
        self.bump();
        count
    }
}

impl<T: Clone> LogBackend<T> {
    fn new(initial: Vec<T>, max_size: Option<usize>) -> Self {
        let mut initial = initial;
        trim_head_overflow(&mut initial, max_size);
        Self {
            buf: Rc::new(RefCell::new(initial)),
            version: Rc::new(Cell::new(0)),
            max_size,
        }
    }

    fn version(&self) -> u64 {
        self.version.get()
    }

    fn bump(&self) {
        self.version.set(self.version.get().wrapping_add(1));
    }

    fn snapshot(&self) -> Vec<T> {
        self.buf.borrow().clone()
    }

    fn len(&self) -> usize {
        self.buf.borrow().len()
    }

    fn at(&self, index: isize) -> Option<T> {
        let buf = self.buf.borrow();
        let i = normalize_read_index(index, buf.len())?;
        buf.get(i).cloned()
    }

    fn append(&self, value: T) -> usize {
        self.buf.borrow_mut().push(value);
        self.bump();
        self.enforce_max_size()
    }

    fn append_many(&self, values: &[T]) -> usize {
        if values.is_empty() {
            return 0;
        }
        self.buf.borrow_mut().extend_from_slice(values);
        self.bump();
        self.enforce_max_size()
    }

    fn clear(&self) -> usize {
        let mut buf = self.buf.borrow_mut();
        let n = buf.len();
        if n == 0 {
            return 0;
        }
        buf.clear();
        self.bump();
        n
    }

    fn trim_head(&self, n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        let mut buf = self.buf.borrow_mut();
        let removed = n.min(buf.len());
        if removed == 0 {
            return 0;
        }
        buf.drain(0..removed);
        self.bump();
        removed
    }

    fn enforce_max_size(&self) -> usize {
        let mut buf = self.buf.borrow_mut();
        let removed = trim_head_overflow(&mut buf, self.max_size);
        if removed > 0 {
            self.bump();
        }
        removed
    }
}

#[derive(Clone)]
pub struct ReactiveList<T> {
    pub delta: Node<ListChange<T>>,
    pub snapshot: Node<Vec<T>>,
    /// Request state for `snapshot`: each write asks for one snapshot delivery
    /// (graphrefly-rs:D1 (1)).
    pub snapshot_request: State<()>,
    backend: ListBackend<T>,
    max_size: Option<usize>,
    graph: Graph,
    id_prefix: String,
    disposers: DisposerSlots,
}

impl<T: Clone + 'static> ReactiveList<T> {
    /// The graph that owns the collection's nodes.
    pub fn graph(&self) -> &Graph {
        &self.graph
    }

    pub fn new(graph: &Graph, initial: Vec<T>, options: ReactiveListOptions) -> Self {
        let (backend, id_prefix, restorable, delta) = Self::start(graph, initial, &options);
        let snapshot_request = make_snapshot_request_node(
            graph,
            &id_prefix,
            "reactiveList.snapshotRequest",
            restorable,
        );
        let snapshot = make_snapshot_node(
            graph,
            &id_prefix,
            vec![delta.erased(), snapshot_request.erased()],
            &backend,
            restorable,
        );
        Self {
            delta,
            snapshot,
            snapshot_request,
            backend,
            max_size: options.max_size,
            graph: graph.clone(),
            id_prefix,
            disposers: Rc::new(RefCell::new(Vec::new())),
        }
    }

    /// What a collection starts with, built by its host or by a restore.
    fn start(
        graph: &Graph,
        initial: Vec<T>,
        options: &ReactiveListOptions,
    ) -> Started<ListBackend<T>, ListChange<T>> {
        if matches!(options.max_size, Some(0)) {
            panic!("reactive_list: max_size must be a positive integer");
        }
        let backend = ListBackend::new(initial, options.max_size);
        let id_prefix = options
            .name
            .clone()
            .unwrap_or_else(|| graph.module_name("reactiveList"));
        crate::graph::assert_local_name(&id_prefix);
        let restorable = options.name.is_some();
        let delta = make_delta_node::<T>(graph, &id_prefix, restorable, options.max_size);
        if restorable {
            let backend_for_checkpoint = backend.clone();
            register_backend_state_json(&delta, move || {
                vec_to_checkpoint_json(backend_for_checkpoint.snapshot())
            });
        }
        (backend, id_prefix, restorable, delta)
    }

    /// Builds the delta of a restored collection; its other nodes wait for their own turn.
    pub(crate) fn restore(graph: &Graph, initial: Vec<T>, options: ReactiveListOptions) -> Core {
        let (backend, id_prefix, _, delta) = Self::start(graph, initial, &options);
        plan_snapshot(
            graph,
            &id_prefix,
            ["reactiveList.snapshotRequest", "reactiveList.snapshot"],
            move |graph, id_prefix, deps| {
                make_snapshot_node(graph, id_prefix, deps, &backend, true).erased()
            },
        );
        delta.erased()
    }

    pub fn len(&self) -> usize {
        self.backend.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn at(&self, index: isize) -> Option<T> {
        self.backend.at(index)
    }

    pub fn to_vec(&self) -> Vec<T> {
        self.backend.snapshot()
    }

    pub fn append(&self, value: T) {
        self.backend.append(value.clone());
        self.emit(ListChange::Append { value });
        self.enforce_capacity();
    }

    pub fn append_many(&self, values: Vec<T>) {
        if values.is_empty() {
            return;
        }
        self.backend.append_many(&values);
        self.emit(ListChange::AppendMany { values });
        self.enforce_capacity();
    }

    pub fn insert(&self, index: usize, value: T) {
        self.backend.insert(index, value.clone());
        self.emit(ListChange::Insert { index, value });
        self.enforce_capacity();
    }

    pub fn insert_many(&self, index: usize, values: Vec<T>) {
        self.backend.insert_many(index, &values);
        if values.is_empty() {
            return;
        }
        self.emit(ListChange::InsertMany { index, values });
        self.enforce_capacity();
    }

    pub fn pop(&self, index: Option<isize>) -> T {
        let (index, value) = self.backend.pop(index);
        self.emit(ListChange::Pop {
            index,
            value: value.clone(),
        });
        value
    }

    pub fn clear(&self) {
        let count = self.backend.clear();
        if count > 0 {
            self.emit(ListChange::Clear { count });
        }
    }

    pub fn append_from(&self, src: &Node<T>) -> Disposer {
        let graph = &self.graph;
        let backend = self.backend.clone();
        let delta = self.delta.clone();
        let max_size = self.max_size;
        let op = Operator::with_opts(
            "reactiveList.bindSource",
            NodeOpts {
                ..NodeOpts::default()
            },
            move |ctx| {
                for value in ctx.dep(0).values::<T>() {
                    let value = (*value).clone();
                    backend.append(value.clone());
                    delta.down(vec![Message::Data(Rc::new(ListChange::Append { value }))]);
                    emit_trimmed(&backend, &delta, max_size);
                }
            },
        );
        let mut opts = GraphNodeOpts::named(graph.module_name(&format!("{}/bind", self.id_prefix)));
        opts.meta
            .insert("kind".to_owned(), "collection_bind_source".to_owned());
        opts.meta
            .insert("collection".to_owned(), "reactiveList".to_owned());
        let src_core = src.erased();
        let folder = graph.init_node::<ListChange<T>>(op, vec![src_core.clone()], opts);
        // The fold is held active, through the graph's retain, until it is disposed.
        let unsub = graph.hold(&folder);
        let slot = {
            let mut disposers = self.disposers.borrow_mut();
            let slot = disposers.len();
            disposers.push(Some(unsub));
            slot
        };
        let disposers = self.disposers.clone();
        let folder_for_dispose = folder.clone();
        Box::new(move || {
            // The bind ends: a new instance with no dependency detaches the source
            // (graphrefly-rs:D8).
            folder_for_dispose.replace(Vec::new(), |_| {}, crate::node::ReplaceOpts::default());
            if let Some(disposer) = disposers.borrow_mut().get_mut(slot).and_then(Option::take) {
                disposer();
            }
        })
    }

    pub fn dispose(&self) {
        for disposer in self.disposers.borrow_mut().iter_mut() {
            if let Some(disposer) = disposer.take() {
                disposer();
            }
        }
    }

    fn emit(&self, change: ListChange<T>) {
        self.delta.down(vec![Message::Data(Rc::new(change))]);
    }

    fn enforce_capacity(&self) {
        emit_trimmed(&self.backend, &self.delta, self.max_size);
    }
}

#[derive(Clone)]
pub struct ReactiveLog<T> {
    pub delta: Node<LogChange<T>>,
    pub snapshot: Node<Vec<T>>,
    /// Request state for `snapshot`: each write asks for one snapshot delivery
    /// (graphrefly-rs:D1 (1)).
    pub snapshot_request: State<()>,
    backend: LogBackend<T>,
    graph: Graph,
    id_prefix: String,
    page_memo: PageMemo<T>,
    disposers: DisposerSlots,
}

pub struct ReactiveView<C, S> {
    pub delta: Node<C>,
    pub snapshot: Node<S>,
    /// Request state for `snapshot`: each write asks for one snapshot delivery
    /// (graphrefly-rs:D1 (1)).
    pub snapshot_request: State<()>,
    disposed: Rc<Cell<bool>>,
    dispose_action: ViewDisposeAction,
}

#[derive(Clone)]
pub struct ReactiveIndex<K, S, V> {
    pub delta: Node<IndexChange<K, S, V>>,
    pub snapshot: Node<Vec<IndexRow<K, S, V>>>,
    /// Request state for `snapshot`: each write asks for one snapshot delivery
    /// (graphrefly-rs:D1 (1)).
    pub snapshot_request: State<()>,
    backend: IndexBackend<K, S, V>,
    graph: Graph,
    id_prefix: String,
    range_memo: IndexRangeMemo<K, S, V>,
}

#[derive(Clone)]
pub struct ReactiveMap<K, V> {
    pub delta: Node<MapChange<K, V>>,
    pub snapshot: Node<BTreeMap<K, V>>,
    /// Request state for `snapshot`: each write asks for one snapshot delivery
    /// (graphrefly-rs:D1 (1)).
    pub snapshot_request: State<()>,
    backend: MapBackend<K, V>,
    graph: Graph,
    id_prefix: String,
    select_memo: MapSelectMemo<K, V>,
}

impl<K, S, V> ReactiveIndex<K, S, V>
where
    K: Clone + Ord + fmt::Debug + 'static,
    S: Clone + Ord + 'static,
    V: Clone + 'static,
{
    /// The graph that owns the collection's nodes.
    pub fn graph(&self) -> &Graph {
        &self.graph
    }

    pub fn new(
        graph: &Graph,
        initial: Vec<IndexRow<K, S, V>>,
        options: ReactiveIndexOptions,
    ) -> Self {
        let (backend, id_prefix, restorable, delta) = Self::start(graph, initial, &options);
        let snapshot_request = make_snapshot_request_node(
            graph,
            &id_prefix,
            "reactiveIndex.snapshotRequest",
            restorable,
        );
        let snapshot = make_index_snapshot_node(
            graph,
            &id_prefix,
            vec![delta.erased(), snapshot_request.erased()],
            &backend,
            restorable,
        );
        Self {
            delta,
            snapshot,
            snapshot_request,
            backend,
            graph: graph.clone(),
            id_prefix,
            range_memo: Rc::new(RefCell::new(Vec::new())),
        }
    }

    /// What a collection starts with, built by its host or by a restore.
    fn start(
        graph: &Graph,
        initial: Vec<IndexRow<K, S, V>>,
        options: &ReactiveIndexOptions,
    ) -> Started<IndexBackend<K, S, V>, IndexChange<K, S, V>> {
        let backend = IndexBackend::new(initial);
        let id_prefix = options
            .name
            .clone()
            .unwrap_or_else(|| graph.module_name("reactiveIndex"));
        crate::graph::assert_local_name(&id_prefix);
        let restorable = options.name.is_some();
        let delta = make_index_delta_node::<K, S, V>(graph, &id_prefix, restorable);
        if restorable {
            let backend_for_checkpoint = backend.clone();
            register_backend_state_json(&delta, move || {
                index_rows_to_checkpoint_json(backend_for_checkpoint.snapshot())
            });
        }
        (backend, id_prefix, restorable, delta)
    }

    /// Builds the delta of a restored collection; its other nodes wait for their own turn.
    pub(crate) fn restore(
        graph: &Graph,
        initial: Vec<IndexRow<K, S, V>>,
        options: ReactiveIndexOptions,
    ) -> Core {
        let (backend, id_prefix, _, delta) = Self::start(graph, initial, &options);
        plan_snapshot(
            graph,
            &id_prefix,
            ["reactiveIndex.snapshotRequest", "reactiveIndex.snapshot"],
            move |graph, id_prefix, deps| {
                make_index_snapshot_node(graph, id_prefix, deps, &backend, true).erased()
            },
        );
        delta.erased()
    }

    pub fn len(&self) -> usize {
        self.backend.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn has(&self, primary: &K) -> bool {
        self.backend.has(primary)
    }

    pub fn get(&self, primary: &K) -> Option<V> {
        self.backend.get(primary)
    }

    pub fn to_vec(&self) -> Vec<IndexRow<K, S, V>> {
        self.backend.snapshot()
    }

    pub fn range_by_primary(&self, start: &K, end: &K) -> Vec<V> {
        self.backend.range_by_primary(start, end)
    }

    pub fn upsert(&self, primary: K, secondary: S, value: V) {
        self.backend
            .upsert(primary.clone(), secondary.clone(), value.clone());
        self.delta
            .down(vec![Message::Data(Rc::new(IndexChange::Upsert {
                primary,
                secondary,
                value,
            }))]);
    }

    pub fn delete(&self, primary: &K) {
        if self.backend.delete(primary) {
            self.delta
                .down(vec![Message::Data(Rc::new(IndexChange::Delete {
                    primary: primary.clone(),
                }
                    as IndexChange<K, S, V>))]);
        }
    }

    pub fn delete_many(&self, primaries: Vec<K>) {
        let removed = self.backend.delete_many(&primaries);
        if !removed.is_empty() {
            self.delta
                .down(vec![Message::Data(Rc::new(
                    IndexChange::DeleteMany { primaries: removed } as IndexChange<K, S, V>,
                ))]);
        }
    }

    pub fn clear(&self) {
        let count = self.backend.clear();
        if count > 0 {
            self.delta.down(vec![Message::Data(Rc::new(
                IndexChange::Clear { count } as IndexChange<K, S, V>
            ))]);
        }
    }

    pub fn range(&self, start: K, end: K) -> ReactiveView<IndexChange<K, S, V>, Vec<V>> {
        let key = (start.clone(), end.clone());
        if let Some((_, view)) = self
            .range_memo
            .borrow()
            .iter()
            .find(|(existing, _)| existing == &key)
        {
            return view.clone();
        }
        let name = Some(self.graph.module_name(&format!("{}/range", self.id_prefix)));
        let backend = self.backend.clone();
        let materialize = move || backend.range_by_primary(&start, &end);
        let memo = self.range_memo.clone();
        let dispose_key = key.clone();
        let view = light_reactive_view::<IndexChange<K, S, V>, Vec<V>, _>(
            &self.delta,
            &self.graph,
            ViewFactories {
                group: "reactiveIndex.range",
                delta: "reactiveIndex.range.delta",
                snapshot: "reactiveIndex.range.snapshot",
            },
            name,
            materialize,
            Some(Box::new(move || {
                memo.borrow_mut()
                    .retain(|(existing, _)| existing != &dispose_key);
            })),
        );
        self.range_memo.borrow_mut().push((key, view.clone()));
        view
    }

    pub fn dispose(&self) {
        let views = self
            .range_memo
            .borrow()
            .iter()
            .map(|(_, view)| view.clone())
            .collect::<Vec<_>>();
        for view in views {
            view.dispose();
        }
        self.range_memo.borrow_mut().clear();
    }
}

impl<K, V> ReactiveMap<K, V>
where
    K: Clone + Ord + fmt::Debug + 'static,
    V: Clone + 'static,
{
    /// The graph that owns the collection's nodes.
    pub fn graph(&self) -> &Graph {
        &self.graph
    }

    pub fn new(graph: &Graph, initial: Vec<(K, V)>, options: ReactiveMapOptions) -> Self {
        let (backend, id_prefix, restorable, delta) = Self::start(graph, initial, &options);
        let snapshot_request = make_snapshot_request_node(
            graph,
            &id_prefix,
            "reactiveMap.snapshotRequest",
            restorable,
        );
        let snapshot = make_map_snapshot_node(
            graph,
            &id_prefix,
            vec![delta.erased(), snapshot_request.erased()],
            &backend,
            restorable,
        );
        Self {
            delta,
            snapshot,
            snapshot_request,
            backend,
            graph: graph.clone(),
            id_prefix,
            select_memo: Rc::new(RefCell::new(Vec::new())),
        }
    }

    /// What a collection starts with, built by its host or by a restore.
    fn start(
        graph: &Graph,
        initial: Vec<(K, V)>,
        options: &ReactiveMapOptions,
    ) -> Started<MapBackend<K, V>, MapChange<K, V>> {
        let backend = MapBackend::new(initial);
        let id_prefix = options
            .name
            .clone()
            .unwrap_or_else(|| graph.module_name("reactiveMap"));
        crate::graph::assert_local_name(&id_prefix);
        let restorable = options.name.is_some();
        let delta = make_map_delta_node::<K, V>(graph, &id_prefix, restorable);
        if restorable {
            let backend_for_checkpoint = backend.clone();
            register_backend_state_json(&delta, move || {
                map_entries_to_checkpoint_json(backend_for_checkpoint.entries_snapshot())
            });
        }
        (backend, id_prefix, restorable, delta)
    }

    /// Builds the delta of a restored collection; its other nodes wait for their own turn.
    pub(crate) fn restore(
        graph: &Graph,
        initial: Vec<(K, V)>,
        options: ReactiveMapOptions,
    ) -> Core {
        let (backend, id_prefix, _, delta) = Self::start(graph, initial, &options);
        plan_snapshot(
            graph,
            &id_prefix,
            ["reactiveMap.snapshotRequest", "reactiveMap.snapshot"],
            move |graph, id_prefix, deps| {
                make_map_snapshot_node(graph, id_prefix, deps, &backend, true).erased()
            },
        );
        delta.erased()
    }

    pub fn len(&self) -> usize {
        self.backend.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn has(&self, key: &K) -> bool {
        self.backend.has(key)
    }

    pub fn get(&self, key: &K) -> Option<V> {
        self.backend.get(key)
    }

    pub fn to_map(&self) -> BTreeMap<K, V> {
        self.backend.snapshot()
    }

    pub fn set(&self, key: K, value: V) {
        self.backend.set(key.clone(), value.clone());
        self.delta
            .down(vec![Message::Data(Rc::new(MapChange::Set { key, value }))]);
    }

    pub fn set_many(&self, entries: Vec<(K, V)>) {
        for (key, value) in entries {
            self.set(key, value);
        }
    }

    pub fn delete(&self, key: &K) {
        if let Some(previous) = self.backend.delete(key) {
            self.delta
                .down(vec![Message::Data(Rc::new(MapChange::Delete {
                    key: key.clone(),
                    previous,
                }
                    as MapChange<K, V>))]);
        }
    }

    pub fn delete_many(&self, keys: Vec<K>) {
        for key in keys {
            self.delete(&key);
        }
    }

    pub fn clear(&self) {
        let count = self.backend.clear();
        if count > 0 {
            self.delta.down(vec![Message::Data(Rc::new(
                MapChange::Clear { count } as MapChange<K, V>
            ))]);
        }
    }

    pub fn select<F>(&self, predicate: F) -> ReactiveView<MapChange<K, V>, BTreeMap<K, V>>
    where
        F: Fn(&V, &K) -> bool + 'static,
    {
        let predicate: MapSelectPredicate<K, V> = Rc::new(predicate);
        self.select_by(predicate)
    }

    pub fn select_by(
        &self,
        predicate: MapSelectPredicate<K, V>,
    ) -> ReactiveView<MapChange<K, V>, BTreeMap<K, V>> {
        if let Some((_, view)) = self
            .select_memo
            .borrow()
            .iter()
            .find(|(existing, _)| Rc::ptr_eq(existing, &predicate))
        {
            return view.clone();
        }
        let name = Some(
            self.graph
                .module_name(&format!("{}/select", self.id_prefix)),
        );
        let backend = self.backend.clone();
        let materialize_predicate = predicate.clone();
        let materialize = move || backend.selected_snapshot(&materialize_predicate);
        let memo = self.select_memo.clone();
        let dispose_predicate = predicate.clone();
        let view = light_reactive_view::<MapChange<K, V>, BTreeMap<K, V>, _>(
            &self.delta,
            &self.graph,
            ViewFactories {
                group: "reactiveMap.select",
                delta: "reactiveMap.select.delta",
                snapshot: "reactiveMap.select.snapshot",
            },
            name,
            materialize,
            Some(Box::new(move || {
                memo.borrow_mut()
                    .retain(|(existing, _)| !Rc::ptr_eq(existing, &dispose_predicate));
            })),
        );
        self.select_memo
            .borrow_mut()
            .push((predicate, view.clone()));
        view
    }

    pub fn dispose(&self) {
        let views = self
            .select_memo
            .borrow()
            .iter()
            .map(|(_, view)| view.clone())
            .collect::<Vec<_>>();
        for view in views {
            view.dispose();
        }
        self.select_memo.borrow_mut().clear();
    }
}

impl<C, S> Clone for ReactiveView<C, S> {
    fn clone(&self) -> Self {
        Self {
            delta: self.delta.clone(),
            snapshot: self.snapshot.clone(),
            snapshot_request: self.snapshot_request.clone(),
            disposed: self.disposed.clone(),
            dispose_action: self.dispose_action.clone(),
        }
    }
}

impl<C, S> ReactiveView<C, S> {
    pub fn dispose(&self) {
        if self.disposed.get() {
            return;
        }
        (self.dispose_action)();
        self.disposed.set(true);
    }
}

impl<T: Clone + 'static> ReactiveLog<T> {
    /// The graph that owns the collection's nodes.
    pub fn graph(&self) -> &Graph {
        &self.graph
    }

    pub fn new(graph: &Graph, initial: Vec<T>, options: ReactiveLogOptions) -> Self {
        let (backend, id_prefix, restorable, delta) = Self::start(graph, initial, &options);
        let snapshot_request = make_snapshot_request_node(
            graph,
            &id_prefix,
            "reactiveLog.snapshotRequest",
            restorable,
        );
        let snapshot = make_log_snapshot_node(
            graph,
            &id_prefix,
            vec![delta.erased(), snapshot_request.erased()],
            &backend,
            restorable,
        );
        Self {
            delta,
            snapshot,
            snapshot_request,
            backend,
            graph: graph.clone(),
            id_prefix,
            page_memo: Rc::new(RefCell::new(Vec::new())),
            disposers: Rc::new(RefCell::new(Vec::new())),
        }
    }

    /// What a collection starts with, built by its host or by a restore.
    fn start(
        graph: &Graph,
        initial: Vec<T>,
        options: &ReactiveLogOptions,
    ) -> Started<LogBackend<T>, LogChange<T>> {
        if matches!(options.max_size, Some(0)) {
            panic!("reactive_log: max_size must be a positive integer");
        }
        let backend = LogBackend::new(initial, options.max_size);
        let id_prefix = options
            .name
            .clone()
            .unwrap_or_else(|| graph.module_name("reactiveLog"));
        crate::graph::assert_local_name(&id_prefix);
        let restorable = options.name.is_some();
        let delta = make_log_delta_node::<T>(graph, &id_prefix, restorable, options.max_size);
        if restorable {
            let backend_for_checkpoint = backend.clone();
            register_backend_state_json(&delta, move || {
                vec_to_checkpoint_json(backend_for_checkpoint.snapshot())
            });
        }
        (backend, id_prefix, restorable, delta)
    }

    /// Builds the delta of a restored collection; its other nodes wait for their own turn.
    pub(crate) fn restore(graph: &Graph, initial: Vec<T>, options: ReactiveLogOptions) -> Core {
        let (backend, id_prefix, _, delta) = Self::start(graph, initial, &options);
        plan_snapshot(
            graph,
            &id_prefix,
            ["reactiveLog.snapshotRequest", "reactiveLog.snapshot"],
            move |graph, id_prefix, deps| {
                make_log_snapshot_node(graph, id_prefix, deps, &backend, true).erased()
            },
        );
        delta.erased()
    }

    pub fn len(&self) -> usize {
        self.backend.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn at(&self, index: isize) -> Option<T> {
        self.backend.at(index)
    }

    pub fn to_vec(&self) -> Vec<T> {
        self.backend.snapshot()
    }

    pub fn append(&self, value: T) {
        let trimmed = self.backend.append(value.clone());
        self.emit(LogChange::Append { value });
        self.emit_trimmed(trimmed);
    }

    pub fn append_many(&self, values: Vec<T>) {
        if values.is_empty() {
            return;
        }
        let trimmed = self.backend.append_many(&values);
        self.emit(LogChange::AppendMany { values });
        self.emit_trimmed(trimmed);
    }

    pub fn clear(&self) {
        let count = self.backend.clear();
        if count > 0 {
            self.emit(LogChange::Clear { count });
        }
    }

    pub fn trim_head(&self, n: usize) {
        let removed = self.backend.trim_head(n);
        self.emit_trimmed(removed);
    }

    pub fn tail(&self, n: usize) -> Node<Vec<T>> {
        let backend = self.backend.clone();
        self.graph.init_node(
            Operator::new("reactiveLog.tail", move |ctx| {
                let all = backend.snapshot();
                let start = all.len().saturating_sub(n);
                ctx.down(crate::protocol::data_wave([all[start..].to_vec()]));
            }),
            vec![self.delta.erased()],
            GraphNodeOpts::named(self.graph.module_name(&format!("{}/tail", self.id_prefix))),
        )
    }

    pub fn slice(&self, start: usize, stop: Option<usize>) -> Node<Vec<T>> {
        let backend = self.backend.clone();
        self.graph.init_node(
            Operator::new("reactiveLog.slice", move |ctx| {
                let all = backend.snapshot();
                let end = stop.unwrap_or(all.len()).min(all.len());
                let start = start.min(end);
                ctx.down(crate::protocol::data_wave([all[start..end].to_vec()]));
            }),
            vec![self.delta.erased()],
            GraphNodeOpts::named(self.graph.module_name(&format!("{}/slice", self.id_prefix))),
        )
    }

    pub fn page(&self, offset: usize, limit: usize) -> ReactiveView<LogChange<T>, Vec<T>> {
        let key = format!("{offset}:{limit}");
        if let Some((_, view)) = self
            .page_memo
            .borrow()
            .iter()
            .find(|(existing, _)| existing == &key)
        {
            return view.clone();
        }
        let name = Some(self.graph.module_name(&format!("{}/page", self.id_prefix)));
        let backend = self.backend.clone();
        let materialize = move || {
            let all = backend.snapshot();
            let start = offset.min(all.len());
            let end = offset.saturating_add(limit).min(all.len());
            all[start..end].to_vec()
        };
        let memo = self.page_memo.clone();
        let dispose_key = key.clone();
        let view = light_reactive_view::<LogChange<T>, Vec<T>, _>(
            &self.delta,
            &self.graph,
            ViewFactories {
                group: "reactiveLog.page",
                delta: "reactiveLog.page.delta",
                snapshot: "reactiveLog.page.snapshot",
            },
            name,
            materialize,
            Some(Box::new(move || {
                memo.borrow_mut()
                    .retain(|(existing, _)| existing != &dispose_key);
            })),
        );
        self.page_memo.borrow_mut().push((key, view.clone()));
        view
    }

    pub fn scan<A: Clone + 'static, F: Fn(A, &T) -> A + 'static>(
        &self,
        initial: A,
        step: F,
    ) -> Node<A> {
        let backend = self.backend.clone();
        self.graph.init_node(
            Operator::new("reactiveLog.scan", move |ctx| {
                let changes = ctx.dep(0).values::<LogChange<T>>();
                let appended = changes
                    .iter()
                    .map(|change| match change.as_ref() {
                        LogChange::Append { .. } => 1,
                        LogChange::AppendMany { values } => values.len(),
                        LogChange::TrimHead { .. } | LogChange::Clear { .. } => 0,
                    })
                    .sum::<usize>();
                let reset_change = changes.iter().any(|change| {
                    matches!(
                        change.as_ref(),
                        LogChange::TrimHead { .. } | LogChange::Clear { .. }
                    )
                });
                let previous = ctx.state_get::<LogScanState<A>>();
                let mut state = previous
                    .as_ref()
                    .map(|s| LogScanState {
                        acc: s.acc.clone(),
                        processed: s.processed,
                    })
                    .unwrap_or_else(|| LogScanState {
                        acc: initial.clone(),
                        processed: 0,
                    });
                let all = backend.snapshot();
                if reset_change || all.len() < state.processed {
                    state.acc = initial.clone();
                    state.processed = 0;
                }
                if appended > 0 && all.len() < state.processed.saturating_add(appended) {
                    ctx.state_set(state);
                    return;
                }
                for value in all.iter().skip(state.processed) {
                    state.acc = step(state.acc, value);
                }
                state.processed = all.len();
                let out = state.acc.clone();
                ctx.state_set(state);
                ctx.down(crate::protocol::data_wave([out]));
            }),
            vec![self.delta.erased()],
            GraphNodeOpts::named(self.graph.module_name(&format!("{}/scan", self.id_prefix))),
        )
    }

    pub fn attach(&self, src: &Node<T>) -> Disposer {
        let graph = &self.graph;
        let backend = self.backend.clone();
        let delta = self.delta.clone();
        let op = Operator::with_opts(
            "reactiveLog.bindSource",
            NodeOpts {
                ..NodeOpts::default()
            },
            move |ctx| {
                for value in ctx.dep(0).values::<T>() {
                    let value = (*value).clone();
                    let trimmed = backend.append(value.clone());
                    delta.down(vec![Message::Data(Rc::new(LogChange::Append { value }))]);
                    emit_log_trimmed(&delta, trimmed);
                }
            },
        );
        let mut opts = GraphNodeOpts::named(graph.module_name(&format!("{}/bind", self.id_prefix)));
        opts.meta
            .insert("kind".to_owned(), "collection_bind_source".to_owned());
        opts.meta
            .insert("collection".to_owned(), "reactiveLog".to_owned());
        let src_core = src.erased();
        let folder = graph.init_node::<LogChange<T>>(op, vec![src_core.clone()], opts);
        // The fold is held active, through the graph's retain, until it is disposed.
        let unsub = graph.hold(&folder);
        let slot = {
            let mut disposers = self.disposers.borrow_mut();
            let slot = disposers.len();
            disposers.push(Some(unsub));
            slot
        };
        let disposers = self.disposers.clone();
        let folder_for_dispose = folder.clone();
        Box::new(move || {
            // The bind ends: a new instance with no dependency detaches the source
            // (graphrefly-rs:D8).
            folder_for_dispose.replace(Vec::new(), |_| {}, crate::node::ReplaceOpts::default());
            if let Some(disposer) = disposers.borrow_mut().get_mut(slot).and_then(Option::take) {
                disposer();
            }
        })
    }

    pub fn dispose(&self) {
        let views = self
            .page_memo
            .borrow()
            .iter()
            .map(|(_, view)| view.clone())
            .collect::<Vec<_>>();
        for view in views {
            view.dispose();
        }
        self.page_memo.borrow_mut().clear();
        for disposer in self.disposers.borrow_mut().iter_mut() {
            if let Some(disposer) = disposer.take() {
                disposer();
            }
        }
    }

    fn emit(&self, change: LogChange<T>) {
        self.delta.down(vec![Message::Data(Rc::new(change))]);
    }

    fn emit_trimmed(&self, n: usize) {
        emit_log_trimmed(&self.delta, n);
    }
}

struct LogScanState<A> {
    acc: A,
    processed: usize,
}

pub fn reactive_list<T: Clone + 'static>(
    graph: &Graph,
    initial: Vec<T>,
    options: ReactiveListOptions,
) -> ReactiveList<T> {
    ReactiveList::new(graph, initial, options)
}

pub fn reactive_log<T: Clone + 'static>(
    graph: &Graph,
    initial: Vec<T>,
    options: ReactiveLogOptions,
) -> ReactiveLog<T> {
    ReactiveLog::new(graph, initial, options)
}

pub fn restore_reactive_list<T: Clone + 'static>(
    graph: &Graph,
    state: crate::storage::ReactiveListRestoreState<T>,
    options: ReactiveListOptions,
) -> crate::storage::StorageResult<ReactiveList<T>> {
    if state.kind != crate::storage::ReactiveCollectionKind::ReactiveList {
        return Err(crate::storage::StorageError::backend(
            "restore_reactive_list: restore state kind must be reactiveList",
        ));
    }
    Ok(ReactiveList::new(graph, state.state, options))
}

pub fn restore_reactive_log<T: Clone + 'static>(
    graph: &Graph,
    state: crate::storage::ReactiveLogRestoreState<T>,
    options: ReactiveLogOptions,
) -> crate::storage::StorageResult<ReactiveLog<T>> {
    if state.kind != crate::storage::ReactiveCollectionKind::ReactiveLog {
        return Err(crate::storage::StorageError::backend(
            "restore_reactive_log: restore state kind must be reactiveLog",
        ));
    }
    Ok(ReactiveLog::new(graph, state.state, options))
}

pub fn restore_reactive_map<K, V>(
    graph: &Graph,
    state: crate::storage::ReactiveMapRestoreState<K, V>,
    options: ReactiveMapOptions,
) -> crate::storage::StorageResult<ReactiveMap<K, V>>
where
    K: Clone + Ord + fmt::Debug + 'static,
    V: Clone + 'static,
{
    if state.kind != crate::storage::ReactiveCollectionKind::ReactiveMap {
        return Err(crate::storage::StorageError::backend(
            "restore_reactive_map: restore state kind must be reactiveMap",
        ));
    }
    assert_unique_restore_map_keys(&state.state)?;
    Ok(ReactiveMap::new(graph, state.state, options))
}

pub fn restore_reactive_index<K, S, V>(
    graph: &Graph,
    state: crate::storage::ReactiveIndexRestoreState<K, S, V>,
    options: ReactiveIndexOptions,
) -> crate::storage::StorageResult<ReactiveIndex<K, S, V>>
where
    K: Clone + Ord + fmt::Debug + 'static,
    S: Clone + Ord + 'static,
    V: Clone + 'static,
{
    if state.kind != crate::storage::ReactiveCollectionKind::ReactiveIndex {
        return Err(crate::storage::StorageError::backend(
            "restore_reactive_index: restore state kind must be reactiveIndex",
        ));
    }
    assert_unique_restore_index_primaries(&state.state)?;
    Ok(ReactiveIndex::new(graph, state.state, options))
}

pub fn reactive_index<K, S, V>(
    graph: &Graph,
    initial: Vec<IndexRow<K, S, V>>,
    options: ReactiveIndexOptions,
) -> ReactiveIndex<K, S, V>
where
    K: Clone + Ord + fmt::Debug + 'static,
    S: Clone + Ord + 'static,
    V: Clone + 'static,
{
    ReactiveIndex::new(graph, initial, options)
}

pub fn reactive_map<K, V>(
    graph: &Graph,
    initial: Vec<(K, V)>,
    options: ReactiveMapOptions,
) -> ReactiveMap<K, V>
where
    K: Clone + Ord + fmt::Debug + 'static,
    V: Clone + 'static,
{
    ReactiveMap::new(graph, initial, options)
}

pub fn merge_reactive_logs<T: Clone + 'static>(
    graph: &Graph,
    logs: Vec<ReactiveLog<T>>,
) -> Node<LogChange<T>> {
    let deps = logs
        .iter()
        .map(|log| log.delta.erased())
        .collect::<Vec<_>>();
    graph.init_node(
        Operator::new("mergeReactiveLogs", move |ctx| {
            let mut emitted = Vec::new();
            for i in 0..logs.len() {
                for change in ctx.dep(i).values::<LogChange<T>>() {
                    emitted.push((*change).clone());
                }
            }
            ctx.down(crate::protocol::data_wave(emitted));
        }),
        deps,
        GraphNodeOpts::named(graph.module_name("mergeReactiveLogs")),
    )
}

pub fn scan_log<T: Clone + 'static, A: Clone + 'static, F: Fn(A, &T) -> A + 'static>(
    log: &ReactiveLog<T>,
    initial: A,
    step: F,
) -> Node<A> {
    log.scan(initial, step)
}

fn make_delta_node<T: Clone + 'static>(
    graph: &Graph,
    id_prefix: &str,
    restorable: bool,
    max_size: Option<usize>,
) -> Node<ListChange<T>> {
    checkpoint_helper(graph.empty_source(
        "reactiveList.delta",
        collection_node_opts_with_restore_config(
            id_prefix,
            "delta",
            "collection_delta",
            "reactiveList.delta",
            restorable,
            max_size.map(|max_size| json!({ "maxSize": max_size })),
        ),
    ))
}

fn make_log_delta_node<T: Clone + 'static>(
    graph: &Graph,
    id_prefix: &str,
    restorable: bool,
    max_size: Option<usize>,
) -> Node<LogChange<T>> {
    checkpoint_helper(graph.empty_source(
        "reactiveLog.delta",
        collection_node_opts_with_restore_config(
            id_prefix,
            "delta",
            "collection_delta",
            "reactiveLog.delta",
            restorable,
            max_size.map(|max_size| json!({ "maxSize": max_size })),
        ),
    ))
}

fn make_index_delta_node<K: Clone + Ord + 'static, S: Clone + Ord + 'static, V: Clone + 'static>(
    graph: &Graph,
    id_prefix: &str,
    restorable: bool,
) -> Node<IndexChange<K, S, V>> {
    checkpoint_helper(graph.empty_source(
        "reactiveIndex.delta",
        collection_node_opts(
            id_prefix,
            "delta",
            "collection_delta",
            "reactiveIndex.delta",
            restorable,
        ),
    ))
}

fn make_map_delta_node<K: Clone + Ord + 'static, V: Clone + 'static>(
    graph: &Graph,
    id_prefix: &str,
    restorable: bool,
) -> Node<MapChange<K, V>> {
    checkpoint_helper(graph.empty_source(
        "reactiveMap.delta",
        collection_node_opts(
            id_prefix,
            "delta",
            "collection_delta",
            "reactiveMap.delta",
            restorable,
        ),
    ))
}

fn make_snapshot_node<T: Clone + 'static>(
    graph: &Graph,
    id_prefix: &str,
    deps: Vec<Core>,
    backend: &ListBackend<T>,
    restorable: bool,
) -> Node<Vec<T>> {
    let backend = backend.clone();
    let op = Operator::with_opts(
        "reactiveList.snapshot",
        NodeOpts {
            quiet: true,
            ..NodeOpts::default()
        },
        move |ctx| {
            if requested::<()>(ctx, 1).is_none() {
                return;
            }
            let version = backend.version();
            let last = ctx.state_get::<u64>().map(|v| *v);
            if last == Some(version) {
                return;
            }
            ctx.state_set(version);
            ctx.down(crate::protocol::data_wave([backend.snapshot()]));
        },
    );
    checkpoint_helper(graph.init_node(
        op,
        deps,
        collection_node_opts(
            id_prefix,
            "snapshot",
            "collection_snapshot",
            "reactiveList.snapshot",
            restorable,
        ),
    ))
}

fn make_log_snapshot_node<T: Clone + 'static>(
    graph: &Graph,
    id_prefix: &str,
    deps: Vec<Core>,
    backend: &LogBackend<T>,
    restorable: bool,
) -> Node<Vec<T>> {
    let backend = backend.clone();
    let op = Operator::with_opts(
        "reactiveLog.snapshot",
        NodeOpts {
            quiet: true,
            ..NodeOpts::default()
        },
        move |ctx| {
            if requested::<()>(ctx, 1).is_none() {
                return;
            }
            let version = backend.version();
            let last = ctx.state_get::<u64>().map(|v| *v);
            if last == Some(version) {
                return;
            }
            ctx.state_set(version);
            ctx.down(crate::protocol::data_wave([backend.snapshot()]));
        },
    );
    checkpoint_helper(graph.init_node(
        op,
        deps,
        collection_node_opts(
            id_prefix,
            "snapshot",
            "collection_snapshot",
            "reactiveLog.snapshot",
            restorable,
        ),
    ))
}

fn make_index_snapshot_node<
    K: Clone + Ord + 'static,
    S: Clone + Ord + 'static,
    V: Clone + 'static,
>(
    graph: &Graph,
    id_prefix: &str,
    deps: Vec<Core>,
    backend: &IndexBackend<K, S, V>,
    restorable: bool,
) -> Node<Vec<IndexRow<K, S, V>>> {
    let backend = backend.clone();
    let op = Operator::with_opts(
        "reactiveIndex.snapshot",
        NodeOpts {
            quiet: true,
            ..NodeOpts::default()
        },
        move |ctx| {
            if requested::<()>(ctx, 1).is_none() {
                return;
            }
            let version = backend.version();
            let last = ctx.state_get::<u64>().map(|v| *v);
            if last == Some(version) {
                return;
            }
            ctx.state_set(version);
            ctx.down(crate::protocol::data_wave([backend.snapshot()]));
        },
    );
    checkpoint_helper(graph.init_node(
        op,
        deps,
        collection_node_opts(
            id_prefix,
            "snapshot",
            "collection_snapshot",
            "reactiveIndex.snapshot",
            restorable,
        ),
    ))
}

fn make_map_snapshot_node<K: Clone + Ord + 'static, V: Clone + 'static>(
    graph: &Graph,
    id_prefix: &str,
    deps: Vec<Core>,
    backend: &MapBackend<K, V>,
    restorable: bool,
) -> Node<BTreeMap<K, V>> {
    let backend = backend.clone();
    let op = Operator::with_opts(
        "reactiveMap.snapshot",
        NodeOpts {
            quiet: true,
            ..NodeOpts::default()
        },
        move |ctx| {
            if requested::<()>(ctx, 1).is_none() {
                return;
            }
            let version = backend.version();
            let last = ctx.state_get::<u64>().map(|v| *v);
            if last == Some(version) {
                return;
            }
            ctx.state_set(version);
            ctx.down(crate::protocol::data_wave([backend.snapshot()]));
        },
    );
    checkpoint_helper(graph.init_node(
        op,
        deps,
        collection_node_opts(
            id_prefix,
            "snapshot",
            "collection_snapshot",
            "reactiveMap.snapshot",
            restorable,
        ),
    ))
}

fn node_name(prefix: &str, suffix: &str) -> String {
    format!("{prefix}/{suffix}")
}

/// The request state a collection snapshot declares as its dependency
/// (graphrefly-rs:D1 (1)).
fn make_snapshot_request_node(
    graph: &Graph,
    id_prefix: &str,
    restore_ref: &str,
    restorable: bool,
) -> State<()> {
    // A host's recipe may build the whole collection after a restore has built its request.
    if let Some(built) = graph.built_member(&node_name(id_prefix, "snapshotRequest")) {
        return State::from_node(Node::from_core(built));
    }
    let request = graph.state_empty_opts(collection_node_opts(
        id_prefix,
        "snapshotRequest",
        "collection_snapshot_request",
        restore_ref,
        restorable,
    ));
    register_collection_checkpoint_helper(&request.erased());
    request
}

/// What a collection starts with: its backend, its name, whether it has recipes, its delta.
type Started<B, C> = (B, String, bool, Node<C>);

/// Each collection's recipes of its request and of its delta, whose turn builds the collection.
pub(crate) const REQUEST_AND_DELTA_REFS: [[&str; 2]; 4] = [
    ["reactiveList.snapshotRequest", "reactiveList.delta"],
    ["reactiveLog.snapshotRequest", "reactiveLog.delta"],
    ["reactiveMap.snapshotRequest", "reactiveMap.delta"],
    ["reactiveIndex.snapshotRequest", "reactiveIndex.delta"],
];

/// Gives a restore how to build a collection's request. It holds nothing of the collection's
/// backend, so its turn may come before the collection's.
pub(crate) fn plan_request(graph: &Graph, id_prefix: &str, ref_: &'static str) {
    let prefix = id_prefix.to_owned();
    graph.plan_member(
        node_name(id_prefix, "snapshotRequest"),
        MemberPlan {
            ref_,
            build: Rc::new(move |graph| {
                Some(make_snapshot_request_node(graph, &prefix, ref_, true).erased())
            }),
        },
    );
}

/// Gives a restore how to build a collection's request and snapshot, each when its turn
/// in the checkpoint's order comes: a snapshot replaced by another definition is then
/// built by that one's recipe alone.
fn plan_snapshot(
    graph: &Graph,
    id_prefix: &str,
    [request_ref, snapshot_ref]: [&'static str; 2],
    snapshot: impl Fn(&Graph, &str, Vec<Core>) -> Core + 'static,
) {
    plan_request(graph, id_prefix, request_ref);
    let prefix = id_prefix.to_owned();
    graph.plan_member(
        node_name(id_prefix, "snapshot"),
        MemberPlan {
            ref_: snapshot_ref,
            build: Rc::new(move |graph| {
                let at = |member| Some(graph.find(&node_name(&prefix, member))?.core());
                let deps = vec![at("delta")?, at("snapshotRequest")?];
                Some(snapshot(graph, &prefix, deps))
            }),
        },
    );
}

fn checkpoint_helper<T: 'static>(node: Node<T>) -> Node<T> {
    register_collection_checkpoint_helper(&node.erased());
    node
}

fn collection_node_opts(
    id_prefix: &str,
    suffix: &str,
    kind: &str,
    restore_ref: &str,
    restorable: bool,
) -> GraphNodeOpts {
    collection_node_opts_with_restore_config(id_prefix, suffix, kind, restore_ref, restorable, None)
}

fn collection_node_opts_with_restore_config(
    id_prefix: &str,
    suffix: &str,
    kind: &str,
    restore_ref: &str,
    restorable: bool,
    config: Option<Value>,
) -> GraphNodeOpts {
    let mut opts = GraphNodeOpts::named(node_name(id_prefix, suffix));
    opts.meta.insert("kind".to_owned(), kind.to_owned());
    if restorable {
        let restore = RestoreFactoryMeta::registry_ref(restore_ref);
        opts.restore = Some(match config {
            Some(config) => restore.with_config(config),
            None => restore,
        });
    }
    opts
}

fn register_backend_state_json<T, F>(node: &Node<T>, snapshot: F)
where
    T: 'static,
    F: Fn() -> Result<Value, String> + 'static,
{
    register_backend_state_contributor(&node.erased(), Rc::new(move |_path| snapshot()));
}

fn vec_to_checkpoint_json<T: Clone + 'static>(values: Vec<T>) -> Result<Value, String> {
    values
        .iter()
        .map(any_to_checkpoint_json)
        .collect::<Result<Vec<_>, _>>()
        .map(Value::Array)
}

fn map_entries_to_checkpoint_json<K: Clone + 'static, V: Clone + 'static>(
    entries: Vec<(K, V)>,
) -> Result<Value, String> {
    entries
        .iter()
        .map(|(key, value)| {
            Ok(Value::Array(vec![
                any_to_checkpoint_json(key)?,
                any_to_checkpoint_json(value)?,
            ]))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Value::Array)
}

fn index_rows_to_checkpoint_json<K: Clone + 'static, S: Clone + 'static, V: Clone + 'static>(
    rows: Vec<IndexRow<K, S, V>>,
) -> Result<Value, String> {
    rows.iter()
        .map(|row| {
            let mut out = serde_json::Map::new();
            out.insert("primary".to_owned(), any_to_checkpoint_json(&row.primary)?);
            out.insert(
                "secondary".to_owned(),
                any_to_checkpoint_json(&row.secondary)?,
            );
            out.insert("value".to_owned(), any_to_checkpoint_json(&row.value)?);
            Ok(Value::Object(out))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Value::Array)
}

/// A collection item as checkpoint JSON, through the registered checkpoint encoders and
/// the built-in types as every other saved value (graphrefly-rs:D25 (1)), plus a
/// `&'static str`, which a collection of string literals holds.
fn any_to_checkpoint_json<T: 'static>(value: &T) -> Result<Value, String> {
    let any = value as &dyn Any;
    if let Some(v) = any.downcast_ref::<&'static str>() {
        return Ok(Value::String((*v).to_owned()));
    }
    crate::checkpoint::value_json(any, "collection item")
        .map_err(|_| "collection backend value is not strict JSON compatible (D160)".to_owned())
}

fn assert_unique_restore_map_keys<K: 'static, V>(
    entries: &[(K, V)],
) -> crate::storage::StorageResult<()> {
    let mut seen = Vec::<Vec<u8>>::new();
    for (index, (key, _)) in entries.iter().enumerate() {
        let id = restore_json_identity(key)?;
        if seen.iter().any(|existing| existing == &id) {
            return Err(crate::storage::StorageError::backend(format!(
                "restore_reactive_map: entry {index} duplicates an earlier strict-JSON key"
            )));
        }
        seen.push(id);
    }
    Ok(())
}

fn assert_unique_restore_index_primaries<K: 'static, S, V>(
    rows: &[IndexRow<K, S, V>],
) -> crate::storage::StorageResult<()> {
    let mut seen = Vec::<Vec<u8>>::new();
    for (index, row) in rows.iter().enumerate() {
        let id = restore_json_identity(&row.primary)?;
        if seen.iter().any(|existing| existing == &id) {
            return Err(crate::storage::StorageError::backend(format!(
                "restore_reactive_index: row {index} duplicates an earlier strict-JSON primary"
            )));
        }
        seen.push(id);
    }
    Ok(())
}

fn restore_json_identity<T: 'static>(value: &T) -> crate::storage::StorageResult<Vec<u8>> {
    let json = any_to_checkpoint_json(value).map_err(crate::storage::StorageError::backend)?;
    crate::json::strict_canonical_json_bytes(&json)
        .map_err(|err| crate::storage::StorageError::backend(format!("restore_reactive_*: {err}")))
}

fn light_reactive_view<C: Clone + 'static, S: Clone + 'static, F: Fn() -> S + 'static>(
    parent_delta: &Node<C>,
    graph: &Graph,
    factories: ViewFactories,
    name: Option<String>,
    materialize_snapshot: F,
    on_dispose: Option<ViewDisposeHook>,
) -> ReactiveView<C, S> {
    let group = crate::topology::group_opts(
        graph,
        TopologyGroupOptions::named(name.clone().unwrap_or_else(|| factories.group.to_owned())),
    );
    let delta_op = Operator::with_opts(
        factories.delta,
        NodeOpts {
            ..NodeOpts::default()
        },
        move |ctx| {
            let mut emitted = Vec::new();
            for change in ctx.dep(0).values::<C>() {
                emitted.push((*change).clone());
            }
            ctx.down(crate::protocol::data_wave(emitted));
        },
    );
    let delta = {
        let mut opts =
            graph_node_opts_with_optional_name(name.as_ref().map(|n| format!("{n}/delta")));
        opts.meta
            .insert("kind".to_owned(), "collection_view_delta".to_owned());
        opts.meta
            .insert("factory".to_owned(), factories.group.to_owned());
        group.init_node(delta_op, vec![parent_delta.erased()], opts)
    };
    let snapshot_request: State<()> = {
        let mut opts = graph_node_opts_with_optional_name(
            name.as_ref().map(|n| format!("{n}/snapshotRequest")),
        );
        opts.meta.insert(
            "kind".to_owned(),
            "collection_view_snapshot_request".to_owned(),
        );
        opts.meta
            .insert("factory".to_owned(), factories.group.to_owned());
        group.state_empty_opts(opts)
    };
    let snapshot_op = Operator::with_opts(
        factories.snapshot,
        NodeOpts {
            quiet: true,
            ..NodeOpts::default()
        },
        move |ctx| {
            if requested::<()>(ctx, 1).is_none() {
                return;
            }
            ctx.down(crate::protocol::data_wave([materialize_snapshot()]));
        },
    );
    let snapshot_deps = vec![delta.erased(), snapshot_request.erased()];
    let snapshot = {
        let mut opts =
            graph_node_opts_with_optional_name(name.as_ref().map(|n| format!("{n}/snapshot")));
        opts.meta
            .insert("kind".to_owned(), "collection_view_snapshot".to_owned());
        opts.meta
            .insert("factory".to_owned(), factories.group.to_owned());
        group.init_node(snapshot_op, snapshot_deps, opts)
    };
    for core in [delta.erased(), snapshot_request.erased(), snapshot.erased()] {
        register_collection_checkpoint_helper(&core);
    }
    let group_for_dispose = group;
    let on_dispose = Rc::new(RefCell::new(on_dispose));
    let dispose_action = Rc::new(move || {
        group_for_dispose.release_with_reason(factories.group);
        if let Some(on_dispose) = on_dispose.borrow_mut().take() {
            on_dispose();
        }
    });
    ReactiveView {
        delta,
        snapshot,
        snapshot_request,
        disposed: Rc::new(Cell::new(false)),
        dispose_action,
    }
}

fn graph_node_opts_with_optional_name(name: Option<String>) -> GraphNodeOpts {
    match name {
        Some(name) => GraphNodeOpts::named(name),
        None => GraphNodeOpts::default(),
    }
}

fn emit_trimmed<T: Clone + 'static>(
    backend: &ListBackend<T>,
    delta: &Node<ListChange<T>>,
    max_size: Option<usize>,
) {
    let n = backend.enforce_max_size(max_size);
    if n > 0 {
        delta.down(vec![Message::Data(Rc::new(ListChange::<T>::TrimHead {
            n,
        }))]);
    }
}

fn emit_log_trimmed<T: Clone + 'static>(delta: &Node<LogChange<T>>, n: usize) {
    if n > 0 {
        delta.down(vec![Message::Data(Rc::new(LogChange::<T>::TrimHead { n }))]);
    }
}

fn normalize_read_index(index: isize, len: usize) -> Option<usize> {
    let len = isize::try_from(len).ok()?;
    let i = if index >= 0 { index } else { len + index };
    (i >= 0 && i < len).then_some(i as usize)
}

fn trim_head_overflow<T>(buf: &mut Vec<T>, max_size: Option<usize>) -> usize {
    let Some(max_size) = max_size else {
        return 0;
    };
    assert!(max_size > 0, "max_size must be a positive integer");
    if buf.len() <= max_size {
        return 0;
    }
    let removed = buf.len() - max_size;
    buf.drain(0..removed);
    removed
}
