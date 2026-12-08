//! Free-standing operator factories (D6/D24/D40) and the transform, accumulate,
//! compare, select, merge and gate operators of the root contracts (graphrefly:D813,
//! graphrefly-rs:D19).
//!
//! Operators are graph-layer node sugar, not verbs and not conformance parity.
//! Each factory is a Rust-native ctx-body plus the real factory name used by
//! `describe`; graph-bound construction goes through `Graph::init_node`.
//!
//! Each operator is written from its contract at the pinned root
//! (`operators/contracts.jsonl`, read with O-common@2) following the root's reference
//! (`reference/operators/*.mjs`). What a contract leaves to O-common is what the
//! kernel does under the node's policies. Progress is private state, which lasts for
//! one activation (R-lifetime) and is JSON a checkpoint carries (R-checkpoint,
//! graphrefly-rs:D19 (3)): a restored operator gets its state back as
//! `serde_json::Value`, and the values it held as `serde_json::Value`s.

use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::rc::Rc;

use serde_json::Value;

use crate::ctx::{Ctx, DepTerminal, DepView};
use crate::graph::RestoreFactoryMeta;
use crate::node::{Core, GraphKernel, Node, NodeOpts, Policy};
use crate::protocol::{AnyValue, Message, Wave};

/// What an operator's `declare` makes of the inputs it is given: the node's declared
/// dependencies, its function and its recipe (as graphrefly-ts's `declare`).
pub(crate) struct Declared {
    pub(crate) deps: Vec<Core>,
    pub(crate) body: Rc<dyn Fn(&Ctx)>,
    pub(crate) recipe: Option<RestoreFactoryMeta>,
}

type DeclareFn = dyn Fn(&[Core]) -> Declared;

/// A free-standing operator/source definition.
pub struct Operator<T> {
    pub factory: &'static str,
    pub body: Rc<dyn Fn(&Ctx)>,
    pub opts: NodeOpts,
    /// The recipe a node built from this operator carries when its caller gives none,
    /// so a checkpoint can rebuild it from the built-in registry (R-checkpoint@1).
    pub(crate) recipe: Option<crate::graph::RestoreFactoryMeta>,
    arity: Option<usize>,
    /// The fewest inputs the operator takes.
    min_inputs: usize,
    /// Whether its inputs must be distinct nodes (O-common@2).
    distinct: bool,
    /// Builds the node from its inputs, for an operator whose declared dependencies
    /// are not the inputs it is given (concat).
    declare: Option<Rc<DeclareFn>>,
    /// Why a checkpoint does not carry a node of this operator, if it does not: not
    /// a recipe (graphrefly-rs:D27).
    not_restorable: Option<&'static str>,
    _t: PhantomData<fn() -> T>,
}

impl<T> Clone for Operator<T> {
    fn clone(&self) -> Self {
        Self {
            factory: self.factory,
            body: self.body.clone(),
            opts: self.opts.clone(),
            recipe: self.recipe.clone(),
            arity: self.arity,
            min_inputs: self.min_inputs,
            distinct: self.distinct,
            declare: self.declare.clone(),
            not_restorable: self.not_restorable,
            _t: PhantomData,
        }
    }
}

impl<T> Operator<T> {
    pub fn new(factory: &'static str, body: impl Fn(&Ctx) + 'static) -> Self {
        Self::with_opts(factory, NodeOpts::default(), body)
    }

    pub fn with_opts(
        factory: &'static str,
        mut opts: NodeOpts,
        body: impl Fn(&Ctx) + 'static,
    ) -> Self {
        if opts.factory.is_none() {
            opts.factory = Some(factory.to_owned());
        }
        Self {
            factory,
            body: Rc::new(body),
            opts,
            recipe: None,
            arity: None,
            min_inputs: 0,
            distinct: false,
            declare: None,
            not_restorable: None,
            _t: PhantomData,
        }
    }

    /// A built-in with a fixed number of initial dependencies.
    pub(crate) fn fixed(
        factory: &'static str,
        arity: usize,
        opts: NodeOpts,
        body: impl Fn(&Ctx) + 'static,
    ) -> Self {
        let mut op = Self::with_opts(factory, opts, body);
        op.arity = Some(arity);
        op
    }

    /// This operator with the recipe `ref_` (and `config`), which the built-in
    /// restore registry rebuilds.
    pub(crate) fn with_recipe(mut self, ref_: &str, config: Option<serde_json::Value>) -> Self {
        self.recipe = Some(crate::graph::RestoreFactoryMeta {
            ref_: ref_.to_owned(),
            config,
        });
        self
    }

    /// This operator as one a checkpoint does not carry, for `reason` (a live
    /// connection, state held outside the graph): its node gets no recipe, so a graph
    /// that requires one refuses it when it is built, and capture refuses it with
    /// `not restorable: <id>: <reason>` unless the caller gives it a recipe
    /// (graphrefly-rs:D25 (4), D27).
    pub(crate) fn not_restorable(mut self, reason: &'static str) -> Self {
        self.not_restorable = Some(reason);
        self
    }

    /// This operator over exactly `arity` inputs.
    pub(crate) fn with_arity(mut self, arity: usize) -> Self {
        self.arity = Some(arity);
        self
    }

    /// This operator over at least `min` inputs, which must be distinct nodes
    /// (O-common@2: one given twice is refused when the operator is built).
    pub(crate) fn over_distinct(mut self, min: usize) -> Self {
        self.min_inputs = min;
        self.distinct = true;
        self
    }

    /// This operator with `declare` building its node from the inputs it is given.
    pub(crate) fn with_declare(mut self, declare: impl Fn(&[Core]) -> Declared + 'static) -> Self {
        self.declare = Some(Rc::new(declare));
        self
    }

    /// Why the operator is not built over `inputs`, if it is not: a number of inputs it
    /// does not take, or one given twice where its inputs must be distinct nodes
    /// (O-common@2). `same` says whether two inputs are one node. Building the operator
    /// panics with the reason; a restore refuses the node with it.
    pub(crate) fn refuses_inputs<I>(
        &self,
        inputs: &[I],
        same: impl Fn(&I, &I) -> bool,
    ) -> Option<String> {
        let factory = self.factory;
        if let Some(arity) = self.arity.filter(|arity| inputs.len() != *arity) {
            return Some(format!("{factory}: expected {arity} dependencies"));
        }
        if inputs.len() < self.min_inputs {
            let min = self.min_inputs;
            return Some(format!("{factory}: expected at least {min} dependencies"));
        }
        let twice = |i: usize| inputs[..i].iter().any(|earlier| same(earlier, &inputs[i]));
        if self.distinct && (1..inputs.len()).any(twice) {
            return Some(format!("{factory}: its inputs are distinct nodes"));
        }
        None
    }

    /// The same operator, typed as sending `U`: its function is type-erased, so only
    /// the handle's type changes (the built-in restore registry builds over JSON).
    pub(crate) fn retype<U>(self) -> Operator<U> {
        Operator {
            factory: self.factory,
            body: self.body,
            opts: self.opts,
            recipe: self.recipe,
            arity: self.arity,
            min_inputs: self.min_inputs,
            distinct: self.distinct,
            declare: self.declare,
            not_restorable: self.not_restorable,
            _t: PhantomData,
        }
    }
}

// ---------------------------------------------------------------------------
// Private state a checkpoint carries
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Field {
    Json(Value),
    Values(Vec<AnyValue>),
    Lists(Vec<Vec<AnyValue>>),
}

/// An operator's private state: named fields, each JSON or values the operator
/// received, which a checkpoint saves as one JSON object (graphrefly-rs:D19 (3)). A
/// restored operator's state comes back as that object, its values as
/// `serde_json::Value`s.
#[derive(Clone, Default)]
pub(crate) struct Saved(BTreeMap<String, Field>);

impl Saved {
    /// The operator's state in this lifetime: its own, or the JSON a restore gave it.
    pub(crate) fn load(ctx: &Ctx) -> Option<Self> {
        if let Some(saved) = ctx.state_get::<Saved>() {
            return Some((*saved).clone());
        }
        let restored = ctx.state_get::<Value>()?;
        let fields = restored.as_object()?;
        Some(Saved(
            fields
                .iter()
                .map(|(k, v)| (k.clone(), Field::Json(v.clone())))
                .collect(),
        ))
    }

    /// Sets this as the lifetime's private state.
    pub(crate) fn save(self, ctx: &Ctx) {
        static ENCODER: std::sync::Once = std::sync::Once::new();
        ENCODER.call_once(|| {
            crate::checkpoint::register_checkpoint_json_encoder::<Saved>(|saved, path| {
                saved.to_json(path)
            });
        });
        ctx.state_set(self);
    }

    pub(crate) fn json(&self, key: &str) -> Option<&Value> {
        match self.0.get(key)? {
            Field::Json(v) => Some(v),
            _ => None,
        }
    }

    pub(crate) fn set_json(&mut self, key: &str, value: Value) {
        self.0.insert(key.to_owned(), Field::Json(value));
    }

    pub(crate) fn values(&self, key: &str) -> Vec<AnyValue> {
        match self.0.get(key) {
            Some(Field::Values(values)) => values.clone(),
            Some(Field::Json(Value::Array(items))) => items.iter().map(json_value).collect(),
            _ => Vec::new(),
        }
    }

    pub(crate) fn set_values(&mut self, key: &str, values: Vec<AnyValue>) {
        self.0.insert(key.to_owned(), Field::Values(values));
    }

    pub(crate) fn lists(&self, key: &str) -> Vec<Vec<AnyValue>> {
        match self.0.get(key) {
            Some(Field::Lists(lists)) => lists.clone(),
            Some(Field::Json(Value::Array(lists))) => lists
                .iter()
                .map(|list| {
                    list.as_array()
                        .map(|items| items.iter().map(json_value).collect())
                        .unwrap_or_default()
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    pub(crate) fn set_lists(&mut self, key: &str, lists: Vec<Vec<AnyValue>>) {
        self.0.insert(key.to_owned(), Field::Lists(lists));
    }

    fn to_json(&self, path: &str) -> crate::checkpoint::GraphRestoreResult<Value> {
        let list = |values: &[AnyValue], at: &str| {
            values
                .iter()
                .enumerate()
                .map(|(i, v)| crate::checkpoint::value_json(v.as_ref(), &format!("{at}[{i}]")))
                .collect::<crate::checkpoint::GraphRestoreResult<Vec<_>>>()
                .map(Value::Array)
        };
        let mut out = serde_json::Map::new();
        for (key, field) in &self.0 {
            let at = format!("{path}.{key}");
            let value = match field {
                Field::Json(v) => v.clone(),
                Field::Values(values) => list(values, &at)?,
                Field::Lists(lists) => lists
                    .iter()
                    .enumerate()
                    .map(|(i, l)| list(l, &format!("{at}[{i}]")))
                    .collect::<crate::checkpoint::GraphRestoreResult<Vec<_>>>()
                    .map(Value::Array)?,
            };
            out.insert(key.clone(), value);
        }
        Ok(Value::Object(out))
    }
}

fn json_value(v: &Value) -> AnyValue {
    Rc::new(v.clone())
}

fn is<A: 'static, B: 'static>() -> bool {
    TypeId::of::<A>() == TypeId::of::<B>()
}

/// A JSON value read back as a `T`, for the JSON a restore brings back: a
/// `serde_json::Value`, or a string, bool or number of that type.
pub(crate) fn json_as<T: Clone + 'static>(v: &Value) -> Option<T> {
    if let Some(t) = (v as &dyn Any).downcast_ref::<T>() {
        return Some(t.clone());
    }
    let any: Box<dyn Any> = if is::<T, String>() {
        Box::new(v.as_str()?.to_owned())
    } else if is::<T, bool>() {
        Box::new(v.as_bool()?)
    } else if is::<T, i64>() {
        Box::new(v.as_i64()?)
    } else if is::<T, i32>() {
        Box::new(i32::try_from(v.as_i64()?).ok()?)
    } else if is::<T, u64>() {
        Box::new(v.as_u64()?)
    } else if is::<T, u32>() {
        Box::new(u32::try_from(v.as_u64()?).ok()?)
    } else if is::<T, usize>() {
        Box::new(usize::try_from(v.as_u64()?).ok()?)
    } else if is::<T, f64>() {
        Box::new(v.as_f64()?)
    } else {
        return None;
    };
    any.downcast::<T>().ok().map(|b| *b)
}

/// A held value as a `T`: one the operator received, or the JSON a restore gave back.
pub(crate) fn typed<T: Clone + 'static>(v: &AnyValue) -> Option<Rc<T>> {
    if let Ok(t) = v.clone().downcast::<T>() {
        return Some(t);
    }
    v.downcast_ref::<Value>()
        .and_then(json_as::<T>)
        .map(Rc::new)
}

/// A value list's encoder: a `Vec<T>` an operator sends is JSON when each `T` is.
pub(crate) fn register_list_encoder<T: 'static>() {
    crate::checkpoint::register_checkpoint_json_encoder::<Vec<T>>(|list, path| {
        list.iter()
            .enumerate()
            .map(|(i, v)| crate::checkpoint::value_json(v, &format!("{path}[{i}]")))
            .collect::<crate::checkpoint::GraphRestoreResult<Vec<_>>>()
            .map(Value::Array)
    });
}

/// A pair's encoder: an `(S, S)` pairwise sends is the JSON list of its two values.
fn register_pair_encoder<S: 'static>() {
    crate::checkpoint::register_checkpoint_json_encoder::<(S, S)>(|(a, b), path| {
        Ok(Value::Array(vec![
            crate::checkpoint::value_json(a, &format!("{path}[0]"))?,
            crate::checkpoint::value_json(b, &format!("{path}[1]"))?,
        ]))
    });
}

/// Whether this run is the first of the lifetime: the one that finds no private state,
/// or, in a restored node, the one handed the seed's note (the reference's
/// `activationRun`).
pub(crate) fn activation_run(ctx: &Ctx) -> bool {
    (ctx.state_get::<Saved>().is_none() && ctx.state_get::<Value>().is_none()) || ctx.seed.is_some()
}

/// A counting operator's count: its private state, a `usize`, or the JSON number a
/// restored instance holds (restored private state is JSON, graphrefly-rs:D9).
fn saved_count(ctx: &Ctx) -> usize {
    ctx.state_get::<usize>().map(|v| *v).unwrap_or_else(|| {
        ctx.state_get::<serde_json::Value>()
            .and_then(|v| v.as_u64())
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(0)
    })
}

/// A typed accumulator or value of the lifetime: its own, or the JSON a restore gave.
fn saved_value<T: Clone + 'static>(ctx: &Ctx) -> Option<T> {
    ctx.state_get::<T>()
        .map(|v| (*v).clone())
        .or_else(|| ctx.state_get::<Value>().and_then(|v| json_as::<T>(&v)))
}

pub(crate) fn completed(dep: &DepView<'_>) -> bool {
    matches!(dep.terminal(), Some(DepTerminal::Complete))
}

/// The ERROR of the first input, in declared order, that ended with one in this run.
pub(crate) fn first_error(ctx: &Ctx) -> Option<Message<AnyValue>> {
    ctx.deps().find_map(|d| match d.terminal() {
        Some(DepTerminal::Error(e)) => Some(Message::Error(e.clone())),
        _ => None,
    })
}

/// Whether the input delivered DATA in this run.
pub(crate) fn delivered(dep: &DepView<'_>) -> bool {
    dep.raw_waves().iter().any(|w| !w.is_empty())
}

/// Each of the input's arrays that holds a `T`, sent as it came.
pub(crate) fn send_arrays<T: 'static>(ctx: &Ctx, dep: &DepView<'_>) {
    for wave in dep.waves::<T>() {
        if !wave.is_empty() {
            ctx.down(
                wave.into_iter()
                    .map(|v| Message::Data(v as AnyValue))
                    .collect(),
            );
        }
    }
}

/// A node of `op` in `kernel` with the id `id` (or a generated one) and a restore's seed.
pub(crate) fn init_node_with<T: 'static>(
    op: Operator<T>,
    kernel: &GraphKernel,
    id: Option<String>,
    deps: Vec<Core>,
    caller_opts: NodeOpts,
    seed: Option<crate::node::NodeSeed>,
) -> Node<T> {
    if let Some(reason) = op.refuses_inputs(&deps, Core::ptr_eq) {
        panic!("{reason}");
    }
    let mut opts = merge_node_opts(&op.opts, caller_opts);
    if opts.factory.is_none() {
        opts.factory = Some(op.factory.to_owned());
    }
    let (deps, body) = match &op.declare {
        Some(declare) => {
            let declared = declare(&deps);
            if opts.recipe.is_none() {
                opts.recipe = declared.recipe.as_ref().map(RestoreFactoryMeta::to_recipe);
            }
            (declared.deps, declared.body)
        }
        None => (deps, op.body.clone()),
    };
    let node = kernel.node(id, deps, opts, body, None, seed);
    if let Some(reason) = op.not_restorable {
        node.erased().set_not_restorable(reason);
    }
    node
}

// ---------------------------------------------------------------------------
// transform (O-map, O-filter, O-tap)
// ---------------------------------------------------------------------------

/// map: send `f(v)` for every DATA `v` of the source, in order, one output array for
/// each input array.
///
/// Contract: O-map@1. `f` returns its value; it has no way to return none
/// (graphrefly-rs:D19 (6)).
///
/// A result that is no value, which O-common calls an error, cannot be written
/// (graphrefly-rs:D19 (6), D21): the callback's type returns a value.
///
/// ```compile_fail,E0308
/// use graphrefly::map;
/// let _ = map(|v: &i32| if *v == 2 {} else { *v * 2 });
/// ```
pub fn map<S: 'static, T: 'static>(f: impl Fn(&S) -> T + 'static) -> Operator<T> {
    Operator::fixed("map", 1, NodeOpts::default(), move |ctx| {
        for wave in ctx.dep(0).waves::<S>() {
            ctx.down(crate::protocol::data_wave(
                wave.iter().map(|value| f(value.as_ref())),
            ));
        }
    })
}

/// filter: send the DATA for which `pred` holds, in order, each in the array it came
/// in; an array left with no DATA is not sent.
///
/// Contract: O-filter@1.
pub fn filter<S: Clone + 'static>(pred: impl Fn(&S) -> bool + 'static) -> Operator<S> {
    Operator::fixed("filter", 1, NodeOpts::default(), move |ctx| {
        for wave in ctx.dep(0).waves::<S>() {
            let kept: Wave<AnyValue> = wave
                .into_iter()
                .filter(|value| pred(value.as_ref()))
                .map(|value| Message::Data(value as AnyValue))
                .collect();
            ctx.down(kept);
        }
    })
}

/// tap: call `f(v)` once for every DATA it is given, in order, and send that DATA on
/// in the arrays it came in. `f` is not called for the DATA of the wave of the
/// source's ERROR, for an INVALIDATE or for a terminal; a panic in `f` is the node's
/// ERROR, and nothing of that run is sent. There is no `on_first_data`.
///
/// Contract: O-tap@1.
pub fn tap<S: Clone + 'static>(f: impl Fn(&S) + 'static) -> Operator<S> {
    Operator::fixed("tap", 1, NodeOpts::default(), move |ctx| {
        for wave in ctx.dep(0).waves::<S>() {
            for value in &wave {
                f(value.as_ref());
            }
            ctx.down(
                wave.into_iter()
                    .map(|v| Message::Data(v as AnyValue))
                    .collect(),
            );
        }
    })
}

// ---------------------------------------------------------------------------
// accumulate (O-scan, O-reduce)
// ---------------------------------------------------------------------------

/// scan: keep an accumulator that starts at `seed` and send `reducer(acc, v)` for
/// every DATA `v`, each intermediate in the array its input came in. The seed is not
/// sent. A source INVALIDATE retracts the output and keeps the accumulator.
///
/// Contract: O-scan@1. The accumulator is private state; restored, it is read back
/// from its JSON.
///
/// A result that is no value, which O-common calls an error, cannot be written
/// (graphrefly-rs:D19 (6), D21): the callback's type returns a value.
///
/// ```compile_fail,E0308
/// use graphrefly::scan;
/// let _ = scan(|acc: i32, v: &i32| if *v == 2 {} else { acc + *v }, 0);
/// ```
pub fn scan<S: 'static, T: Clone + 'static>(
    reducer: impl Fn(T, &S) -> T + 'static,
    seed: T,
) -> Operator<T> {
    Operator::fixed("scan", 1, NodeOpts::default(), move |ctx| {
        let mut acc = saved_value::<T>(ctx).unwrap_or_else(|| seed.clone());
        for wave in ctx.dep(0).waves::<S>() {
            let mut out = Vec::with_capacity(wave.len());
            for value in wave {
                acc = reducer(acc, value.as_ref());
                out.push(acc.clone());
            }
            ctx.down(crate::protocol::data_wave(out));
        }
        ctx.state_set(acc);
    })
}

/// reduce: accumulate as [`scan`] does and send nothing until the source completes
/// normally; then send the result and COMPLETE in one array. An empty source gives
/// the seed; a source ERROR ends it without the result.
///
/// Contract: O-reduce@1.
pub fn reduce<S: 'static, T: Clone + 'static>(
    reducer: impl Fn(T, &S) -> T + 'static,
    seed: T,
) -> Operator<T> {
    Operator::fixed(
        "reduce",
        1,
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let mut acc = saved_value::<T>(ctx).unwrap_or_else(|| seed.clone());
            for value in ctx.dep(0).values::<S>() {
                acc = reducer(acc, value.as_ref());
            }
            ctx.state_set(acc.clone());
            if completed(&ctx.dep(0)) {
                ctx.down(vec![Message::Data(Rc::new(acc)), Message::Complete]);
            }
        },
    )
}

// ---------------------------------------------------------------------------
// compare (O-distinctUntilChanged, O-pairwise)
// ---------------------------------------------------------------------------

/// The equality [`distinct_until_changed`] may be given: `equal(last sent, candidate)`.
pub type Equality<S> = Box<dyn Fn(&S, &S) -> bool>;

/// distinct_until_changed: send a DATA only when it differs from the last DATA it
/// sent, each in the array it came in; the first DATA passes. Two values are the same
/// when `equal(last sent, candidate)` holds or, with `None`, by `PartialEq`. A source
/// INVALIDATE retracts the output and clears what is compared against.
///
/// Contract: O-distinctUntilChanged@1. Equality is Rust sugar, not protocol
/// (graphrefly:D797 (9)): the kernel never compares values. Without `equal` the node
/// carries the recipe `distinctUntilChanged` with `{ "equal": null }`.
pub fn distinct_until_changed<S: Clone + PartialEq + 'static>(
    equal: Option<Equality<S>>,
) -> Operator<S> {
    let carried = equal.is_none();
    let equal: Equality<S> = equal.unwrap_or_else(|| Box::new(|a: &S, b: &S| a == b));
    let op = Operator::fixed(
        "distinctUntilChanged",
        1,
        NodeOpts {
            invalidate: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let source = ctx.dep(0);
            let mut saved = Saved::load(ctx).unwrap_or_default();
            let mut last: Option<Rc<S>> = saved.values("last").first().and_then(typed::<S>);
            if source.invalidated() {
                last = None;
                ctx.down(vec![Message::Invalidate]);
            }
            for wave in source.waves::<S>() {
                let mut kept: Wave<AnyValue> = Vec::new();
                for value in wave {
                    if last.as_ref().is_some_and(|prev| equal(prev, &value)) {
                        continue;
                    }
                    last = Some(value.clone());
                    kept.push(Message::Data(value as AnyValue));
                }
                ctx.down(kept);
            }
            saved.set_values("last", last.into_iter().map(|v| v as AnyValue).collect());
            saved.save(ctx);
        },
    );
    if carried {
        op.with_recipe(
            "distinctUntilChanged",
            Some(serde_json::json!({ "equal": null })),
        )
    } else {
        op
    }
}

/// pairwise: send `(previous, current)` for every DATA from the second on, in the
/// array of its second value; a pair may span two arrays or two waves. A source
/// INVALIDATE retracts the output and keeps the previous value.
///
/// Contract: O-pairwise@1. A pair is checkpointed as the JSON list
/// `[previous, current]`.
pub fn pairwise<S: Clone + 'static>() -> Operator<(S, S)> {
    register_pair_encoder::<S>();
    Operator::fixed("pairwise", 1, NodeOpts::default(), move |ctx| {
        let mut saved = Saved::load(ctx).unwrap_or_default();
        let mut prev: Option<Rc<S>> = saved.values("prev").first().and_then(typed::<S>);
        for wave in ctx.dep(0).waves::<S>() {
            let mut pairs = Vec::new();
            for value in wave {
                if let Some(p) = &prev {
                    pairs.push(((**p).clone(), (*value).clone()));
                }
                prev = Some(value);
            }
            ctx.down(crate::protocol::data_wave(pairs));
        }
        saved.set_values("prev", prev.into_iter().map(|v| v as AnyValue).collect());
        saved.save(ctx);
    })
    .with_recipe("pairwise", None)
}

// ---------------------------------------------------------------------------
// select (O-take, O-skip, O-takeWhile, O-first, O-last)
// ---------------------------------------------------------------------------

/// The ERROR policy of an operator that ends itself at a DATA: it reads the DATA of a
/// wave that carries an ERROR to see whether it ends first.
fn stops() -> NodeOpts {
    NodeOpts {
        error: Policy::Manual,
        ..NodeOpts::default()
    }
}

/// One run of an operator that ends itself at a DATA (take, takeWhile, first; the
/// reference's `ending`): `visit` adds what a value sends to the array being built and
/// returns true when the operator ends at it. The COMPLETE goes in that array and
/// nothing after the value is read; otherwise a source ERROR ends it without the run's
/// DATA, as the auto policy would.
fn ending<S: 'static>(ctx: &Ctx, mut visit: impl FnMut(&Rc<S>, &mut Wave<AnyValue>) -> bool) {
    let source = ctx.dep(0);
    let mut arrays: Vec<Wave<AnyValue>> = Vec::new();
    let mut ended = false;
    for wave in source.waves::<S>() {
        let mut out = Vec::new();
        for value in &wave {
            ended = visit(value, &mut out);
            if ended {
                break;
            }
        }
        if ended {
            out.push(Message::Complete);
            arrays.push(out);
            break;
        }
        if !out.is_empty() {
            arrays.push(out);
        }
    }
    if !ended {
        if let Some(DepTerminal::Error(e)) = source.terminal() {
            ctx.down(vec![Message::Error(e.clone())]);
            return;
        }
    }
    for array in arrays {
        ctx.down(array);
    }
}

/// take: send the first `n` DATA and complete in the array of the nth; `take(0)`
/// completes on activation, whatever its source holds or has ended with. An ERROR
/// that follows the nth DATA, in its wave or in the snapshot take activates on, is not
/// sent. A source INVALIDATE retracts the output and keeps the count.
///
/// Contract: O-take@1. It carries the recipe `take` with `{ "n": n }`.
pub fn take<S: Clone + 'static>(n: usize) -> Operator<S> {
    take_op::<S>(n).with_recipe("take", Some(serde_json::json!({ "n": n })))
}

fn take_op<S: Clone + 'static>(n: usize) -> Operator<S> {
    Operator::fixed("take", 1, stops(), move |ctx| {
        if n == 0 {
            ctx.down(vec![Message::Complete]);
            return;
        }
        let mut count = saved_count(ctx);
        ending::<S>(ctx, |value, out| {
            count += 1;
            out.push(Message::Data(value.clone() as AnyValue));
            count >= n
        });
        ctx.state_set(count);
    })
}

/// skip: drop the first `n` DATA and send the rest, each in the array it came in; an
/// array left with none is not sent. `skip(0)` passes everything. A source INVALIDATE
/// retracts the output and keeps the count.
///
/// Contract: O-skip@1. It carries the recipe `skip` with `{ "n": n }`.
pub fn skip<S: Clone + 'static>(n: usize) -> Operator<S> {
    skip_op::<S>(n).with_recipe("skip", Some(serde_json::json!({ "n": n })))
}

fn skip_op<S: Clone + 'static>(n: usize) -> Operator<S> {
    Operator::fixed("skip", 1, NodeOpts::default(), move |ctx| {
        let mut count = saved_count(ctx);
        for wave in ctx.dep(0).waves::<S>() {
            let mut kept: Wave<AnyValue> = Vec::new();
            for value in wave {
                if count < n {
                    count += 1;
                } else {
                    kept.push(Message::Data(value as AnyValue));
                }
            }
            ctx.down(kept);
        }
        ctx.state_set(count);
    })
}

/// take_while: send DATA while `pred` holds and complete at the first DATA for which
/// it does not, without sending that one: the COMPLETE goes in the array take_while
/// was sending then, or alone. `pred` is not called again, and an ERROR that follows
/// that DATA is not sent.
///
/// Contract: O-takeWhile@1.
pub fn take_while<S: Clone + 'static>(pred: impl Fn(&S) -> bool + 'static) -> Operator<S> {
    Operator::fixed("takeWhile", 1, stops(), move |ctx| {
        ending::<S>(ctx, |value, out| {
            if !pred(value.as_ref()) {
                return true;
            }
            out.push(Message::Data(value.clone() as AnyValue));
            false
        });
    })
}

/// The predicate [`first`] and [`last`] may be given.
pub type Predicate<S> = Box<dyn Fn(&S) -> bool>;

/// first: send the first DATA, or with `Some(pred)` the first for which it holds, and
/// complete in the same array; `pred` is not called again. When the source completes
/// without one, first completes without DATA. An ERROR that follows the DATA it sends
/// is not sent. There is no `find` and no `element_at`.
///
/// Contract: O-first@1. With no predicate it carries the recipe `first` with
/// `{ "p": null }`.
pub fn first<S: Clone + 'static>(pred: Option<Predicate<S>>) -> Operator<S> {
    let carried = pred.is_none();
    let op = Operator::fixed("first", 1, stops(), move |ctx| {
        ending::<S>(ctx, |value, out| {
            if pred.as_ref().is_some_and(|p| !p(value.as_ref())) {
                return false;
            }
            out.push(Message::Data(value.clone() as AnyValue));
            true
        });
    });
    if carried {
        op.with_recipe("first", Some(serde_json::json!({ "p": null })))
    } else {
        op
    }
}

/// last: send the last DATA, or with `Some(pred)` the last for which it held, with
/// COMPLETE in one array when the source completes normally; an empty source, or one
/// in which nothing matched, completes without DATA. `pred` is called for every DATA
/// as it comes. A source ERROR ends it without the candidate, and a source INVALIDATE
/// keeps the candidate.
///
/// Contract: O-last@1. With no predicate it carries the recipe `last` with
/// `{ "p": null }`.
pub fn last<S: Clone + 'static>(pred: Option<Predicate<S>>) -> Operator<S> {
    let carried = pred.is_none();
    let op = Operator::fixed(
        "last",
        1,
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let source = ctx.dep(0);
            let mut saved = Saved::load(ctx).unwrap_or_default();
            let mut candidate = saved.values("candidate");
            for value in source.values::<S>() {
                if pred.as_ref().is_none_or(|p| p(value.as_ref())) {
                    candidate = vec![value as AnyValue];
                }
            }
            if completed(&source) {
                let mut out: Wave<AnyValue> = candidate
                    .iter()
                    .filter_map(typed::<S>)
                    .map(|v| Message::Data(v as AnyValue))
                    .collect();
                out.push(Message::Complete);
                ctx.down(out);
            }
            saved.set_values("candidate", candidate);
            saved.save(ctx);
        },
    );
    if carried {
        op.with_recipe("last", Some(serde_json::json!({ "p": null })))
    } else {
        op
    }
}

// ---------------------------------------------------------------------------
// combine (O-merge) and gate (O-valve)
// ---------------------------------------------------------------------------

/// merge: send every input's arrays as they came; within one wave, inputs go in
/// declared order. Its snapshot is the last array it sent that carried DATA. It
/// completes when every input has completed, any input's ERROR ends it, and any
/// input's INVALIDATE retracts the output. Its inputs are one or more distinct nodes.
///
/// Contract: O-merge@1. It carries the recipe `merge`.
pub fn merge<T: Clone + 'static>() -> Operator<T> {
    merge_op::<T>().with_recipe("merge", None)
}

fn merge_op<T: Clone + 'static>() -> Operator<T> {
    Operator::with_opts("merge", NodeOpts::default(), move |ctx| {
        for dep in ctx.deps() {
            send_arrays::<T>(ctx, &dep);
        }
    })
    .over_distinct(1)
}

/// Whether a valve's control is open: its value is a Rust `true` or a JSON `true`
/// (graphrefly-rs:D19 (6)).
fn control_open(control: &DepView<'_>) -> bool {
    control.value::<bool>().is_some_and(|v| *v)
        || control
            .value::<Value>()
            .is_some_and(|v| *v == Value::Bool(true))
}

/// valve: over `[source, control]`, send the source's DATA while the control's value
/// is true (a Rust `true` or a JSON `true`) and drop it otherwise. It starts closed;
/// reopening replays nothing. The control's final value of a wave decides for that
/// wave's source DATA. The source's COMPLETE ends it; the control's alone does not.
/// A source INVALIDATE retracts the output; a control INVALIDATE closes the valve and
/// retracts nothing. Either input's ERROR ends it. There is no `settle`.
///
/// Contract: O-valve@1. It carries the recipe `valve`.
pub fn valve<S: Clone + 'static>() -> Operator<S> {
    valve_op::<S>().with_recipe("valve", None)
}

/// The policies of an operator over a source and a control or notifier: a source
/// INVALIDATE retracts and the other input's does not; the source's COMPLETE ends it
/// and the other's does not; either input's ERROR ends it (the reference's
/// `twoRoles`, `gatePolicies`).
pub(crate) fn two_roles() -> NodeOpts {
    NodeOpts {
        complete: Policy::Manual,
        error: Policy::Manual,
        invalidate: Policy::Manual,
        ..NodeOpts::default()
    }
}

fn valve_op<S: Clone + 'static>() -> Operator<S> {
    Operator::fixed("valve", 2, two_roles(), move |ctx| {
        let (source, control) = (ctx.dep(0), ctx.dep(1));
        if source.invalidated() {
            ctx.down(vec![Message::Invalidate]);
        }
        if let Some(error) = first_error(ctx) {
            ctx.down(vec![error]);
            return;
        }
        if control_open(&control) {
            send_arrays::<S>(ctx, &source);
        }
        if completed(&source) {
            ctx.down(vec![Message::Complete]);
        }
    })
    .over_distinct(2)
}

fn is_default_node_opts(opts: &NodeOpts) -> bool {
    opts.factory.is_none()
        && !opts.quiet
        && opts.complete == Policy::Auto
        && opts.error == Policy::Auto
        && opts.invalidate == Policy::Auto
        && opts.recipe.is_none()
}

fn merge_node_opts(base: &NodeOpts, caller: NodeOpts) -> NodeOpts {
    if is_default_node_opts(&caller) {
        return base.clone();
    }
    let default = NodeOpts::default();
    let mut opts = base.clone();
    if caller.factory.is_some() {
        opts.factory = caller.factory;
    }
    if caller.quiet {
        opts.quiet = true;
    }
    if caller.complete != default.complete {
        opts.complete = caller.complete;
    }
    if caller.error != default.error {
        opts.error = caller.error;
    }
    if caller.invalidate != default.invalidate {
        opts.invalidate = caller.invalidate;
    }
    // The graph puts the node's recipe in the caller's options (graphrefly-rs:D15 (5)).
    if caller.recipe.is_some() {
        opts.recipe = caller.recipe;
    }
    opts
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use serde_json::json;

    use super::*;
    use crate::checkpoint::{default_restore_registry, restore_graph, RestoreGraphOptions};
    use crate::graph::{Graph, GraphNodeOpts};

    fn named(id: &str) -> GraphNodeOpts {
        GraphNodeOpts::named(id)
    }

    type Recorded = (Rc<RefCell<Vec<Value>>>, Box<dyn FnOnce()>);

    /// The DATA and COMPLETE a node of `g` sends after its subscription, as JSON.
    fn record(g: &Graph, id: &str) -> Recorded {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let sink = seen.clone();
        let node = g.find(id).expect("a node").as_node::<Value>();
        let stop = node.subscribe(move |msgs: &[Message<AnyValue>]| {
            // The snapshot that comes with START is not a new send.
            if matches!(msgs.first(), Some(Message::Start)) {
                return;
            }
            for m in msgs {
                match m {
                    Message::Data(v) => sink.borrow_mut().push(
                        v.downcast_ref::<Value>()
                            .cloned()
                            .or_else(|| {
                                v.downcast_ref::<(Value, Value)>()
                                    .map(|(a, b)| json!([a, b]))
                            })
                            .unwrap_or_else(|| {
                                json!(v.downcast_ref::<i32>().copied().expect("a test value"))
                            }),
                    ),
                    Message::Complete => sink.borrow_mut().push(json!("COMPLETE")),
                    Message::Invalidate => sink.borrow_mut().push(json!("INVALIDATE")),
                    _ => {}
                }
            }
        });
        (seen, stop)
    }

    /// O-valve@1 and graphrefly-rs:D19 (6): the control is open on a Rust `true` or a
    /// JSON `true`, and on nothing else; reopening replays nothing.
    #[test]
    fn valve_opens_on_a_rust_or_json_true_only() {
        let g = crate::graph();
        let source = g.state_empty_opts::<i32>(named("source"));
        let rust = g.state_opts(false, named("rust"));
        let json_control = g.state_opts(json!(1), named("json"));
        g.init_node(
            valve::<i32>(),
            vec![source.erased(), rust.erased()],
            named("vr"),
        );
        g.init_node(
            valve::<i32>(),
            vec![source.erased(), json_control.erased()],
            named("vj"),
        );
        let (vr, _a) = record(&g, "vr");
        let (vj, _b) = record(&g, "vj");
        source.set(1); // both closed: false, and a JSON 1 that is not true
        rust.set(true);
        json_control.set(json!(true)); // reopening replays nothing
        source.set(2);
        assert_eq!(*vr.borrow(), vec![json!(2)]);
        assert_eq!(*vj.borrow(), vec![json!(2)]);
    }

    /// O-take@1: take(0) completes on activation, also over a source that holds
    /// nothing.
    #[test]
    fn take_zero_completes_on_activation() {
        let g = crate::graph();
        let source = g.state_empty_opts::<i32>(named("source"));
        let t = g.init_node(take::<i32>(0), vec![source.erased()], named("t"));
        let _stop = t.subscribe(|_| {});
        assert_eq!(t.status().output, crate::node::OutputStatus::Completed);
    }

    /// O-common@2 and R-checkpoint: first and last with no predicate, and
    /// distinctUntilChanged with no equality, carry a built-in recipe; restored, each
    /// goes on from its saved state (O-distinctUntilChanged@1: what it compares against
    /// is kept; O-pairwise@1: the previous value is saved).
    #[test]
    fn built_in_recipes_restore_select_and_compare_state() {
        let g = crate::graph();
        let s = g.state_empty_opts::<Value>(named("s"));
        g.init_node(first::<Value>(None), vec![s.erased()], named("f"));
        g.init_node(last::<Value>(None), vec![s.erased()], named("l"));
        g.init_node(
            distinct_until_changed::<Value>(None),
            vec![s.erased()],
            named("d"),
        );
        g.init_node(pairwise::<Value>(), vec![s.erased()], named("p"));
        let ids = ["f", "l", "d", "p"];
        let before: Vec<_> = ids.iter().map(|id| record(&g, id)).collect();
        s.set(json!(1));
        s.set(json!(2));
        assert_eq!(*before[0].0.borrow(), vec![json!(1), json!("COMPLETE")]);
        assert_eq!(*before[3].0.borrow(), vec![json!([1, 2])]);
        let checkpoint = g.checkpoint().expect("their state is JSON");
        drop(before);
        let r = restore_graph(
            checkpoint,
            RestoreGraphOptions::new(default_restore_registry()),
        )
        .expect("the default registry rebuilds them");
        let after: Vec<_> = ids.iter().map(|id| record(&r, id)).collect();
        let rs = r.find("s").unwrap().as_state::<Value>().unwrap();
        rs.set(json!(2));
        rs.set(json!(3));
        rs.complete();
        assert_eq!(*after[1].0.borrow(), vec![json!(3), json!("COMPLETE")]);
        assert_eq!(*after[2].0.borrow(), vec![json!(3), json!("COMPLETE")]);
        assert_eq!(
            *after[3].0.borrow(),
            vec![json!([2, 2]), json!([2, 3]), json!("COMPLETE")]
        );
    }

    /// O-common@2: merge and valve refuse a node given twice.
    #[test]
    fn merge_and_valve_refuse_a_node_given_twice() {
        use std::panic::{catch_unwind, AssertUnwindSafe};
        let g = crate::graph();
        let a = g.state(1i32);
        for op in [merge::<i32>(), valve::<i32>()] {
            assert!(catch_unwind(AssertUnwindSafe(|| {
                g.init_node(op, vec![a.erased(), a.erased()], named("twice"));
            }))
            .is_err());
        }
    }
}
