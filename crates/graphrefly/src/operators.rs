//! Free-standing operator factories (D6/D24/D40).
//!
//! Operators are graph-layer node sugar, not verbs and not conformance parity.
//! Each factory is a Rust-native ctx-body plus the real factory name used by
//! `describe`; graph-bound construction goes through `Graph::init_node`.

use std::marker::PhantomData;
use std::rc::Rc;

use crate::ctx::{Ctx, DepTerminal};
use crate::node::{Core, GraphKernel, Node, NodeOpts, Policy};
use crate::protocol::{AnyValue, Message, Wave};

/// A free-standing operator/source definition.
pub struct Operator<T> {
    pub factory: &'static str,
    pub body: Rc<dyn Fn(&Ctx)>,
    pub opts: NodeOpts,
    /// The recipe a node built from this operator carries when its caller gives none,
    /// so a checkpoint can rebuild it from the built-in registry (R-checkpoint@1).
    pub(crate) recipe: Option<crate::graph::RestoreFactoryMeta>,
    arity: Option<usize>,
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

/// A node of `op` in `kernel`, with a generated id.
pub(crate) fn init_node_in_graph<T: 'static>(
    op: Operator<T>,
    kernel: &GraphKernel,
    deps: Vec<Core>,
    caller_opts: NodeOpts,
) -> Node<T> {
    init_node_with(op, kernel, None, deps, caller_opts, None)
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
    if let Some(arity) = op.arity {
        assert_eq!(
            deps.len(),
            arity,
            "{}: expected {arity} dependencies",
            op.factory
        );
    }
    let mut opts = merge_node_opts(&op.opts, caller_opts);
    if opts.factory.is_none() {
        opts.factory = Some(op.factory.to_owned());
    }
    kernel.node(id, deps, opts, op.body.clone(), None, seed)
}

/// map: emit `fn(value)` for every upstream DATA occurrence.
pub fn map<S: 'static, T: 'static>(f: impl Fn(&S) -> T + 'static) -> Operator<T> {
    Operator::fixed("map", 1, NodeOpts::default(), move |ctx| {
        for wave in ctx.dep(0).waves::<S>() {
            ctx.down(crate::protocol::data_wave(
                wave.iter().map(|value| f(value.as_ref())),
            ));
        }
    })
}

/// filter: forward values matching `pred`; skipped waves settle as undirty RESOLVED.
pub fn filter<S: Clone + 'static>(pred: impl Fn(&S) -> bool + 'static) -> Operator<S> {
    Operator::fixed("filter", 1, NodeOpts::default(), move |ctx| {
        for wave in ctx.dep(0).waves::<S>() {
            ctx.down(crate::protocol::data_wave(
                wave.iter()
                    .filter(|value| pred(value.as_ref()))
                    .map(|value| (**value).clone()),
            ));
        }
    })
}

/// scan: stateful accumulator, emitting each intermediate accumulator value.
pub fn scan<S: 'static, T: Clone + 'static>(
    reducer: impl Fn(T, &S) -> T + 'static,
    seed: T,
) -> Operator<T> {
    Operator::fixed("scan", 1, NodeOpts::default(), move |ctx| {
        let mut acc = ctx
            .state_get::<T>()
            .map(|v| (*v).clone())
            .unwrap_or_else(|| seed.clone());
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

/// take: emit the first `n` DATA values, then COMPLETE.
pub fn take<S: Clone + 'static>(n: usize) -> Operator<S> {
    take_op::<S>(n).with_recipe("take", Some(serde_json::json!({ "n": n })))
}

fn take_op<S: Clone + 'static>(n: usize) -> Operator<S> {
    Operator::fixed("take", 1, NodeOpts::default(), move |ctx| {
        if n == 0 {
            ctx.down(vec![Message::Complete]);
            return;
        }
        let mut count = saved_count(ctx);
        if count >= n {
            return;
        }
        'waves: for wave in ctx.dep(0).waves::<S>() {
            let mut out: Wave<AnyValue> = Vec::new();
            for value in wave {
                count += 1;
                out.push(Message::Data(Rc::new((*value).clone())));
                if count >= n {
                    out.push(Message::Complete);
                    ctx.down(out);
                    break 'waves;
                }
            }
            if !out.is_empty() {
                ctx.down(out);
            }
        }
        ctx.state_set(count);
    })
}

/// distinct_until_changed: opt-in dedup at the operator layer (D49).
///
/// Equality dedup is Rust sugar, not protocol (graphrefly:D797 (9)): the kernel
/// delivers every DATA unchanged and never compares values (R-wave).
pub fn distinct_until_changed<S: Clone + 'static>(
    eq: impl Fn(&S, &S) -> bool + 'static,
) -> Operator<S> {
    Operator::fixed("distinctUntilChanged", 1, NodeOpts::default(), move |ctx| {
        let mut last = ctx.state_get::<S>().map(|v| (*v).clone());
        for wave in ctx.dep(0).waves::<S>() {
            let mut out = Vec::new();
            for value in wave {
                if last.as_ref().is_some_and(|prev| eq(prev, value.as_ref())) {
                    continue;
                }
                last = Some((*value).clone());
                out.push((*value).clone());
            }
            ctx.down(crate::protocol::data_wave(out));
        }
        if let Some(value) = last {
            ctx.state_set(value);
        }
    })
}

/// merge: interleave DATA from any dep.
pub fn merge<T: Clone + 'static>() -> Operator<T> {
    merge_op::<T>().with_recipe("merge", None)
}

fn merge_op<T: Clone + 'static>() -> Operator<T> {
    Operator::with_opts(
        "merge",
        NodeOpts {
            ..NodeOpts::default()
        },
        move |ctx| {
            for i in 0..ctx.dep_len() {
                for wave in ctx.dep(i).waves::<T>() {
                    ctx.down(crate::protocol::data_wave(
                        wave.iter().map(|value| (**value).clone()),
                    ));
                }
            }
        },
    )
}

/// reduce: accumulate the whole source and emit one final value on source COMPLETE.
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
            let mut acc = ctx
                .state_get::<T>()
                .map(|v| (*v).clone())
                .unwrap_or_else(|| seed.clone());
            for value in ctx.dep(0).values::<S>() {
                acc = reducer(acc, value.as_ref());
            }
            ctx.state_set(acc.clone());
            if is_complete(ctx.dep(0).terminal()) {
                ctx.down(vec![Message::Data(Rc::new(acc)), Message::Complete]);
            }
        },
    )
}

/// pairwise: emit `(previous, current)` for each consecutive DATA occurrence.
pub fn pairwise<S: Clone + 'static>() -> Operator<(S, S)> {
    Operator::fixed("pairwise", 1, NodeOpts::default(), move |ctx| {
        let mut prev = ctx.state_get::<S>().map(|v| (*v).clone());
        for wave in ctx.dep(0).waves::<S>() {
            let mut out = Vec::new();
            for value in wave {
                if let Some(p) = prev.clone() {
                    out.push((p, (*value).clone()));
                }
                prev = Some((*value).clone());
            }
            ctx.down(crate::protocol::data_wave(out));
        }
        if let Some(value) = prev {
            ctx.state_set(value);
        }
    })
}

/// skip: drop the first `n` DATA occurrences, then pass through.
pub fn skip<S: Clone + 'static>(n: usize) -> Operator<S> {
    skip_op::<S>(n).with_recipe("skip", Some(serde_json::json!({ "n": n })))
}

fn skip_op<S: Clone + 'static>(n: usize) -> Operator<S> {
    Operator::fixed("skip", 1, NodeOpts::default(), move |ctx| {
        let mut count = saved_count(ctx);
        for wave in ctx.dep(0).waves::<S>() {
            let mut out = Vec::new();
            for value in wave {
                if count < n {
                    count += 1;
                } else {
                    out.push((*value).clone());
                }
            }
            ctx.down(crate::protocol::data_wave(out));
        }
        ctx.state_set(count);
    })
}

/// take_while: emit while `pred` holds; first failed value completes without emission.
pub fn take_while<S: Clone + 'static>(pred: impl Fn(&S) -> bool + 'static) -> Operator<S> {
    Operator::fixed("takeWhile", 1, NodeOpts::default(), move |ctx| {
        for wave in ctx.dep(0).waves::<S>() {
            let mut out: Wave<AnyValue> = Vec::new();
            for value in wave {
                if pred(value.as_ref()) {
                    out.push(Message::Data(Rc::new((*value).clone())));
                } else {
                    out.push(Message::Complete);
                    ctx.down(out);
                    return;
                }
            }
            if !out.is_empty() {
                ctx.down(out);
            }
        }
    })
}

/// first: emit the first value matching `pred` (or the first value), then COMPLETE.
pub fn first<S: Clone + 'static>(pred: impl Fn(&S) -> bool + 'static) -> Operator<S> {
    Operator::fixed("first", 1, NodeOpts::default(), move |ctx| {
        for value in ctx.dep(0).values::<S>() {
            if pred(value.as_ref()) {
                ctx.down(vec![
                    Message::Data(Rc::new((*value).clone())),
                    Message::Complete,
                ]);
                return;
            }
        }
    })
}

/// first_any: emit the first value, then COMPLETE.
pub fn first_any<S: Clone + 'static>() -> Operator<S> {
    first_any_op::<S>().with_recipe("firstAny", None)
}

fn first_any_op<S: Clone + 'static>() -> Operator<S> {
    first(|_: &S| true)
}

/// last: emit the last matching value on source COMPLETE; no match -> bare COMPLETE.
pub fn last<S: Clone + 'static>(pred: impl Fn(&S) -> bool + 'static) -> Operator<S> {
    Operator::fixed(
        "last",
        1,
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            for value in ctx.dep(0).values::<S>() {
                if pred(value.as_ref()) {
                    ctx.state_set((*value).clone());
                }
            }
            if is_complete(ctx.dep(0).terminal()) {
                if let Some(value) = ctx.state_get::<S>() {
                    ctx.down(vec![
                        Message::Data(Rc::new((*value).clone())),
                        Message::Complete,
                    ]);
                } else {
                    ctx.down(vec![Message::Complete]);
                }
            }
        },
    )
}

/// last_any: emit the last value on source COMPLETE.
pub fn last_any<S: Clone + 'static>() -> Operator<S> {
    last_any_op::<S>().with_recipe("lastAny", None)
}

fn last_any_op<S: Clone + 'static>() -> Operator<S> {
    last(|_: &S| true)
}

/// find: emit the first matching value, then COMPLETE; no match -> bare COMPLETE.
pub fn find<S: Clone + 'static>(pred: impl Fn(&S) -> bool + 'static) -> Operator<S> {
    Operator::fixed(
        "find",
        1,
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            for value in ctx.dep(0).values::<S>() {
                if pred(value.as_ref()) {
                    ctx.down(vec![
                        Message::Data(Rc::new((*value).clone())),
                        Message::Complete,
                    ]);
                    return;
                }
            }
            if is_complete(ctx.dep(0).terminal()) {
                ctx.down(vec![Message::Complete]);
            }
        },
    )
}

/// element_at: emit the zero-based `index` value, then COMPLETE; out of range -> bare COMPLETE.
pub fn element_at<S: Clone + 'static>(index: usize) -> Operator<S> {
    element_at_op::<S>(index).with_recipe("elementAt", Some(serde_json::json!({ "index": index })))
}

fn element_at_op<S: Clone + 'static>(index: usize) -> Operator<S> {
    Operator::fixed(
        "elementAt",
        1,
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let mut count = saved_count(ctx);
            for value in ctx.dep(0).values::<S>() {
                if count == index {
                    ctx.down(vec![
                        Message::Data(Rc::new((*value).clone())),
                        Message::Complete,
                    ]);
                    return;
                }
                count += 1;
            }
            ctx.state_set(count);
            if is_complete(ctx.dep(0).terminal()) {
                ctx.down(vec![Message::Complete]);
            }
        },
    )
}

/// tap: run a side-effect for each DATA occurrence and pass values through unchanged.
pub fn tap<S: Clone + 'static>(f: impl Fn(&S) + 'static) -> Operator<S> {
    Operator::fixed("tap", 1, NodeOpts::default(), move |ctx| {
        let mut emitted = Vec::new();
        for value in ctx.dep(0).values::<S>() {
            f(value.as_ref());
            emitted.push((*value).clone());
        }
        ctx.down(crate::protocol::data_wave(emitted));
    })
}

/// on_first_data: run a side-effect exactly once, then pass all values through.
pub fn on_first_data<S: Clone + 'static>(f: impl Fn(&S) + 'static) -> Operator<S> {
    on_first_data_where(f, |_| true)
}

/// on_first_data_where: run a side-effect once on the first value satisfying `where_pred`.
pub fn on_first_data_where<S: Clone + 'static>(
    f: impl Fn(&S) + 'static,
    where_pred: impl Fn(&S) -> bool + 'static,
) -> Operator<S> {
    Operator::fixed("onFirstData", 1, NodeOpts::default(), move |ctx| {
        let mut fired = ctx.state_get::<bool>().is_some_and(|v| *v);
        let mut emitted = Vec::new();
        for value in ctx.dep(0).values::<S>() {
            if !fired && where_pred(value.as_ref()) {
                fired = true;
                f(value.as_ref());
            }
            emitted.push((*value).clone());
        }
        ctx.down(crate::protocol::data_wave(emitted));
        ctx.state_set(fired);
    })
}

#[derive(Clone)]
struct SettleState<S> {
    last: Option<S>,
    quiet: usize,
    waves: usize,
    done: bool,
}

/// settle_by: forward DATA and COMPLETE after `quiet_waves` quiet waves or `max_waves`.
///
/// Its equality test is Rust sugar, not protocol (graphrefly:D797 (9)).
pub fn settle_by<S: Clone + 'static>(
    quiet_waves: usize,
    max_waves: Option<usize>,
    equals: impl Fn(&S, &S) -> bool + 'static,
) -> Operator<S> {
    assert!(quiet_waves > 0, "settle: quiet_waves must be positive");
    if let Some(max) = max_waves {
        assert!(max > 0, "settle: max_waves must be positive when set");
    }
    Operator::fixed("settle", 1, NodeOpts::default(), move |ctx| {
        let mut st = ctx
            .state_get::<SettleState<S>>()
            .map(|v| (*v).clone())
            .unwrap_or(SettleState {
                last: None,
                quiet: 0,
                waves: 0,
                done: false,
            });
        if st.done {
            return;
        }
        st.waves += 1;
        let mut saw_change = false;
        let mut emitted = Vec::new();
        for value in ctx.dep(0).values::<S>() {
            let next = (*value).clone();
            if st.last.as_ref().is_none_or(|prev| !equals(prev, &next)) {
                saw_change = true;
            }
            st.last = Some(next.clone());
            emitted.push(next);
        }
        ctx.down(crate::protocol::data_wave(emitted));
        st.quiet = if saw_change { 0 } else { st.quiet + 1 };
        let settled = st.last.is_some() && st.quiet >= quiet_waves;
        let exhausted = max_waves.is_some_and(|max| st.waves >= max);
        if settled || exhausted {
            st.done = true;
            ctx.state_set(st);
            ctx.down(vec![Message::Complete]);
        } else {
            ctx.state_set(st);
        }
    })
}

/// settle: [`settle_by`] using `PartialEq`.
pub fn settle<S: Clone + PartialEq + 'static>(
    quiet_waves: usize,
    max_waves: Option<usize>,
) -> Operator<S> {
    settle_by(quiet_waves, max_waves, |a, b| a == b)
}

/// rescue: absorb upstream ERROR and replace it with `recover(error_message)`.
pub fn rescue<S: Clone + 'static>(recover: impl Fn(&str) -> S + 'static) -> Operator<S> {
    Operator::fixed(
        "rescue",
        1,
        NodeOpts {
            error: Policy::Manual,
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            let mut emitted = Vec::new();
            for value in ctx.dep(0).values::<S>() {
                emitted.push((*value).clone());
            }
            ctx.down(crate::protocol::data_wave(emitted));
            match ctx.dep(0).terminal() {
                Some(DepTerminal::Complete) => ctx.down(vec![Message::Complete]),
                Some(DepTerminal::Error(error)) => {
                    ctx.down(crate::protocol::data_wave([recover(error.as_ref())]))
                }
                None => {}
            }
        },
    )
}

/// valve: forward source DATA while boolean control dep is true.
pub fn valve<S: Clone + 'static>() -> Operator<S> {
    valve_op::<S>().with_recipe("valve", None)
}

fn valve_op<S: Clone + 'static>() -> Operator<S> {
    Operator::fixed(
        "valve",
        2,
        NodeOpts {
            complete: Policy::Manual,
            ..NodeOpts::default()
        },
        move |ctx| {
            match ctx.dep(0).terminal() {
                Some(DepTerminal::Complete) => {
                    ctx.down(vec![Message::Complete]);
                    return;
                }
                Some(DepTerminal::Error(error)) => {
                    ctx.down(vec![Message::Error(error.to_string().into())]);
                    return;
                }
                None => {}
            }

            let control = ctx.dep(1).value::<bool>().is_some_and(|v| *v);
            if !control {
                return;
            }

            let source_batch = ctx.dep(0).values::<S>();
            if source_batch.is_empty() {
                let control_fired = !ctx.dep(1).values::<bool>().is_empty();
                if control_fired {
                    if let Some(latest) = ctx.dep(0).value::<S>() {
                        ctx.down(crate::protocol::data_wave([(*latest).clone()]));
                    }
                }
            } else {
                let mut emitted = Vec::new();
                for value in source_batch {
                    emitted.push((*value).clone());
                }
                ctx.down(crate::protocol::data_wave(emitted));
            }
        },
    )
}

fn is_complete(terminal: Option<&DepTerminal>) -> bool {
    matches!(terminal, Some(DepTerminal::Complete))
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
