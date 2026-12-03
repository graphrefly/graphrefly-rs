//! Kernel scenarios (phase 1) on `DepView::replaced` (R-invocation@4: whether the
//! dependency was replaced by a new instance since the function's last run;
//! R-subscription@5: "The dependent's function is told of the replacement in its next
//! run"). The rest of phase 1 is in `kernel_scenarios.rs`.

use std::cell::RefCell;
use std::rc::Rc;

use graphrefly::{Ctx, GraphNodeOpts, ReplaceOpts};

/// Per run, each dependency's id and whether it was replaced.
type Told = Rc<RefCell<Vec<Vec<(String, bool)>>>>;

fn forward(ctx: &Ctx) {
    for v in ctx.dep(0).values::<i32>() {
        ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*v))]);
    }
}

/// C-53 — "In a fresh graph put a computed node n between a state and X, X over [n, b,
/// n], and replace n. ... X is told that n was replaced at both of its places and not at
/// b's, in one run." (R-invocation@4, R-subscription@5, R-request-order@7,
/// graphrefly:D821)
#[test]
fn c53_x_is_told_n_was_replaced_at_both_of_its_places_in_one_run() {
    let g = graphrefly::graph();
    let s = g.state_opts(1i32, GraphNodeOpts::named("s"));
    let b = g.state_opts(10i32, GraphNodeOpts::named("b"));
    let n = g.node_opts::<i32, _>(vec![s.erased()], forward, GraphNodeOpts::named("n"));
    let told: Told = Rc::new(RefCell::new(Vec::new()));
    let x = {
        let told = told.clone();
        g.node_opts::<i32, _>(
            vec![n.erased(), b.erased(), n.erased()],
            move |ctx| {
                told.borrow_mut().push(
                    ctx.deps()
                        .map(|d| (d.id().to_owned(), d.replaced()))
                        .collect(),
                );
            },
            GraphNodeOpts::named("x"),
        )
    };
    let _u = x.subscribe(|_| {});
    told.borrow_mut().clear();
    n.replace(
        vec![s.erased()],
        |ctx: &Ctx| {
            for v in ctx.dep(0).values::<i32>() {
                ctx.down(vec![graphrefly::Message::Data(std::rc::Rc::new(*v * 2))]);
            }
        },
        ReplaceOpts::default(),
    );
    let place = |id: &str, replaced: bool| (id.to_owned(), replaced);
    assert_eq!(
        *told.borrow(),
        vec![vec![place("n", true), place("b", false), place("n", true)]],
        "one run, told at both of n's places and not at b's"
    );

    // The next run is not told again.
    told.borrow_mut().clear();
    b.set(11);
    assert_eq!(
        *told.borrow(),
        vec![vec![
            place("n", false),
            place("b", false),
            place("n", false)
        ]]
    );
}

/// R-invocation@4 with R-request-order@7 — a dependency added by a rewire is a new
/// connection, not a replaced instance: the function is not told of a replacement.
#[test]
fn a_dependency_added_by_a_rewire_is_not_a_replacement() {
    let g = graphrefly::graph();
    let s = g.state_opts(1i32, GraphNodeOpts::named("s"));
    let c = g.state_opts(5i32, GraphNodeOpts::named("c"));
    let told: Rc<RefCell<Vec<Vec<bool>>>> = Rc::new(RefCell::new(Vec::new()));
    let kept: Rc<RefCell<Option<graphrefly::DeferredCtx>>> = Rc::new(RefCell::new(None));
    let x = {
        let (told, kept) = (told.clone(), kept.clone());
        g.node_opts::<i32, _>(
            vec![s.erased()],
            move |ctx| {
                *kept.borrow_mut() = Some(ctx.defer());
                told.borrow_mut()
                    .push(ctx.deps().map(|d| d.replaced()).collect());
            },
            GraphNodeOpts::named("x"),
        )
    };
    let _u = x.subscribe(|_| {});
    told.borrow_mut().clear();
    let ctx = kept.borrow_mut().take().unwrap();
    ctx.rewire(vec![s.erased(), c.erased()]);
    assert_eq!(*told.borrow(), vec![vec![false, false]]);
}
