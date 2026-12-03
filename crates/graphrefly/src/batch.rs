//! Batches (R-wave, D808): a batch body's host writes are staged and committed as one
//! wave; its requests run after the commit. The kernel holds the staging
//! (`Kernel::batch`); these are the crate's entry points.

use crate::node::DomainRef;

/// Runs `f` as a batch of the domain: `Ok` commits, `Err` or a panic of the outermost
/// body discards its writes and requests; a nested batch shares the outer one.
pub(crate) fn batch_in<R, E>(d: &DomainRef, f: impl FnOnce() -> Result<R, E>) -> Result<R, E> {
    d.batch(f)
}

/// True while a batch body of the domain runs.
pub(crate) fn collecting_batch(d: &crate::kernel::Kernel) -> bool {
    d.collecting()
}
