//! Shared SQL fragments for "is this `sandbox_execution` row a Kubernetes
//! execution?" and "is it a Direct sandbox's live route?".
//!
//! Both substrates keep their execution on the sandbox's `sandbox_execution`
//! row: a Kubernetes sandbox's pod, and a Direct sandbox's route (its
//! generation, node and published attempt). A row with a generation is no
//! longer always a Kubernetes execution, so a statement that means "the
//! sandbox's Kubernetes execution" says so with [`k8s_execution!`] rather
//! than testing the generation ([`k8s_execution()`] when the alias is only
//! known at run time).
//!
//! The rule is the pod. A Kubernetes execution has a pod name from the claim
//! that mints its generation, and a Direct execution never has one. The
//! table's CHECK keeps a pod from appearing without a generation, so the
//! fragment needs no generation test of its own. A CHECK can't read the
//! parent's `managed_by`, so pplx-space-sandbox-store's tests check that a
//! row with a pod belongs to a Kubernetes sandbox and a row with a
//! generation and no pod to a Direct one.

/// SQL that holds when `sandbox_execution` row `$row` (an alias, or a
/// subquery alias carrying its `execution_*` columns) is a Kubernetes
/// execution: `k8s_execution!("x")` is `x.execution_pod_name IS NOT NULL`.
/// It's a literal, so it goes into `concat!`, `sql!(concat!(..))` and
/// `format!` arguments alike.
#[macro_export]
macro_rules! k8s_execution {
    ($row:literal) => {
        concat!($row, ".execution_pod_name IS NOT NULL")
    };
}

/// [`k8s_execution!`] for an alias known only at run time, such as a
/// fragment builder's parameter. Same SQL.
pub fn k8s_execution(row: &str) -> String {
    format!("{row}.execution_pod_name IS NOT NULL")
}

/// SQL that holds when `sandbox_execution` row `$row` is a Direct
/// sandbox's live route: an active execution with no pod.
/// `direct_route!("x")` is `(x.execution_active AND x.execution_pod_name IS
/// NULL)`. A retired Direct execution keeps its generation and isn't one.
#[macro_export]
macro_rules! direct_route {
    ($row:literal) => {
        concat!(
            "(",
            $row,
            ".execution_active AND ",
            $row,
            ".execution_pod_name IS NULL)"
        )
    };
}

#[cfg(test)]
mod tests;
