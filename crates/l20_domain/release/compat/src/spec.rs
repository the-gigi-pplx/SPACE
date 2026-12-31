//! The G7 release pair's rows: the base (level 1), release N (level 2,
//! readers only) and release N+1 (level 3, the shared core).

use crate::{
    Approval, Artifact, Assumption, Class, Drain, Release, Requirement, Service, Spec, Status,
    Switch,
};

/// `SPACE_PUBLIC_OPERATION_DISPATCHER_KEYED_CLAIM_ENABLED`: on, the
/// dispatcher claims at most one operation per sandbox.
pub const KEYED_CLAIM: &str = "SPACE_PUBLIC_OPERATION_DISPATCHER_KEYED_CLAIM_ENABLED";

/// `SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED`: on, a wake supersedes a
/// suspend that recorded its capture.
pub const DURABLE_SUSPEND_SUPERSEDE: &str = "SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED";

const RELEASES: &[Release] = &[
    Release {
        level: 1,
        name: "base (unstamped)",
        status: Status::Deployed,
    },
    Release {
        level: 2,
        name: "release N (readers)",
        status: Status::Merged,
    },
    Release {
        level: 3,
        name: "release N+1 (shared core)",
        status: Status::Planned,
    },
];

const fn since_base(class: Class, name: &'static str) -> Artifact {
    Artifact {
        class,
        name,
        written: &[(Service::Api, 1)],
        parses_since: 1,
        runs_since: 1,
        drains: &[],
        requires: &[],
    }
}

/// A key N parses and runs, which only N+1's API writes.
const fn read_at_n(name: &'static str) -> Artifact {
    Artifact {
        class: Class::LifecyclePayloadKey,
        name,
        written: &[(Service::Api, 3)],
        parses_since: 2,
        runs_since: 2,
        drains: &[],
        requires: &[],
    }
}

/// Every `ecw` operation, whatever its kind.
const ECW_OPERATIONS: Drain = Drain {
    kinds: &[],
    products: &["ecw"],
};

/// Every wake and resume, whatever its product.
const ACTIVATIONS: Drain = Drain {
    kinds: &["wake_sandbox", "resume_sandbox"],
    products: &[],
};

const ARTIFACTS: &[Artifact] = &[
    since_base(Class::OperationKind, "create_sandbox"),
    since_base(Class::OperationKind, "fork_sandbox"),
    since_base(Class::OperationKind, "update_sandbox"),
    since_base(Class::OperationKind, "delete_sandbox"),
    since_base(Class::OperationKind, "start_sandbox"),
    since_base(Class::OperationKind, "stop_sandbox"),
    since_base(Class::OperationKind, "pause_sandbox"),
    since_base(Class::OperationKind, "resume_sandbox"),
    since_base(Class::OperationKind, "suspend_sandbox"),
    since_base(Class::OperationKind, "restore_sandbox"),
    since_base(Class::OperationKind, "wake_sandbox"),
    since_base(Class::OperationKind, "kill_sandbox"),
    since_base(Class::OperationKind, "checkpoint_sandbox"),
    since_base(Class::OperationKind, "enable_sandbox_snapshots"),
    since_base(Class::OperationKind, "disable_sandbox_snapshots"),
    since_base(Class::OperationKind, "rollback_sandbox"),
    since_base(Class::OperationKind, "drop_sandbox_memory"),
    since_base(Class::OperationKind, "delete_template"),
    since_base(Class::OperationKind, "create_session"),
    since_base(Class::ApiProduct, "native"),
    since_base(Class::ApiProduct, "admin"),
    // N parses `ecw` (the base's claim batch fails on it); only N+1's
    // executor records the typed refusal an `ecw` waiter answers from.
    Artifact {
        class: Class::ApiProduct,
        name: "ecw",
        written: &[(Service::Api, 3)],
        parses_since: 2,
        runs_since: 3,
        drains: &[ECW_OPERATIONS],
        requires: &[],
    },
    since_base(Class::LifecyclePayloadKey, "sandbox_id"),
    since_base(Class::LifecyclePayloadKey, "action"),
    since_base(Class::LifecyclePayloadKey, "rollback"),
    since_base(Class::LifecyclePayloadKey, "wake_activity"),
    since_base(Class::LifecyclePayloadKey, "delete_if_idle"),
    read_at_n("client_id"),
    read_at_n("metric_client_id"),
    read_at_n("metric_client_class"),
    read_at_n("repair"),
    // N+1's suspend can leave the row for the next wake or resume, of any
    // product, to settle; N's executor runs a wake without settling it.
    Artifact {
        class: Class::RowState,
        name: "suspend left pending for the next activation",
        written: &[(Service::Controller, 3)],
        parses_since: 2,
        runs_since: 3,
        drains: &[ACTIVATIONS],
        requires: &[],
    },
    // An API claims an `ecw` operation inline only when nothing else on
    // its sandbox is queued or running, which holds only while every
    // dispatcher claims keyed.
    Artifact {
        class: Class::Claim,
        name: "inline claim of ecw operations",
        written: &[(Service::Api, 3)],
        parses_since: 1,
        runs_since: 1,
        drains: &[],
        requires: &[Requirement {
            switch: KEYED_CLAIM,
            value: true,
        }],
    },
];

/// The maintainer decision that retires every switch the pair reads:
/// N+1 fixes each at its target behavior.
const RETIRE_THE_SWITCHES: Approval = Approval {
    by: "Gigi",
    reference: "maintainer decision: \"let's retire the switches. This work is about fully \
                transmuting SPACE\" (supersede switch retirement reported Dec 30, 2026)",
};

const SWITCHES: &[Switch] = &[
    Switch {
        env: KEYED_CLAIM,
        read_at: &[1, 2],
        default: true,
        fixed: true,
        retirement: Some(RETIRE_THE_SWITCHES),
    },
    Switch {
        env: DURABLE_SUSPEND_SUPERSEDE,
        read_at: &[1, 2],
        default: false,
        fixed: true,
        retirement: Some(RETIRE_THE_SWITCHES),
    },
];

const ASSUMPTIONS: &[Assumption] = &[Assumption {
    switch: KEYED_CLAIM,
    levels: &[2],
    reason: "the fork README's \"Keyed claim always on\": no deployment this pair targets \
             turns release N's keyed claim off",
}];

/// The G7 release pair.
pub static SPEC: Spec = Spec {
    releases: RELEASES,
    artifacts: ARTIFACTS,
    switches: SWITCHES,
    assumptions: ASSUMPTIONS,
};
