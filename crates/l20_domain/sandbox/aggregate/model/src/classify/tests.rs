use std::time::Duration;

use pplx_space_sandbox_model::SandboxLifecycle as L;

use super::*;
use crate::document::{Actor, OpenOperation};
use crate::test_util::t0;

fn settled(desired: DesiredState, lifecycle: StoredLifecycle) -> SandboxDocument {
    SandboxDocument {
        schema: SandboxDocument::SCHEMA,
        desired,
        lifecycle,
        node: None,
        operation: None,
        lifecycle_changed_at: t0(),
        execution_generation: None,
    }
}

#[test]
fn settled_where_desired_is_golden() {
    for desired in [
        DesiredState::Created,
        DesiredState::Started,
        DesiredState::Paused,
        DesiredState::Suspended,
        DesiredState::Stopped,
        DesiredState::Deleted,
    ] {
        let doc = settled(desired, desired.lifecycle());
        assert_eq!(classify(&doc, t0()), Classification::Golden, "{desired:?}");
    }
}

#[test]
fn settled_elsewhere_with_nothing_moving_is_desired_not_reached() {
    let doc = settled(DesiredState::Started, StoredLifecycle::Live(L::Suspended));
    assert_eq!(
        classify(&doc, t0()),
        Classification::Problem(ProblemCell::DesiredNotReached {
            desired: DesiredState::Started,
            lifecycle: StoredLifecycle::Live(L::Suspended),
        })
    );
}

#[test]
fn an_open_operation_converges_until_its_deadline_then_is_overdue() {
    let epoch = DocumentVersion::new(4).expect("non-zero");
    let deadline = t0() + Duration::from_secs(60);
    let doc = SandboxDocument {
        operation: Some(OpenOperation {
            kind: OperationKind::Stop,
            epoch,
            actor: Actor::User,
            opened_at: t0(),
            deadline,
            owner: None,
        }),
        ..settled(DesiredState::Stopped, StoredLifecycle::Live(L::Stopping))
    };
    assert_eq!(
        classify(&doc, deadline),
        Classification::Converging {
            kind: OperationKind::Stop,
            epoch,
            deadline,
        }
    );
    assert_eq!(
        classify(&doc, deadline + Duration::from_secs(5)),
        Classification::Problem(ProblemCell::OperationOverdue {
            kind: OperationKind::Stop,
            epoch,
            overdue: Duration::from_secs(5),
        })
    );
}

#[test]
fn transient_without_an_operation_is_a_problem() {
    let doc = settled(DesiredState::Started, StoredLifecycle::Live(L::Starting));
    assert_eq!(classify(&doc, t0()).as_str(), "transient_without_operation");
}

#[test]
fn holds_and_unknown_schemas_are_held() {
    for hold in [L::Failed, L::Quarantined] {
        let doc = settled(DesiredState::Started, StoredLifecycle::Live(hold));
        assert_eq!(classify(&doc, t0()).as_str(), "operator_hold", "{hold}");
    }
    let doc = SandboxDocument {
        schema: SandboxDocument::SCHEMA + 1,
        ..settled(DesiredState::Started, StoredLifecycle::Live(L::Started))
    };
    assert_eq!(
        classify(&doc, t0()),
        Classification::Problem(ProblemCell::UnknownSchema {
            schema: SandboxDocument::SCHEMA + 1
        })
    );
}
