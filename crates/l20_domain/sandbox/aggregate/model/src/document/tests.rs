use std::str::FromStr;

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxLifecycle;
use serde_json::json;

use super::*;
use crate::test_util::t0;

#[test]
fn stored_lifecycle_round_trips_through_its_column_form() {
    for lifecycle in StoredLifecycle::all() {
        assert_eq!(StoredLifecycle::from_str(lifecycle.as_str()), Ok(lifecycle));
        let encoded = serde_json::to_value(lifecycle).expect("serializes");
        assert_eq!(encoded, json!(lifecycle.as_str()));
        let decoded: StoredLifecycle = serde_json::from_value(encoded).expect("deserializes");
        assert_eq!(decoded, lifecycle);
    }
    StoredLifecycle::from_str("Deleted").unwrap_err();
}

#[test]
fn every_transient_lifecycle_belongs_to_exactly_one_operation() {
    for &lifecycle in SandboxLifecycle::all() {
        let owners: Vec<_> = OperationKind::all()
            .iter()
            .filter(|kind| kind.transient() == lifecycle)
            .collect();
        if lifecycle.is_transient() {
            assert_eq!(owners.len(), 1, "{lifecycle}");
            assert_eq!(OperationKind::of_transient(lifecycle), Some(*owners[0]));
        } else {
            assert!(owners.is_empty(), "{lifecycle}");
            assert_eq!(OperationKind::of_transient(lifecycle), None);
        }
    }
}

#[test]
fn every_operation_settles_where_its_desire_is_satisfied() {
    for &kind in OperationKind::all() {
        let target = kind.target();
        assert!(!target.is_transient(), "{kind}");
        assert!(!target.is_hold(), "{kind}");
        assert_eq!(kind.desired().lifecycle(), target, "{kind}");
        assert_eq!(DesiredState::satisfied_by(target), Some(kind.desired()));
    }
}

#[test]
fn a_document_round_trips_through_json() {
    let node = NodeId::new();
    let doc = SandboxDocument {
        schema: SandboxDocument::SCHEMA,
        desired: DesiredState::Suspended,
        lifecycle: StoredLifecycle::Live(SandboxLifecycle::Suspending),
        node: Some(node),
        operation: Some(OpenOperation {
            kind: OperationKind::Suspend,
            epoch: DocumentVersion::new(7).expect("non-zero"),
            actor: Actor::IdleLifecycle,
            opened_at: t0(),
            deadline: t0() + OperationKind::Suspend.default_deadline(),
            owner: None,
        }),
        lifecycle_changed_at: t0(),
        execution_generation: None,
    };
    let encoded = serde_json::to_value(&doc).expect("serializes");
    assert_eq!(encoded["lifecycle"], json!("suspending"));
    assert_eq!(encoded["desired"], json!("suspended"));
    assert_eq!(encoded["operation"]["epoch"], json!(7));
    assert_eq!(encoded["operation"]["actor"], json!("idle_lifecycle"));
    assert_eq!(
        encoded["lifecycle_changed_at"],
        json!(1_800_000_000_000_000_i64)
    );
    assert_eq!(encoded["operation"].get("owner"), None);
    let decoded: SandboxDocument = serde_json::from_value(encoded).expect("deserializes");
    assert_eq!(decoded, doc);

    // An owned operation carries its owner; one written before the field
    // existed decodes without one.
    let owner = uuid::Uuid::from_u128(9);
    let mut owned = doc.clone();
    if let Some(op) = &mut owned.operation {
        op.owner = Some(owner);
    }
    let encoded = serde_json::to_value(&owned).expect("serializes");
    assert_eq!(encoded["operation"]["owner"], json!(owner.to_string()));
    let decoded: SandboxDocument = serde_json::from_value(encoded).expect("deserializes");
    assert_eq!(decoded, owned);
}

#[test]
fn version_zero_names_no_write() {
    assert_eq!(DocumentVersion::new(0), None);
    assert_eq!(DocumentVersion::new(1), Some(DocumentVersion::FIRST));
    assert_eq!(DocumentVersion::FIRST.next().get(), 2);
}

#[test]
fn a_document_without_an_execution_generation_reads_and_writes_as_before() {
    let doc =
        SandboxDocument::observed(StoredLifecycle::Live(SandboxLifecycle::Started), None, t0());
    let encoded = serde_json::to_value(&doc).expect("serializes");
    assert!(encoded.get("execution_generation").is_none(), "{encoded}");
    let decoded: SandboxDocument = serde_json::from_value(encoded.clone()).expect("deserializes");
    assert_eq!(decoded.execution_generation, None);
    let recorded = SandboxDocument {
        execution_generation: Some(12),
        ..doc
    };
    let encoded = serde_json::to_value(&recorded).expect("serializes");
    assert_eq!(encoded["execution_generation"], json!(12));
    let decoded: SandboxDocument = serde_json::from_value(encoded).expect("deserializes");
    assert_eq!(decoded, recorded);
}
