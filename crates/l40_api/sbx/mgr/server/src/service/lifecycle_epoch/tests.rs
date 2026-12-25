use tonic::Code;
use tonic::metadata::{MetadataMap, MetadataValue};

use super::*;

const SANDBOX: &str = "0190f0b2-7c1e-7000-8000-000000000001";
const OTHER: &str = "0190f0b2-7c1e-7000-8000-000000000002";

fn carrying(raw: &str) -> MetadataMap {
    let mut metadata = MetadataMap::new();
    metadata.insert(
        GRPC_METADATA_KEY,
        MetadataValue::try_from(raw).expect("ascii"),
    );
    metadata
}

fn at(sandbox: &str, epoch: u64) -> MetadataMap {
    carrying(&format!("{sandbox}:{epoch}"))
}

#[test]
fn a_call_from_a_superseded_epoch_is_refused() {
    let floors = EpochFloors::default();
    floors
        .admit("Suspend", SANDBOX, &at(SANDBOX, 1))
        .expect("first");
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 2))
        .expect("newer");
    let refused = floors
        .admit("Suspend", SANDBOX, &at(SANDBOX, 1))
        .expect_err("stale");
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(refused.message().contains("superseded by 2"), "{refused:?}");
    floors
        .admit("Suspend", SANDBOX, &at(SANDBOX, 2))
        .expect("the same epoch's later calls are admitted");
}

#[test]
fn an_unfenced_call_is_admitted_and_leaves_the_floor_alone() {
    let floors = EpochFloors::default();
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 5))
        .expect("fenced");
    floors
        .admit("Wake", SANDBOX, &MetadataMap::new())
        .expect("no token");
    floors
        .admit("Wake", SANDBOX, &carrying("not a token"))
        .expect("unparsable");
    floors
        .admit("Wake", SANDBOX, &at(OTHER, 1))
        .expect("a token for another sandbox");
    assert!(floors.admit("Wake", SANDBOX, &at(SANDBOX, 4)).is_err());
    floors
        .admit("Wake", OTHER, &at(OTHER, 1))
        .expect("floors are per sandbox");
}

#[test]
fn a_deleted_sandboxs_floor_outlives_the_delete_until_its_tombstone_expires() {
    let floors = EpochFloors::default();
    floors
        .admit("Delete", SANDBOX, &at(SANDBOX, 9))
        .expect("fenced");
    let deleted = Instant::now();
    floors.forget_at(SANDBOX, deleted);
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 8))
        .expect_err("a delayed call from an older epoch is still refused");
    floors
        .admit("Wake", OTHER, &at(OTHER, 3))
        .expect("another sandbox");
    floors.forget_at(OTHER, deleted + TOMBSTONE_TTL);
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 1))
        .expect("an expired tombstone is dropped at the next delete");
}
