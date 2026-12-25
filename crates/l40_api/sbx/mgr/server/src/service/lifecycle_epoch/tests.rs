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
    let _ = floors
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
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 4))
        .expect_err("an epoch under the floor");
    floors
        .admit("Wake", OTHER, &at(OTHER, 1))
        .expect("floors are per sandbox");
}

#[test]
fn a_floor_lives_past_its_last_call_until_it_idles_out() {
    let floors = EpochFloors::default();
    let start = Instant::now();
    let _ = floors
        .admit_at("Delete", SANDBOX, &at(SANDBOX, 9), start)
        .expect("fenced");
    floors
        .admit_at("Wake", SANDBOX, &at(SANDBOX, 8), start + FLOOR_TTL / 2)
        .expect_err("a delayed call from an older epoch is still refused");
    let _ = floors
        .admit_at("Wake", SANDBOX, &at(SANDBOX, 1), start + FLOOR_TTL)
        .expect("an idle floor is gone");
}

#[test]
fn a_refused_caller_gives_back_the_floor_it_raised() {
    let floors = EpochFloors::default();
    let first = floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 3))
        .expect("fenced");
    floors.settle(first, &Ok::<(), Status>(()));
    let forged = floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 99))
        .expect("admitted before the handler authorizes");
    floors.settle(
        forged,
        &Err::<(), _>(Status::permission_denied("not the control plane")),
    );
    let _ = floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 4))
        .expect("the refused caller's floor was given back");
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 3))
        .expect_err("the admitted floor stands");
    let failed = floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 5))
        .expect("fenced");
    floors.settle(
        failed,
        &Err::<(), _>(Status::internal("the node call failed")),
    );
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 4))
        .expect_err("an authorized call that failed keeps its floor");
}

#[test]
fn a_call_turned_down_on_validation_leaves_no_floor() {
    let floors = EpochFloors::default();
    let applied = floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 3))
        .expect("fenced");
    floors.settle(applied, &Ok::<(), Status>(()));
    for status in [
        Status::invalid_argument("malformed"),
        Status::failed_precondition("not in a wakeable state"),
        Status::not_found("no such sandbox"),
    ] {
        let malformed = floors
            .admit("Wake", SANDBOX, &at(SANDBOX, 50))
            .expect("admitted before the handler validates");
        floors.settle(malformed, &Err::<(), _>(status));
    }
    let _ = floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 4))
        .expect("the calls turned down left no floor");
}

#[test]
fn idle_floors_are_swept_as_new_ones_arrive() {
    let floors = EpochFloors::default();
    let start = Instant::now();
    for n in 0..SWEEP_AT_LEAST {
        let id = Uuid::from_u128(n as u128 + 1).to_string();
        let _ = floors
            .admit_at("Wake", &id, &at(&id, 1), start)
            .expect("fenced");
    }
    let _ = floors
        .admit_at("Wake", SANDBOX, &at(SANDBOX, 1), start + FLOOR_TTL)
        .expect("fenced");
    assert_eq!(
        floors.lock().by_sandbox.len(),
        1,
        "the idle floors were swept"
    );
}

#[test]
fn an_overlapping_refused_caller_never_lowers_an_authorized_floor() {
    let floors = EpochFloors::default();
    floors.settle(
        floors
            .admit("Wake", SANDBOX, &at(SANDBOX, 3))
            .expect("fenced"),
        &Ok::<(), Status>(()),
    );
    let refused = floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 5))
        .expect("admitted before the handler authorizes");
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 4))
        .expect_err("a running call holds the floor");
    floors.settle(
        floors
            .admit("Wake", SANDBOX, &at(SANDBOX, 5))
            .expect("the same epoch"),
        &Ok::<(), Status>(()),
    );
    floors.settle(
        refused,
        &Err::<(), _>(Status::permission_denied("not the control plane")),
    );
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 4))
        .expect_err("the authorized 5 stands");

    let first = floors
        .admit("Wake", OTHER, &at(OTHER, 7))
        .expect("admitted");
    let second = floors
        .admit("Wake", OTHER, &at(OTHER, 8))
        .expect("admitted");
    for refused in [second, first] {
        floors.settle(
            refused,
            &Err::<(), _>(Status::unauthenticated("no peer credentials")),
        );
    }
    let _ = floors
        .admit("Wake", OTHER, &at(OTHER, 1))
        .expect("two refused callers leave no floor behind");
}

#[test]
fn an_unheld_epoch_is_admitted_as_unfenced_and_raises_no_floor() {
    let floors = EpochFloors::default();
    floors
        .admit(
            "Suspend",
            SANDBOX,
            &at(SANDBOX, pplx_space_fencing_token::UNHELD),
        )
        .expect("no claim named");
    floors
        .admit("Wake", SANDBOX, &at(SANDBOX, 1))
        .expect("a real epoch after it");
}
