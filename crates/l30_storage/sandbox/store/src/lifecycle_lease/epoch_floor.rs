//! The epoch floor of a lifecycle write.

/// The epoch an open or a background write bumps sandbox row `$row` to, as
/// SQL: past the row's own epoch and its execution's generation
/// (generations and epochs are one clock, for both substrates). Inline in
/// the statement that writes the row, so no function call or second lock:
/// the row's own columns are read from the version the statement locked
/// (Postgres rereads them after a lock wait), its execution generation from
/// the `sandbox_execution` row read after locking the sandbox row (`FOR NO
/// KEY UPDATE`, the lock every execution writer takes first, so a mint in
/// flight commits before the read) under `FOR SHARE`, which conflicts with
/// an execution write and so follows a committed one to the newest version
/// (`FOR KEY SHARE` wouldn't: a non-key update leaves it on the version the
/// statement's snapshot saw). A retired execution keeps its generation, so
/// the floor clears it too. [`epoch_floor`] builds the same text for a row
/// name known only at run time.
#[macro_export]
macro_rules! epoch_floor {
    ($row:literal) => {
        concat!(
            "GREATEST(",
            $row,
            ".lifecycle_epoch + 1, COALESCE((SELECT floor_x.execution_generation \
             FROM sandboxes floor_s JOIN sandbox_execution floor_x ON floor_x.execution_sandbox_id = floor_s.id \
             WHERE floor_s.id = ",
            $row,
            ".id FOR NO KEY UPDATE OF floor_s FOR SHARE OF floor_x), 0) + 1)"
        )
    };
}

/// [`epoch_floor!`] for sandbox row `row`.
pub(crate) fn epoch_floor(row: &str) -> String {
    format!(
        "GREATEST({row}.lifecycle_epoch + 1, COALESCE((SELECT floor_x.execution_generation \
         FROM sandboxes floor_s JOIN sandbox_execution floor_x ON floor_x.execution_sandbox_id = floor_s.id \
         WHERE floor_s.id = {row}.id FOR NO KEY UPDATE OF floor_s FOR SHARE OF floor_x), 0) + 1)"
    )
}
