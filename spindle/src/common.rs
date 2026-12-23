use std::sync::Arc;

use tokio_util::sync::CancellationToken;

pub(crate) const DEFAULT_DURATION_SECS: u64 = 10;
pub(crate) const MIN_DURATION_SECS: u64 = 5;

/// Represents the leadership state passed to [`LeaderCallback`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderState {
    /// `true` if the current node holds the lock and is the leader.
    pub leader: bool,
    /// The monotonic fencing token of the current lock (0 when not leader).
    pub token: i64,
}

/// Callback invoked when leadership is acquired or lost.
///
/// IMPORTANT: This callback must not block. When `state.leader` is `true`, the
/// provided [`CancellationToken`] is cancelled when leadership is lost. Use
/// `state.token` as a monotonic fencing token for downstream conditional writes.
pub type LeaderCallback = Arc<dyn Fn(CancellationToken, LeaderState) + Send + Sync>;

pub(crate) fn is_valid_table_name(table: &str) -> bool {
    let mut bytes = table.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
