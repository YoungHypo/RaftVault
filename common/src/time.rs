use std::time::{SystemTime, UNIX_EPOCH};

/// Get current Unix timestamp in milliseconds.
/// Used for recording when transactions were committed.
pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
