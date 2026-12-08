//! Stable application-facing persistence contract.
//! Implementations may use SQLite or another durable backend, but the room
//! actor must never depend on database or transport implementation details.
use crate::model::RoomData;
use std::{future::Future, pin::Pin, time::Instant};

/// Distinguishes retryable rejection from an unknown commit outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SaveError {
    Busy,
    Failed,
    Uncertain,
    Stopped,
}

pub type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SaveError>> + Send + 'a>>;

/// Save must return Ok only after the mutation is durably committed.
/// An uncertain outcome must never be treated as a successful retry.
pub trait Persistence: Send + Sync + 'static {
    fn save<'a>(&'a self, id: &'a str, room: &'a RoomData, deadline: Instant) -> SaveFuture<'a>;

    fn diagnostics(&self) -> Option<StorageStatus> {
        None
    }
}

/// Existing health-check JSON contract; keep field names and order stable.
#[derive(serde::Serialize)]
pub struct StorageStatus {
    pub(crate) accepting: bool,
    pub(crate) needs_restart: bool,
    pub(crate) queued: usize,
    pub(crate) queue_capacity: usize,
    pub(crate) committed: u64,
    pub(crate) rejected: u64,
    pub(crate) uncertain: u64,
}
