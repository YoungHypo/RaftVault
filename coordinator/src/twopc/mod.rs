//! Two-Phase Commit Coordinator Implementation.
//!
//! This module provides the coordinator-side implementation of the two-phase commit (2PC) protocol
//! for distributed transactions across multiple shards.

pub mod types;
pub mod transport;
pub mod coordinator;

pub use coordinator::TwoPhaseCoordinator;
pub use types::{TwoPhaseOptions, TwoPhaseOutcome, TxState};
pub use transport::{ShardTransport, GrpcShardTransport};
