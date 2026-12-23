//! Distributed locking crate supporting two backends behind Cargo features:
//!
//! - `spanner` (default): [Cloud Spanner](https://cloud.google.com/spanner/) and TrueTime.
//!   Rust port of [spindle](https://github.com/flowerinthenight/spindle) (v3).
//! - `clockbound`: PostgreSQL (including Aurora PostgreSQL and Aurora DSQL) and
//!   [AWS ClockBound](https://github.com/aws/clock-bound) 3.0.
//!   Rust port of [spindle-cb](https://github.com/flowerinthenight/spindle-cb) (v3).
//!
//! One use case for this library is [leader election](https://en.wikipedia.org/wiki/Leader_election).
//! If you want one host, node, or pod to be the leader within a cluster or group, you can achieve
//! that with this library. When the leader fails, it fails over to another host, node, or pod within
//! a specific timeout.

pub mod common;
pub use common::{LeaderCallback, LeaderState};

#[cfg(feature = "spanner")]
pub mod spindle;
#[cfg(feature = "spanner")]
pub use spindle::{Error, Lock, LockBuilder};

#[cfg(feature = "clockbound")]
pub mod clockbound;
