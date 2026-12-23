[![default](https://github.com/flowerinthenight/spindle-rs/actions/workflows/default.yml/badge.svg)](https://github.com/flowerinthenight/spindle-rs/actions/workflows/default.yml)
[![crates.io](https://img.shields.io/crates/v/spindle_rs)](https://crates.io/crates/spindle_rs)
[![docs-rs](https://img.shields.io/docsrs/spindle_rs)](https://docs.rs/spindle_rs/latest/spindle_rs/)

## Overview

This crate implements distributed locking in Rust behind two Cargo features:

- **`spanner` (default):** [Cloud Spanner](https://cloud.google.com/spanner/) and [TrueTime](https://cloud.google.com/spanner/docs/true-time-external-consistency) for GCP environments. Rust port of [spindle](https://github.com/flowerinthenight/spindle) (v3).
- **`clockbound`:** PostgreSQL (including Aurora PostgreSQL and Aurora DSQL) and [AWS ClockBound](https://github.com/aws/clock-bound) 3.0 for AWS environments. Rust port of [spindle-cb](https://github.com/flowerinthenight/spindle-cb) (v3), using the pure-Rust `clock-bound` 3.0 crate with no CGO or C FFI required.

Both backends share `LeaderState`, `LeaderCallback`, and table-name validation from `spindle_rs::common`.

> [!IMPORTANT]
> **Note on spindle v3 parity**: This implementation matches `spindle` v3, which is a major departure from earlier versions in terms of locking logic, schema, and API. Key changes:
>
> * **Atomic operations**: Lock acquisition and takeover execute in a single atomic network call via `insert_or_update` within a read-write transaction.
> * **Strict TrueTime**: Lease expirations are verified directly inside the transaction using Spanner's `CURRENT_TIMESTAMP()`, avoiding local clock drift issues.
> * **Optimistic concurrency**: Heartbeats utilize a check-and-set mechanism (`WHERE name = @name AND token = @oldToken AND owner = @owner`) to ensure the lock is still held.
> * **Context cancellation**: Leader callbacks receive a `CancellationToken` that is automatically cancelled upon lease loss, token superseding, or shutdown, preventing split-brain scenarios.
> * **Monotonic fencing token**: Heartbeats strictly advance the token using Spanner's `PENDING_COMMIT_TIMESTAMP()`. Downstream services can enforce monotonic ordering by accepting writes where `current_token >= callback_token`.
> * **Simplified schema**: Consolidates lock tracking into a single `token` column (`name`, `token`, `owner`).
> * **Async API**: Native Tokio async API with lease duration in seconds (default 10s, minimum 5s), optional `DatabaseAdminClient` for automatic lock table creation, and removal of `has_lock()`.

## Use cases

One use case for this library is [leader election](https://en.wikipedia.org/wiki/Leader_election). If you want one host, node, or pod to be the leader within a cluster or group, you can achieve that with this crate. When the leader fails, it fails over to another host, node, or pod within a specific timeout. That said, you might want to check out [hedge-rs](https://github.com/flowerinthenight/hedge-rs/), which is a memberlist tracking library built on top of this crate.

## Usage

You can create the lock table beforehand using the following DDL (`locktable` is just an example), or pass a `DatabaseAdminClient` via `LockBuilder::database_admin_client(...)` to have `run()` create it automatically if it does not exist:

```sql
CREATE TABLE locktable (
    name STRING(MAX) NOT NULL,
    token TIMESTAMP OPTIONS (allow_commit_timestamp=true),
    owner STRING(MAX)
) PRIMARY KEY (name)
```

After building the lock object, call `run(cancel)` which starts the lock loop in a Tokio task and attempts to acquire and renew the named lock until `cancel` is cancelled. Provide a leader callback via `LockBuilder::leader_callback(...)` to be notified when leadership is acquired or lost:

```rust
use std::time::Duration;
use google_cloud_spanner::{
    admin::{AdminClientConfig, client::Client as AdminClient},
    client::{Client, ClientConfig},
};
use spindle_rs::{LeaderState, Lock};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let db_path = "projects/p/instances/i/databases/db".to_string();
    let db_cfg = ClientConfig::default().with_auth().await?;
    let db = Client::new(db_path.clone(), db_cfg).await?;
    let admin_cfg = AdminClientConfig::default().with_auth().await?;
    let admin = AdminClient::new(admin_cfg).await?;

    let lock = Lock::builder()
        .client(db.clone())
        .database_admin_client(admin.database().clone())
        .db(db_path)
        .table("locktable")
        .name("mylock")
        .duration(10)
        .leader_callback(|leader_cancel: CancellationToken,
                          state: LeaderState| {
            if !state.leader {
                return; // lost leadership
            }

            // Do leader work with leader_cancel; cancelled on lease loss.
            // Use state.token as a fencing token for conditional writes.
            // NOTE: Use the token monotonically (e.g. >= state.token)
            // because heartbeats advance the token stored in the database.
            // IMPORTANT: Honor `leader_cancel` to avoid split-brain.
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(Duration::from_secs(1));
                loop {
                    tokio::select! {
                        _ = leader_cancel.cancelled() => return,
                        _ = ticker.tick() => {
                            // Do leader work here...
                        }
                    }
                }
            });
        })
        .build()?;

    let cancel = CancellationToken::new();
    let handle = lock.run(cancel.clone()).await?;

    // On Ctrl-C, cancel triggers graceful lock release if we are leader.
    tokio::signal::ctrl_c().await?;
    cancel.cancel();
    handle.await?;
    db.close().await;

    Ok(())
}
```

## How it works

The initial lock (when the lock record does not exist in the table yet) is acquired by a process using an atomic `insert_or_update` mutation inside a read-write transaction. Once the record is created by one process, all other attempts observe the active lock (starting with a lock-free read-only check to avoid thundering-herd read-write transactions). In this phase, **the commit timestamp of the locking process's transaction is equal to the timestamp stored in the `token` column** (being able to do this in one atomic network call is a crucial part of the algorithm). This serves as the fencing token. Using this token, the active leader sends heartbeats that update the `token` column with a new commit timestamp using a compare-and-set predicate (`WHERE name = @name AND token = @oldToken AND owner = @owner`). **Note that heartbeats advance the database token; downstream systems should use the callback token as a monotonic epoch (accepting writes where `current_token >= callback_token`).**

When a lock is active, participating processes detect lease expiration by checking the lock's `token` against Spanner's `CURRENT_TIMESTAMP()` within a read-write transaction. This ensures expiration checks strictly use Spanner's TrueTime, avoiding local clock drift issues. If the lease expires (for example, because the active leader crashed or was partitioned), the first process to successfully commit an `insert_or_update` takes over the lock in a single atomic network call, advancing `token` to its new commit timestamp. If the previous leader resumes after a pause, its next heartbeat fails with `Error::TokenSuperseded`, immediately cancelling its leader `CancellationToken` and dropping leadership.

## Usage (AWS ClockBound + PostgreSQL)

Enable the `clockbound` feature without default GCP/Spanner dependencies:

```toml
[dependencies.spindle_rs]
version = "1.3"
default-features = false
features = ["clockbound"]
```

The ClockBound 3.0 daemon must be running on the host (default SHM path `/var/run/clockbound/shm1` and VMClock device `/dev/vmclock0`). The PostgreSQL server clock is never consulted; expiry is evaluated strictly against ClockBound's `[earliest_ns, latest_ns]` interval, failing closed whenever the clock is not `SYNCHRONIZED`.

```sql
CREATE TABLE locktable (
    name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    token BIGINT NOT NULL,
    lease_until BIGINT NOT NULL
)
```

Pass either a `deadpool_postgres::Pool` (recommended for TLS or IAM auth) or a DSN (for plain `NoTls` connections), and optionally call `.ensure_table(true)` to run `CREATE TABLE IF NOT EXISTS` on startup:

```rust
use spindle_rs::clockbound::{LeaderState, Lock};
use tokio_util::sync::CancellationToken;

let lock = Lock::builder()
    .dsn("postgres://postgres:postgres@localhost:5432/spindle")
    .table("locktable")
    .name("mylock")
    .duration(10)
    .ensure_table(true)
    .leader_callback(|leader_cancel: CancellationToken, state: LeaderState| {
        if !state.leader {
            return;
        }
        // Use leader_cancel and monotonic state.token as with Spanner.
    })
    .build()?;

let cancel = CancellationToken::new();
let handle = lock.run(cancel.clone()).await?;
```

A runnable binary is provided in [examples/clockbound/src/main.rs](./examples/clockbound/src/main.rs), and an Amazon Linux 2023 cloud-init script that builds and starts the ClockBound 3.0 daemon (no `clock-bound-ffi` / `libclockbound.so` required) is in [startup-aws-asg.sh](./startup-aws-asg.sh):

```bash
# Build the standalone ClockBound example binary:
$ cargo build --release -p example-cb

# Verify ClockBound 3.0 shared-memory readings on EC2:
$ ./target/release/example-cb --check-clock

# Run leader election against PostgreSQL:
$ RUST_LOG=info ./target/release/example-cb \
  --dsn postgres://postgres:pass@host:5432/spindle \
  --table locktable \
  --name mylock \
  --dbg
```

## Formal verification (TLA+)

TLA+ specifications and model-checking configs are included for both backends:

- **Spanner (TrueTime):** [spindle_tla.tla](./spindle_tla.tla) and [spindle_tla.cfg](./spindle_tla.cfg). Verifies `UniqueTokens`, `AtMostOneDBLeader`, `AtMostOneActiveLeader`, `ValidDBToken`, and `DBOwnerConsistency`.
- **ClockBound + PostgreSQL:** [spindle_cb_tla.tla](./spindle_cb_tla.tla) and [spindle_cb_tla.cfg](./spindle_cb_tla.cfg). Verifies `UniqueTokens`, `AtMostOneDBLeader`, `ValidDBToken`, `MutualExclusion`, and `MonotonicDBToken`.

## Example

A sample binary in [examples/spanner/src/main.rs](./examples/spanner/src/main.rs) demonstrates the mechanism through logs. You can run multiple processes in separate terminals:

```bash
$ git clone https://github.com/flowerinthenight/spindle-rs
$ cd spindle-rs/
$ cargo build
# Update flags with your actual values:
$ RUST_LOG=info ./target/debug/example \
  --db projects/p/instances/i/databases/db \
  --table locktable \
  --name mylock \
  --dbg
```

The leader process outputs `selected as leader` and `doing leader work`. Stop (Ctrl+C) that process to observe graceful lock release and another process taking over as leader.

## License

This library is licensed under the [Apache 2.0 License](./LICENSE).
