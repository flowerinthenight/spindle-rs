[![main](https://github.com/flowerinthenight/spindle-rs/actions/workflows/main.yml/badge.svg)](https://github.com/flowerinthenight/spindle-rs/actions/workflows/main.yml)
[![crates.io](https://img.shields.io/crates/v/spindle_rs)](https://crates.io/crates/spindle_rs)
[![docs-rs](https://img.shields.io/docsrs/spindle_rs)](https://docs.rs/spindle_rs/latest/spindle_rs/)

## Overview

This crate implements distributed locking using [Cloud Spanner](https://cloud.google.com/spanner/) for GCP environments. It relies on Spanner's [TrueTime](https://cloud.google.com/spanner/docs/true-time-external-consistency) and [transactions](https://cloud.google.com/spanner/docs/transactions) support to achieve its locking mechanism. It is a Rust port of the original [spindle](https://github.com/flowerinthenight/spindle) (v3), which is written in Go.

For AWS environments, see **[spindle-cb](https://github.com/flowerinthenight/spindle-cb)** (built on [aws/clock-bound](https://github.com/aws/clock-bound) and PostgreSQL / Aurora DSQL) instead.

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
    let db = Client::new(db_path.clone(), ClientConfig::default().with_auth().await?).await?;
    let admin = AdminClient::new(AdminClientConfig::default().with_auth().await?).await?;

    let lock = Lock::builder()
        .client(db.clone())
        .database_admin_client(admin.database().clone())
        .db(db_path)
        .table("locktable")
        .name("mylock")
        .duration(10)
        .leader_callback(|leader_cancel: CancellationToken, state: LeaderState| {
            if !state.leader {
                return; // lost leadership
            }

            // Do leader work using leader_cancel; cancelled when leadership is lost.
            // Use state.token as a fencing token for downstream conditional writes.
            // NOTE: Use the token monotonically (e.g. >= state.token) as heartbeats
            // will advance the token stored in the database.
            // IMPORTANT: You must honor `leader_cancel` to avoid split-brain scenarios.
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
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

    // On Ctrl-C, cancel triggers graceful lock release if this node is the leader.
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

## Formal verification (TLA+)

A TLA+ specification of the locking protocol is provided in [spindle_tla.tla](./spindle_tla.tla) with model checking configuration in [spindle_tla.cfg](./spindle_tla.cfg). It models initial acquisition, CAS heartbeats, superseded heartbeats, lease-expiry step-down, atomic takeover, and graceful release, and verifies `UniqueTokens`, `AtMostOneDBLeader`, `AtMostOneActiveLeader`, `ValidDBToken`, and `DBOwnerConsistency`.

## Example

A sample binary in [example/src/main.rs](./example/src/main.rs) demonstrates the mechanism through logs. You can run multiple processes in separate terminals:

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
