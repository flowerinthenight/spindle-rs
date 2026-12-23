pub mod clock;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};

use deadpool_postgres::{Config as PgConfig, Pool, Runtime};
use log::{info, warn};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::common::{DEFAULT_DURATION_SECS, MIN_DURATION_SECS, is_valid_table_name};
pub use crate::common::{LeaderCallback, LeaderState};
use clock::safe_now;
pub use clock::{Clock, ClockBoundClock, ClockReading, ClockStatus};

/// Errors returned by `spindle_rs::clockbound`.
#[derive(thiserror::Error, Debug)]
pub enum Error {
    /// Returned when a heartbeat fails its CAS check because the lock row is
    /// missing, expired, released, or owned by a newer token.
    #[error("heartbeat failed: lock row missing or token superseded")]
    TokenSuperseded,

    /// Returned when ClockBound indicates the local lease window has reached or
    /// passed its safe expiry boundary.
    #[error("spindle: lease expired")]
    LeaseExpired,

    /// Returned when the configured table name does not match
    /// `[a-zA-Z_][a-zA-Z0-9_]*`.
    #[error("spindle: table name must match [a-zA-Z_][a-zA-Z0-9_]*")]
    InvalidTableName,

    /// Returned when neither a PostgreSQL pool nor a DSN was configured.
    #[error("spindle: either a PostgreSQL pool or a DSN must be provided")]
    MissingPool,

    /// Returned when ClockBound is not in the `SYNCHRONIZED` state or returns
    /// malformed bounds.
    #[error("spindle: clockbound clock is not synchronized: {0}")]
    ClockUnsynchronized(String),

    /// Returned when opening or reading the ClockBound client fails.
    #[error("spindle: clockbound error: {0}")]
    ClockBound(String),

    /// Returned when acquiring a connection from the PostgreSQL pool fails.
    #[error("spindle: PostgreSQL pool error: {0}")]
    Pool(String),

    /// Returned on PostgreSQL query or protocol errors.
    #[error("spindle: PostgreSQL error: {0}")]
    Postgres(#[from] tokio_postgres::Error),

    /// Returned when an operation times out.
    #[error("spindle: operation timed out")]
    Timeout,

    /// Returned when an operation is cancelled.
    #[error("spindle: operation cancelled")]
    Cancelled,

    /// Returned for other errors, such as an active lock held by another owner.
    #[error("{0}")]
    Other(String),
}

struct CbEvent {
    leader: bool,
    token: i64,
    cancel: CancellationToken,
}

#[derive(Clone)]
enum LockStore {
    Postgres(Pool),
    #[cfg(test)]
    Memory(Arc<tests::MemLockStore>),
}

impl LockStore {
    async fn ensure_lock_table(&self, table: &str) -> Result<(), Error> {
        match self {
            LockStore::Postgres(pool) => {
                let client = pool.get().await.map_err(|e| Error::Pool(e.to_string()))?;
                let ddl = format!(
                    "CREATE TABLE IF NOT EXISTS {table} (\
                        name TEXT PRIMARY KEY,\
                        owner TEXT NOT NULL,\
                        token BIGINT NOT NULL,\
                        lease_until BIGINT NOT NULL\
                    )"
                );
                client.batch_execute(&ddl).await?;
                Ok(())
            }
            #[cfg(test)]
            LockStore::Memory(_) => Ok(()),
        }
    }

    async fn read_lock(&self, table: &str, name: &str) -> Result<Option<(String, i64, i64)>, Error> {
        match self {
            LockStore::Postgres(pool) => {
                let client = pool.get().await.map_err(|e| Error::Pool(e.to_string()))?;
                let sql = format!("SELECT owner, token, lease_until FROM {table} WHERE name = $1");
                let row = client.query_opt(&sql, &[&name]).await?;
                Ok(row.map(|r| (r.get(0), r.get(1), r.get(2))))
            }
            #[cfg(test)]
            LockStore::Memory(store) => Ok(store.read(name)),
        }
    }

    async fn upsert_lock(
        &self,
        table: &str,
        name: &str,
        owner: &str,
        new_lease_until: i64,
        earliest_ns: i64,
    ) -> Result<Option<i64>, Error> {
        match self {
            LockStore::Postgres(pool) => {
                let client = pool.get().await.map_err(|e| Error::Pool(e.to_string()))?;
                let sql = format!(
                    "INSERT INTO {table} (name, owner, token, lease_until) \
                     VALUES ($1, $2, 1, $3) \
                     ON CONFLICT (name) DO UPDATE \
                     SET owner = EXCLUDED.owner, \
                         token = {table}.token + 1, \
                         lease_until = EXCLUDED.lease_until \
                     WHERE {table}.owner = EXCLUDED.owner \
                        OR {table}.lease_until <= $4 \
                     RETURNING token"
                );
                let row = client
                    .query_opt(&sql, &[&name, &owner, &new_lease_until, &earliest_ns])
                    .await?;
                Ok(row.map(|r| r.get(0)))
            }
            #[cfg(test)]
            LockStore::Memory(store) => store.upsert(name, owner, new_lease_until, earliest_ns).await,
        }
    }

    async fn heartbeat_update(
        &self,
        table: &str,
        name: &str,
        owner: &str,
        old_token: i64,
        new_lease_until: i64,
        earliest_ns: i64,
    ) -> Result<Option<i64>, Error> {
        match self {
            LockStore::Postgres(pool) => {
                let client = pool.get().await.map_err(|e| Error::Pool(e.to_string()))?;
                let sql = format!(
                    "UPDATE {table} \
                     SET token = token + 1, lease_until = $1 \
                     WHERE name = $2 \
                       AND owner = $3 \
                       AND token = $4 \
                       AND lease_until > $5 \
                     RETURNING token"
                );
                let row = client
                    .query_opt(&sql, &[&new_lease_until, &name, &owner, &old_token, &earliest_ns])
                    .await?;
                Ok(row.map(|r| r.get(0)))
            }
            #[cfg(test)]
            LockStore::Memory(store) => Ok(store.heartbeat(name, owner, old_token, new_lease_until, earliest_ns)),
        }
    }

    async fn release_update(&self, table: &str, name: &str, owner: &str, token: i64) -> Result<(), Error> {
        match self {
            LockStore::Postgres(pool) => {
                let client = pool.get().await.map_err(|e| Error::Pool(e.to_string()))?;
                let sql = format!(
                    "UPDATE {table} \
                     SET lease_until = 0, token = token + 1 \
                     WHERE name = $1 \
                       AND owner = $2 \
                       AND token = $3"
                );
                let _ = client.execute(&sql, &[&name, &owner, &token]).await?;
                Ok(())
            }
            #[cfg(test)]
            LockStore::Memory(store) => {
                store.release(name, owner, token);
                Ok(())
            }
        }
    }
}

struct LockInner {
    store: Option<LockStore>,
    dsn: String,
    clock: Option<Arc<dyn Clock>>,
    table: String,
    name: String,
    id: String,
    duration: u64,
    ensure_table: bool,
    iter: AtomicI64,
    tok: AtomicI64,
    lease_until_ns: AtomicI64,
    debug: bool,
    active: AtomicBool,
    cb_leader: Option<LeaderCallback>,
}

/// Distributed lock using PostgreSQL (including Aurora PostgreSQL and Aurora DSQL)
/// for atomic state and AWS ClockBound 3.0 for bounded physical time.
///
/// The PostgreSQL server clock is never consulted; lease expiry is evaluated strictly
/// against ClockBound's `[earliest_ns, latest_ns]` interval.
#[derive(Clone)]
pub struct Lock {
    inner: Arc<LockInner>,
}

impl Lock {
    /// Returns a new [`LockBuilder`].
    pub fn builder() -> LockBuilder {
        LockBuilder::default()
    }

    /// Starts the main lock loop in a background Tokio task, returning its [`JoinHandle`].
    ///
    /// Cancelling `cancel` stops the loop cleanly: if this node is the leader, its
    /// leader [`CancellationToken`] is cancelled immediately, `lease_until` is expired
    /// in place while advancing `token` (best effort with a 5-second timeout), the
    /// leader callback is notified with `leader = false`, and all queued callbacks
    /// drain before the returned handle completes.
    pub async fn run(&self, cancel: CancellationToken) -> Result<JoinHandle<()>, Error> {
        let store = self.ensure_store()?;
        if self.inner.ensure_table {
            store.ensure_lock_table(&self.inner.table).await?;
        }

        let clock: Arc<dyn Clock> = match &self.inner.clock {
            Some(c) => c.clone(),
            None => Arc::new(ClockBoundClock::open()?),
        };

        self.inner.active.store(true, Ordering::Release);
        let inner = self.inner.clone();

        let (cb_tx, mut cb_rx) = mpsc::unbounded_channel::<CbEvent>();
        let cb_inner = inner.clone();
        let cb_handle = tokio::spawn(async move {
            while let Some(ev) = cb_rx.recv().await {
                if let Some(cb) = &cb_inner.cb_leader {
                    cb(
                        ev.cancel,
                        LeaderState {
                            leader: ev.leader,
                            token: ev.token,
                        },
                    );
                }
            }
        });

        let handle = tokio::spawn(async move {
            let lease_duration = Duration::from_secs(inner.duration);
            let buffer_floor = Duration::from_millis(50).max(lease_duration / 20);
            let buffer_ceil = lease_duration / 3;
            let mut avg_latency = Duration::ZERO;
            let mut buffer = buffer_floor;

            let mut leader = false;
            let mut was_leader = false;
            let mut first_run = true;
            let mut remaining = Duration::ZERO;
            let mut leader_cancel: Option<CancellationToken> = None;

            let emit_leader_callback = |is_leader: bool, leader_cancel: &mut Option<CancellationToken>| {
                let (ev_cancel, tok) = if is_leader {
                    let child = cancel.child_token();
                    *leader_cancel = Some(child.clone());
                    (child, inner.token())
                } else {
                    if let Some(prev) = leader_cancel.take() {
                        prev.cancel();
                    }
                    (CancellationToken::new(), 0)
                };

                if inner.cb_leader.is_none() {
                    return;
                }

                let _ = cb_tx.send(CbEvent {
                    leader: is_leader,
                    token: tok,
                    cancel: ev_cancel,
                });
            };

            let timer = tokio::time::sleep(Duration::ZERO);
            tokio::pin!(timer);

            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        inner.active.store(false, Ordering::Release);
                        if leader {
                            if let Some(lc) = leader_cancel.take() {
                                lc.cancel();
                            }
                            inner.release(&store).await;
                            inner.set_token(0);
                            inner.set_lease_until(0);
                            emit_leader_callback(false, &mut leader_cancel);
                        }
                        break;
                    }
                    _ = &mut timer => {}
                }

                inner.iter.fetch_add(1, Ordering::Relaxed);
                let start = Instant::now();

                let mut iter_err: Option<Error> = None;
                if leader {
                    match safe_now(clock.as_ref()) {
                        Err(cb_err) => {
                            warn!(
                                "[spindle/{}] clockbound failed, dropping leadership: {cb_err}",
                                inner.id
                            );
                            leader = false;
                            inner.set_token(0);
                            inner.set_lease_until(0);
                            remaining = Duration::ZERO;
                            iter_err = Some(cb_err);
                        }
                        Ok(cb_now) => {
                            let safe_rem_ns = inner
                                .lease_until()
                                .saturating_sub(cb_now.latest_ns)
                                .saturating_sub(duration_to_nanos_i64(buffer));
                            if safe_rem_ns <= 0 {
                                leader = false;
                                inner.set_token(0);
                                inner.set_lease_until(0);
                                remaining = Duration::ZERO;
                                iter_err = Some(Error::LeaseExpired);
                            } else {
                                let hb_timeout =
                                    Duration::from_nanos(safe_rem_ns as u64).max(Duration::from_millis(100));
                                let hb_res = tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => {
                                        inner.active.store(false, Ordering::Release);
                                        if let Some(lc) = leader_cancel.take() {
                                            lc.cancel();
                                        }
                                        inner.release(&store).await;
                                        inner.set_token(0);
                                        inner.set_lease_until(0);
                                        emit_leader_callback(false, &mut leader_cancel);
                                        break;
                                    }
                                    res = tokio::time::timeout(
                                        hb_timeout,
                                        inner.heartbeat(&store, clock.as_ref(), lease_duration, buffer),
                                    ) => {
                                        match res {
                                            Ok(r) => r,
                                            Err(_) => Err(Error::Timeout),
                                        }
                                    }
                                };

                                if let Err(e) = hb_res {
                                    if matches!(
                                        e,
                                        Error::TokenSuperseded | Error::LeaseExpired | Error::ClockUnsynchronized(_)
                                    ) {
                                        leader = false;
                                        inner.set_token(0);
                                        inner.set_lease_until(0);
                                        remaining = Duration::ZERO;
                                    } else {
                                        // Transient DB/network error: drop leadership if our safe
                                        // ClockBound lease window is exhausted or clock fails.
                                        let expired = match safe_now(clock.as_ref()) {
                                            Err(_) => true,
                                            Ok(cb_check) => {
                                                cb_check.latest_ns.saturating_add(duration_to_nanos_i64(buffer))
                                                    >= inner.lease_until()
                                            }
                                        };
                                        if expired {
                                            leader = false;
                                            inner.set_token(0);
                                            inner.set_lease_until(0);
                                            remaining = Duration::ZERO;
                                        }
                                    }
                                    iter_err = Some(e);
                                }
                            }
                        }
                    }
                } else {
                    let attempt_res = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            inner.active.store(false, Ordering::Release);
                            break;
                        }
                        res = inner.attempt_leader(&store, clock.as_ref(), lease_duration, buffer) => res,
                    };

                    let (got_leader, rem, err) = attempt_res;
                    leader = got_leader;
                    remaining = rem;
                    iter_err = err;
                }

                // Update latency-derived safety buffer.
                let latency = start.elapsed();
                if avg_latency.is_zero() {
                    avg_latency = latency;
                } else {
                    avg_latency =
                        Duration::from_secs_f64(avg_latency.as_secs_f64() * 0.7 + latency.as_secs_f64() * 0.3);
                }

                buffer = (avg_latency * 3).max(buffer_floor).min(buffer_ceil);

                // Re-verify remaining ClockBound safe lease time BEFORE firing callbacks
                // or arming the sleep timer so a leader never sleeps past expiry.
                let mut leader_rem = Duration::ZERO;
                if leader {
                    match safe_now(clock.as_ref()) {
                        Err(post_err) => {
                            warn!(
                                "[spindle/{}] clockbound post-check failed, dropping leadership: {post_err}",
                                inner.id
                            );
                            leader = false;
                            inner.set_token(0);
                            inner.set_lease_until(0);
                            remaining = Duration::ZERO;
                        }
                        Ok(cb_post) => {
                            let rem_ns = inner
                                .lease_until()
                                .saturating_sub(cb_post.latest_ns)
                                .saturating_sub(duration_to_nanos_i64(buffer));
                            if rem_ns <= 0 {
                                leader = false;
                                inner.set_token(0);
                                inner.set_lease_until(0);
                                remaining = Duration::ZERO;
                            } else {
                                leader_rem = Duration::from_nanos(rem_ns as u64);
                            }
                        }
                    }
                }

                if leader != was_leader || first_run {
                    emit_leader_callback(leader, &mut leader_cancel);
                    was_leader = leader;
                    first_run = false;
                }

                let expire = if leader {
                    let mut exp = if iter_err.is_some() {
                        buffer
                            .max(lease_duration / 4)
                            .min((leader_rem / 2).max(Duration::from_millis(50)))
                    } else {
                        let base = (lease_duration / 2)
                            .saturating_sub(start.elapsed())
                            .saturating_sub(buffer);
                        if base.is_zero() { buffer } else { base }
                    };
                    if exp > leader_rem {
                        exp = leader_rem;
                    }
                    if exp.is_zero() { Duration::from_millis(1) } else { exp }
                } else {
                    let base = if iter_err.is_some() && remaining.is_zero() {
                        buffer
                    } else {
                        remaining
                    };

                    // Add jitter by up to ~15% of the lease to prevent thundering herd.
                    let max_jitter_nanos = (lease_duration / 7).as_nanos().max(1) as u64;
                    let jitter = Duration::from_nanos(rand::random_range(0..max_jitter_nanos));
                    let adjusted = (base + jitter).saturating_sub(buffer);
                    if adjusted.is_zero() { buffer } else { adjusted }
                };

                timer.as_mut().reset(tokio::time::Instant::now() + expire);

                if inner.debug {
                    let me = if leader { "me" } else { "not me" };
                    let iters = inner.iter.load(Ordering::Relaxed);
                    info!(
                        "[spindle/{}] expire={:?}, buffer={:?}, leader active ({}) ({})",
                        inner.id, expire, buffer, me, iters
                    );
                    info!("[spindle/{}] round {} took {:?}", inner.id, iters, start.elapsed());
                }
            }

            drop(cb_tx);
            let _ = cb_handle.await;
        });

        Ok(handle)
    }

    /// Returns the lease duration in seconds.
    pub fn duration(&self) -> u64 {
        self.inner.duration
    }

    /// Returns the number of iterations completed by the main lock loop.
    pub fn iterations(&self) -> i64 {
        self.inner.iter.load(Ordering::Relaxed)
    }

    /// Reports whether the main lock loop is currently running.
    pub fn active(&self) -> bool {
        self.inner.active.load(Ordering::Acquire)
    }

    /// Returns the unique id for this lock instance.
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// Returns the backing PostgreSQL table name.
    pub fn table(&self) -> &str {
        &self.inner.table
    }

    /// Returns the lock name.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    fn ensure_store(&self) -> Result<LockStore, Error> {
        if let Some(store) = &self.inner.store {
            return Ok(store.clone());
        }
        if self.inner.dsn.is_empty() {
            return Err(Error::MissingPool);
        }
        let mut cfg = PgConfig::new();
        cfg.url = Some(self.inner.dsn.clone());
        let pool = cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .map_err(|e| Error::Pool(e.to_string()))?;
        Ok(LockStore::Postgres(pool))
    }

    #[cfg(test)]
    pub(crate) fn token(&self) -> i64 {
        self.inner.token()
    }

    #[cfg(test)]
    pub(crate) fn set_token(&self, v: i64) {
        self.inner.set_token(v);
    }
}

impl LockInner {
    fn token(&self) -> i64 {
        self.tok.load(Ordering::Acquire)
    }

    fn set_token(&self, v: i64) {
        self.tok.store(v, Ordering::Release);
    }

    fn lease_until(&self) -> i64 {
        self.lease_until_ns.load(Ordering::Acquire)
    }

    fn set_lease_until(&self, v: i64) {
        self.lease_until_ns.store(v, Ordering::Release);
    }

    /// Attempts to acquire or take over the lock.
    /// Returns `(is_leader, remaining_lease_if_held, error)`.
    async fn attempt_leader(
        &self,
        store: &LockStore,
        clock: &dyn Clock,
        lease_duration: Duration,
        buffer: Duration,
    ) -> (bool, Duration, Option<Error>) {
        // Lock-free read-only pre-check to avoid write contention / thundering herd.
        let cb0 = match safe_now(clock) {
            Ok(r) => r,
            Err(e) => return (false, Duration::ZERO, Some(e)),
        };

        match store.read_lock(&self.table, &self.name).await {
            Ok(Some((current_owner, _current_token, current_lease_until))) => {
                if current_owner != self.id && cb0.earliest_ns < current_lease_until {
                    let rem_ns = (current_lease_until - cb0.earliest_ns) as u64;
                    return (
                        false,
                        Duration::from_nanos(rem_ns),
                        Some(Error::Other(format!("lock held by {current_owner}"))),
                    );
                }
            }
            Ok(None) => {}
            Err(e) => return (false, Duration::ZERO, Some(e)),
        }

        // Single atomic statement to acquire or take over the lock.
        info!("[spindle/{}] get lock for {}/{}", self.id, self.table, self.name);
        let cb1 = match safe_now(clock) {
            Ok(r) => r,
            Err(e) => return (false, Duration::ZERO, Some(e)),
        };

        let earliest_ns = cb1.earliest_ns;
        let new_lease_until = cb1.latest_ns.saturating_add(duration_to_nanos_i64(lease_duration));

        let new_token = match store
            .upsert_lock(&self.table, &self.name, &self.id, new_lease_until, earliest_ns)
            .await
        {
            Ok(Some(tok)) => tok,
            Ok(None) => {
                return (
                    false,
                    Duration::ZERO,
                    Some(Error::Other("lock held by another node".to_string())),
                );
            }
            Err(e) => {
                info!("[spindle/{}] acquire failed: {e}", self.id);
                return (false, Duration::ZERO, Some(e));
            }
        };

        // Verify via ClockBound after the RPC returns that the lease has not already
        // been consumed by a slow network round-trip or pause.
        let cb_after = match safe_now(clock) {
            Ok(r) => r,
            Err(e) => {
                self.set_token(0);
                self.set_lease_until(0);
                return (false, Duration::ZERO, Some(e));
            }
        };
        if cb_after.latest_ns.saturating_add(duration_to_nanos_i64(buffer)) >= new_lease_until {
            self.set_token(0);
            self.set_lease_until(0);
            return (false, Duration::ZERO, Some(Error::LeaseExpired));
        }

        self.set_token(new_token);
        self.set_lease_until(new_lease_until);
        info!("[spindle/{}] got the lock with token {new_token}", self.id);
        (true, Duration::ZERO, None)
    }

    async fn heartbeat(
        &self,
        store: &LockStore,
        clock: &dyn Clock,
        lease_duration: Duration,
        buffer: Duration,
    ) -> Result<(), Error> {
        let cb0 = safe_now(clock)?;
        if cb0.latest_ns.saturating_add(duration_to_nanos_i64(buffer)) >= self.lease_until() {
            return Err(Error::LeaseExpired);
        }

        let earliest_ns = cb0.earliest_ns;
        let new_lease_until = cb0.latest_ns.saturating_add(duration_to_nanos_i64(lease_duration));

        let new_token = store
            .heartbeat_update(
                &self.table,
                &self.name,
                &self.id,
                self.token(),
                new_lease_until,
                earliest_ns,
            )
            .await?
            .ok_or_else(|| {
                info!(
                    "[spindle/{}] heartbeat failed: id={}, err={}",
                    self.id,
                    self.id,
                    Error::TokenSuperseded
                );
                Error::TokenSuperseded
            })?;

        self.set_token(new_token);

        let cb_after = match safe_now(clock) {
            Ok(r) => r,
            Err(e) => {
                self.set_lease_until(0);
                return Err(e);
            }
        };
        if cb_after.latest_ns.saturating_add(duration_to_nanos_i64(buffer)) >= new_lease_until {
            self.set_lease_until(0);
            return Err(Error::LeaseExpired);
        }

        self.set_lease_until(new_lease_until);
        Ok(())
    }

    /// Gracefully yields the lock by expiring `lease_until` in place while
    /// advancing `token` so fencing token monotonicity is strictly preserved.
    async fn release(&self, store: &LockStore) {
        let tok = self.token();
        if tok == 0 {
            return;
        }

        match tokio::time::timeout(
            Duration::from_secs(5),
            store.release_update(&self.table, &self.name, &self.id, tok),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => info!("[spindle/{}] release failed: {e}", self.id),
            Err(_) => info!("[spindle/{}] release failed: timed out", self.id),
        }
    }
}

/// Builds a ClockBound + PostgreSQL [`Lock`] instance.
#[derive(Default)]
pub struct LockBuilder {
    store: Option<LockStore>,
    dsn: String,
    clock: Option<Arc<dyn Clock>>,
    table: String,
    name: String,
    id: String,
    duration: Option<u64>,
    ensure_table: bool,
    debug: bool,
    cb_leader: Option<LeaderCallback>,
}

impl LockBuilder {
    /// Creates a new [`LockBuilder`] with default settings (10-second lease duration).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets an existing `deadpool_postgres::Pool` to use for lock operations.
    pub fn pool(mut self, pool: Pool) -> Self {
        self.store = Some(LockStore::Postgres(pool));
        self
    }

    /// Sets a PostgreSQL DSN used to construct a pool (with `NoTls`) when
    /// [`LockBuilder::pool`] is not supplied. For TLS/IAM connections, build a
    /// `deadpool_postgres::Pool` and pass it via [`LockBuilder::pool`].
    pub fn dsn(mut self, dsn: impl Into<String>) -> Self {
        self.dsn = dsn.into();
        self
    }

    /// Sets the PostgreSQL lock table name. Must match `[a-zA-Z_][a-zA-Z0-9_]*`.
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    /// Sets the lock name.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Sets the unique instance (or node) id. Defaults to a random UUID v4 if unset.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Sets the lease duration in seconds. Default is 10s; minimum is 5s.
    pub fn duration(mut self, secs: u64) -> Self {
        self.duration = Some(secs);
        self
    }

    /// Configures `run()` to execute `CREATE TABLE IF NOT EXISTS` before entering
    /// the lock loop.
    pub fn ensure_table(mut self, ensure: bool) -> Self {
        self.ensure_table = ensure;
        self
    }

    /// Overrides the default AWS ClockBound 3.0 client. Intended for tests or
    /// custom ClockBound bindings.
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Sets the callback invoked when this node acquires or loses leadership.
    pub fn leader_callback<F>(mut self, cb: F) -> Self
    where
        F: Fn(CancellationToken, LeaderState) + Send + Sync + 'static,
    {
        self.cb_leader = Some(Arc::new(cb));
        self
    }

    /// Enables or disables verbose per-iteration debug logging.
    pub fn debug(mut self, debug: bool) -> Self {
        self.debug = debug;
        self
    }

    /// Validates configuration and builds the [`Lock`].
    pub fn build(self) -> Result<Lock, Error> {
        if !is_valid_table_name(&self.table) {
            return Err(Error::InvalidTableName);
        }

        let id = if self.id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            self.id
        };

        let mut duration = self.duration.unwrap_or(DEFAULT_DURATION_SECS);
        if duration < MIN_DURATION_SECS {
            info!("[spindle/{id}] setting duration to {MIN_DURATION_SECS}s (minimum)");
            duration = MIN_DURATION_SECS;
        }

        Ok(Lock {
            inner: Arc::new(LockInner {
                store: self.store,
                dsn: self.dsn,
                clock: self.clock,
                table: self.table,
                name: self.name,
                id,
                duration,
                ensure_table: self.ensure_table,
                iter: AtomicI64::new(0),
                tok: AtomicI64::new(0),
                lease_until_ns: AtomicI64::new(0),
                debug: self.debug,
                active: AtomicBool::new(false),
                cb_leader: self.cb_leader,
            }),
        })
    }

    #[cfg(test)]
    fn mem_store(mut self, store: Arc<tests::MemLockStore>) -> Self {
        self.store = Some(LockStore::Memory(store));
        self
    }
}

fn duration_to_nanos_i64(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashMap,
        sync::Mutex,
        thread,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::Notify;

    struct FakeClockState {
        base_ns: Option<i64>,
        offset_ns: i64,
        earliest_offset_ns: i64,
        latest_offset_ns: i64,
        status: ClockStatus,
        err: Option<String>,
    }

    struct FakeClock {
        state: Mutex<FakeClockState>,
    }

    impl FakeClock {
        fn new(half_width: Duration) -> Arc<Self> {
            let hw = duration_to_nanos_i64(half_width);
            Arc::new(Self {
                state: Mutex::new(FakeClockState {
                    base_ns: None,
                    offset_ns: 0,
                    earliest_offset_ns: -hw,
                    latest_offset_ns: hw,
                    status: ClockStatus::Synchronized,
                    err: None,
                }),
            })
        }

        fn set_status(&self, status: ClockStatus) {
            self.state.lock().unwrap().status = status;
        }

        fn set_err(&self, err: Option<String>) {
            self.state.lock().unwrap().err = err;
        }

        fn advance(&self, d: Duration) {
            self.state.lock().unwrap().offset_ns += duration_to_nanos_i64(d);
        }

        fn set_reading(&self, earliest_ns: i64, latest_ns: i64, status: ClockStatus) {
            let mut s = self.state.lock().unwrap();
            s.base_ns = Some(earliest_ns);
            s.offset_ns = 0;
            s.earliest_offset_ns = 0;
            s.latest_offset_ns = latest_ns - earliest_ns;
            s.status = status;
            s.err = None;
        }
    }

    impl Clock for FakeClock {
        fn now(&self) -> Result<ClockReading, Error> {
            let s = self.state.lock().unwrap();
            if let Some(err) = &s.err {
                return Err(Error::ClockBound(err.clone()));
            }
            let base = s
                .base_ns
                .unwrap_or_else(|| SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64);
            let t = base + s.offset_ns;
            Ok(ClockReading {
                earliest_ns: t + s.earliest_offset_ns,
                latest_ns: t + s.latest_offset_ns,
                status: s.status,
            })
        }
    }

    struct MemRow {
        owner: String,
        token: i64,
        lease_until: i64,
    }

    pub(crate) struct MemLockStore {
        rows: Mutex<HashMap<String, MemRow>>,
        upsert_delay: Mutex<Duration>,
        on_upsert: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    }

    impl MemLockStore {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                rows: Mutex::new(HashMap::new()),
                upsert_delay: Mutex::new(Duration::ZERO),
                on_upsert: Mutex::new(None),
            })
        }

        fn set_upsert_delay(&self, d: Duration) {
            *self.upsert_delay.lock().unwrap() = d;
        }

        fn set_on_upsert<F>(&self, f: F)
        where
            F: Fn() + Send + Sync + 'static,
        {
            *self.on_upsert.lock().unwrap() = Some(Box::new(f));
        }

        pub(crate) fn read(&self, name: &str) -> Option<(String, i64, i64)> {
            let rows = self.rows.lock().unwrap();
            rows.get(name).map(|r| (r.owner.clone(), r.token, r.lease_until))
        }

        pub(crate) async fn upsert(
            &self,
            name: &str,
            owner: &str,
            new_lease: i64,
            earliest: i64,
        ) -> Result<Option<i64>, Error> {
            let delay = *self.upsert_delay.lock().unwrap();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if let Some(cb) = self.on_upsert.lock().unwrap().as_ref() {
                cb();
            }
            let mut rows = self.rows.lock().unwrap();
            if let Some(r) = rows.get_mut(name) {
                if r.owner == owner || r.lease_until <= earliest {
                    r.owner = owner.to_string();
                    r.token += 1;
                    r.lease_until = new_lease;
                    return Ok(Some(r.token));
                }
                return Ok(None);
            }
            rows.insert(
                name.to_string(),
                MemRow {
                    owner: owner.to_string(),
                    token: 1,
                    lease_until: new_lease,
                },
            );
            Ok(Some(1))
        }

        pub(crate) fn heartbeat(
            &self,
            name: &str,
            owner: &str,
            old_tok: i64,
            new_lease: i64,
            earliest: i64,
        ) -> Option<i64> {
            let mut rows = self.rows.lock().unwrap();
            let r = rows.get_mut(name)?;
            if r.owner != owner || r.token != old_tok || r.lease_until <= earliest {
                return None;
            }
            r.token += 1;
            r.lease_until = new_lease;
            Some(r.token)
        }

        pub(crate) fn release(&self, name: &str, owner: &str, tok: i64) {
            let mut rows = self.rows.lock().unwrap();
            if let Some(r) = rows.get_mut(name)
                && r.owner == owner
                && r.token == tok
            {
                r.lease_until = 0;
                r.token += 1;
            }
        }
    }

    #[test]
    fn test_new_defaults() {
        let lock = Lock::builder().table("mytable").name("mylock").build().unwrap();
        assert_eq!(lock.duration(), 10);
        assert_eq!(lock.table(), "mytable");
        assert_eq!(lock.name(), "mylock");
        assert!(!lock.id().is_empty());
        assert!(!lock.active());
        assert_eq!(lock.iterations(), 0);
    }

    #[test]
    fn test_new_with_options() {
        let lock = Lock::builder()
            .table("mytable")
            .name("mylock")
            .id("custom-id")
            .duration(5)
            .ensure_table(true)
            .debug(true)
            .build()
            .unwrap();
        assert_eq!(lock.id(), "custom-id");
        assert_eq!(lock.duration(), 5);
        assert!(lock.inner.ensure_table);
        assert!(lock.inner.debug);
    }

    #[test]
    fn test_new_invalid_table_name() {
        for name in ["", "1abc", "my table", "foo;bar", "DROP TABLE x"] {
            let res = Lock::builder().table(name).name("n").build();
            assert!(
                matches!(res, Err(Error::InvalidTableName)),
                "expected InvalidTableName for {name:?}"
            );
        }
    }

    #[test]
    fn test_new_min_duration() {
        let lock = Lock::builder().table("t").name("n").duration(2).build().unwrap();
        assert_eq!(lock.duration(), 5);
    }

    #[tokio::test]
    async fn test_run_missing_pool() {
        let lock = Lock::builder().table("t").name("n").build().unwrap();
        let res = lock.run(CancellationToken::new()).await;
        assert!(matches!(res, Err(Error::MissingPool)));
    }

    #[test]
    fn test_token_concurrency() {
        let lock = Lock::builder().table("t").name("n").build().unwrap();
        let mut handles = Vec::new();
        for i in 0..100i64 {
            let l1 = lock.clone();
            handles.push(thread::spawn(move || l1.set_token(i)));
            let l2 = lock.clone();
            handles.push(thread::spawn(move || {
                let _ = l2.token();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn test_safe_now_validation() {
        let clk = FakeClock::new(Duration::from_millis(2));
        assert!(safe_now(clk.as_ref()).is_ok());

        for bad in [ClockStatus::Unknown, ClockStatus::FreeRunning, ClockStatus::Disrupted] {
            clk.set_status(bad);
            assert!(matches!(safe_now(clk.as_ref()), Err(Error::ClockUnsynchronized(_))));
        }

        clk.set_reading(0, 100, ClockStatus::Synchronized);
        assert!(matches!(safe_now(clk.as_ref()), Err(Error::ClockUnsynchronized(_))));

        clk.set_reading(200, 100, ClockStatus::Synchronized);
        assert!(matches!(safe_now(clk.as_ref()), Err(Error::ClockUnsynchronized(_))));

        clk.set_err(Some("boom".to_string()));
        assert!(matches!(safe_now(clk.as_ref()), Err(Error::ClockBound(_))));
    }

    #[tokio::test]
    async fn test_failover_on_graceful_release() {
        let store = MemLockStore::new();
        let clk_a = FakeClock::new(Duration::from_millis(2));
        let clk_b = FakeClock::new(Duration::from_millis(2));

        let token_a = Arc::new(AtomicI64::new(0));
        let token_b = Arc::new(AtomicI64::new(0));
        let a_ready = Arc::new(Notify::new());
        let b_ready = Arc::new(Notify::new());

        let token_a_cb = token_a.clone();
        let a_ready_cb = a_ready.clone();
        let lock_a = Lock::builder()
            .mem_store(store.clone())
            .clock(clk_a)
            .table("locks")
            .name("my_lock")
            .id("node-A")
            .duration(5)
            .leader_callback(move |_cancel, state| {
                if state.leader {
                    token_a_cb.store(state.token, Ordering::Release);
                    a_ready_cb.notify_one();
                }
            })
            .build()
            .unwrap();

        let cancel_a = CancellationToken::new();
        let handle_a = lock_a.run(cancel_a.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), a_ready.notified())
            .await
            .expect("node A did not become leader");

        let token_b_cb = token_b.clone();
        let b_ready_cb = b_ready.clone();
        let b_leader = Arc::new(AtomicBool::new(false));
        let b_leader_cb = b_leader.clone();
        let lock_b = Lock::builder()
            .mem_store(store.clone())
            .clock(clk_b)
            .table("locks")
            .name("my_lock")
            .id("node-B")
            .duration(5)
            .leader_callback(move |_cancel, state| {
                b_leader_cb.store(state.leader, Ordering::Release);
                if state.leader {
                    token_b_cb.store(state.token, Ordering::Release);
                    b_ready_cb.notify_one();
                }
            })
            .build()
            .unwrap();

        let cancel_b = CancellationToken::new();
        let handle_b = lock_b.run(cancel_b.clone()).await.unwrap();

        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(!b_leader.load(Ordering::Acquire), "node B took over while A was active");

        // Graceful release expires lease_until in place and advances token.
        cancel_a.cancel();
        handle_a.await.unwrap();

        let released = store.read("my_lock").expect("row must remain after release");
        assert_eq!(released.2, 0, "lease_until must be 0 after graceful release");
        assert!(
            released.1 > token_a.load(Ordering::Acquire),
            "release must advance token monotonically"
        );

        tokio::time::timeout(Duration::from_secs(8), b_ready.notified())
            .await
            .expect("node B did not take over after graceful release");
        assert!(
            token_b.load(Ordering::Acquire) > released.1,
            "node B token must be strictly greater than release token"
        );

        cancel_b.cancel();
        handle_b.await.unwrap();
    }

    #[tokio::test]
    async fn test_token_superseded_drops_leadership() {
        let store = MemLockStore::new();
        let clk = FakeClock::new(Duration::from_millis(2));
        let leader_tok = Arc::new(AtomicI64::new(0));
        let got_leader = Arc::new(Notify::new());
        let lost_leader = Arc::new(Notify::new());
        let leader_cancel_slot: Arc<Mutex<Option<CancellationToken>>> = Arc::new(Mutex::new(None));

        let lt_cb = leader_tok.clone();
        let got_cb = got_leader.clone();
        let lost_cb = lost_leader.clone();
        let lc_cb = leader_cancel_slot.clone();
        let lock = Lock::builder()
            .mem_store(store.clone())
            .clock(clk)
            .table("locks")
            .name("sup_lock")
            .id("node-A")
            .duration(5)
            .leader_callback(move |cancel, state| {
                if state.leader {
                    lt_cb.store(state.token, Ordering::Release);
                    *lc_cb.lock().unwrap() = Some(cancel);
                    got_cb.notify_one();
                } else if lt_cb.load(Ordering::Acquire) > 0 {
                    lost_cb.notify_one();
                }
            })
            .build()
            .unwrap();

        let cancel = CancellationToken::new();
        let handle = lock.run(cancel.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), got_leader.notified())
            .await
            .expect("node A did not become leader");

        // Simulate a rogue process superseding the lock row.
        {
            let mut rows = store.rows.lock().unwrap();
            let r = rows.get_mut("sup_lock").unwrap();
            r.owner = "rogue".to_string();
            r.token += 1;
            r.lease_until += duration_to_nanos_i64(Duration::from_secs(60));
        }

        tokio::time::timeout(Duration::from_secs(5), lost_leader.notified())
            .await
            .expect("node A did not drop leadership after token was superseded");

        let lc = leader_cancel_slot.lock().unwrap().clone().unwrap();
        assert!(lc.is_cancelled(), "leader CancellationToken must be cancelled");

        cancel.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_clock_unsynchronized_fail_closed() {
        let store = MemLockStore::new();
        let clk = FakeClock::new(Duration::from_millis(2));
        clk.set_status(ClockStatus::Disrupted);

        let became_leader = Arc::new(AtomicBool::new(false));
        let bl_cb = became_leader.clone();
        let lock = Lock::builder()
            .mem_store(store.clone())
            .clock(clk.clone())
            .table("locks")
            .name("unsync_lock")
            .id("node-A")
            .duration(5)
            .leader_callback(move |_cancel, state| {
                if state.leader {
                    bl_cb.store(true, Ordering::Release);
                }
            })
            .build()
            .unwrap();

        let cancel = CancellationToken::new();
        let handle = lock.run(cancel.clone()).await.unwrap();

        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(
            !became_leader.load(Ordering::Acquire),
            "must not acquire leadership while ClockBound is DISRUPTED"
        );
        assert!(store.read("unsync_lock").is_none());

        cancel.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_stalled_acquire_refuses_expired_lease() {
        let store = MemLockStore::new();
        store.set_upsert_delay(Duration::from_millis(50));
        let clk = FakeClock::new(Duration::from_millis(2));
        let clk_stall = clk.clone();
        store.set_on_upsert(move || {
            // Advance clock past the entire lease duration before post-RPC check.
            clk_stall.advance(Duration::from_secs(10));
        });

        let lock = Lock::builder()
            .mem_store(store)
            .clock(clk)
            .table("locks")
            .name("stall_lock")
            .id("node-A")
            .duration(5)
            .build()
            .unwrap();

        let inner_store = lock.ensure_store().unwrap();
        let (is_leader, _rem, err) = lock
            .inner
            .attempt_leader(
                &inner_store,
                lock.inner.clock.as_ref().unwrap().as_ref(),
                Duration::from_secs(5),
                Duration::from_millis(250),
            )
            .await;

        assert!(!is_leader, "stalled acquire must refuse leadership");
        assert!(matches!(err, Some(Error::LeaseExpired)), "unexpected err: {err:?}");
        assert_eq!(lock.token(), 0);
    }

    #[tokio::test]
    async fn test_clock_skew_no_premature_takeover() {
        let store = MemLockStore::new();
        let clk_a = FakeClock::new(Duration::from_millis(50));
        let clk_b = FakeClock::new(Duration::from_millis(50));
        let now_ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
        clk_a.set_reading(now_ns - 50_000_000, now_ns + 50_000_000, ClockStatus::Synchronized);
        // Node B's earliest is slightly behind the expiry bound even though its latest is past it.
        clk_b.set_reading(
            now_ns + 4_900_000_000,
            now_ns + 5_200_000_000,
            ClockStatus::Synchronized,
        );

        let lock_a = Lock::builder()
            .mem_store(store.clone())
            .clock(clk_a)
            .table("locks")
            .name("skew_lock")
            .id("node-A")
            .duration(5)
            .build()
            .unwrap();
        let lock_b = Lock::builder()
            .mem_store(store)
            .clock(clk_b)
            .table("locks")
            .name("skew_lock")
            .id("node-B")
            .duration(5)
            .build()
            .unwrap();

        let store_a = lock_a.ensure_store().unwrap();
        let (a_leader, _, err_a) = lock_a
            .inner
            .attempt_leader(
                &store_a,
                lock_a.inner.clock.as_ref().unwrap().as_ref(),
                Duration::from_secs(5),
                Duration::from_millis(250),
            )
            .await;
        assert!(a_leader && err_a.is_none(), "node A should acquire lock");

        let store_b = lock_b.ensure_store().unwrap();
        let (b_leader, rem_b, _err_b) = lock_b
            .inner
            .attempt_leader(
                &store_b,
                lock_b.inner.clock.as_ref().unwrap().as_ref(),
                Duration::from_secs(5),
                Duration::from_millis(250),
            )
            .await;
        assert!(
            !b_leader,
            "node B must not take over while earliest < lease_until (rem={rem_b:?})"
        );
        assert!(rem_b > Duration::ZERO);
    }
}
