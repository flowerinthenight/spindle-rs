use std::{
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};

use google_cloud_gax::{
    grpc::{Code, Status},
    retry::TryAs,
};
use google_cloud_googleapis::spanner::admin::database::v1::UpdateDatabaseDdlRequest;
use google_cloud_spanner::{
    admin::database::database_admin_client::DatabaseAdminClient,
    client::{Client, ClientConfig, Error as SpannerError},
    mutation::insert_or_update,
    row::Error as RowError,
    session::SessionError,
    statement::Statement,
    value::{CommitTimestamp, Timestamp},
};
use log::{error, info};
use time::OffsetDateTime;
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_DURATION_SECS: u64 = 10;
const MIN_DURATION_SECS: u64 = 5;

/// Errors returned by `spindle_rs`.
#[derive(thiserror::Error, Debug)]
pub enum Error {
    /// Returned when a heartbeat fails because the lock row was deleted or the
    /// fencing token was superseded by another process.
    #[error("heartbeat failed: lock row missing or token superseded")]
    TokenSuperseded,

    /// Returned when the configured Spanner table name does not match
    /// `[a-zA-Z_][a-zA-Z0-9_]*`.
    #[error("spindle: table name must match [a-zA-Z_][a-zA-Z0-9_]*")]
    InvalidTableName,

    /// Returned when neither a Spanner client nor a database path was configured.
    #[error("spindle: either a Spanner client or a database path must be provided")]
    MissingClient,

    /// Returned when a database admin client was configured without a database path.
    #[error("spindle: database path is required when using a database admin client")]
    MissingDatabasePath,

    /// Returned when starting or waiting for lock table DDL fails.
    #[error("spindle: DDL failed for {table}: {source}")]
    Ddl {
        table: String,
        #[source]
        source: Status,
    },

    /// Returned when Spanner client initialization or authentication fails.
    #[error("spindle: Spanner client error: {0}")]
    Spanner(#[from] SpannerError),

    /// Returned on gRPC errors from Spanner.
    #[error("spindle: gRPC error: {0}")]
    Grpc(#[from] Status),

    /// Returned on row decoding errors from Spanner.
    #[error("spindle: row decode error: {0}")]
    Row(#[from] RowError),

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

/// Represents the leadership state passed to [`LeaderCallback`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderState {
    /// `true` if the current node holds the lock and is the leader.
    pub leader: bool,
    /// The fencing token (Spanner commit timestamp in Unix nanoseconds) of the current lock.
    pub token: i64,
}

/// Callback invoked when leadership is acquired or lost.
///
/// IMPORTANT: This callback must not block. When `state.leader` is `true`, the
/// provided [`CancellationToken`] is cancelled when leadership is lost. Use
/// `state.token` as a monotonic fencing token for downstream conditional writes.
pub type LeaderCallback = Arc<dyn Fn(CancellationToken, LeaderState) + Send + Sync>;

struct CbEvent {
    leader: bool,
    token: i64,
    cancel: CancellationToken,
}

#[derive(thiserror::Error, Debug)]
enum TxError {
    #[error("lock held by {owner}")]
    LockHeld { owner: String, elapsed: Duration },

    #[error("heartbeat failed: lock row missing or token superseded")]
    TokenSuperseded,

    #[error(transparent)]
    Grpc(#[from] Status),

    #[error(transparent)]
    Session(#[from] SessionError),

    #[error(transparent)]
    Row(#[from] RowError),
}

impl TryAs<Status> for TxError {
    fn try_as(&self) -> Option<&Status> {
        match self {
            TxError::Grpc(status) => Some(status),
            _ => None,
        }
    }
}

struct LockInner {
    db: RwLock<Option<Client>>,
    db_admin: Option<DatabaseAdminClient>,
    db_path: String,
    table: String,
    name: String,
    id: String,
    duration: u64,
    iter: AtomicI64,
    ttoken: Mutex<Option<OffsetDateTime>>,
    debug: bool,
    active: AtomicBool,
    cb_leader: Option<LeaderCallback>,
}

/// Implements distributed locking using Cloud Spanner as backing storage
/// and TrueTime as its source of global true time.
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
    /// Before starting the loop, this initializes the Spanner client (if not already
    /// supplied via [`LockBuilder::client`]) and ensures the lock table exists (if a
    /// [`DatabaseAdminClient`] was provided).
    ///
    /// Cancelling `cancel` stops the loop cleanly: if this node is the leader, its
    /// leader [`CancellationToken`] is cancelled immediately, the lock row is deleted
    /// from Spanner (best effort with a 5-second timeout), the leader callback is
    /// notified with `leader = false`, and all queued callbacks drain before the
    /// returned handle completes.
    pub async fn run(&self, cancel: CancellationToken) -> Result<JoinHandle<()>, Error> {
        let client = self.ensure_client().await?;
        self.ensure_lock_table().await?;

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
            let mut elapsed = Duration::ZERO;
            let mut last_heartbeat_success = Instant::now();
            let mut leader_cancel: Option<CancellationToken> = None;

            let emit_leader_callback = |is_leader: bool, leader_cancel: &mut Option<CancellationToken>| {
                if inner.cb_leader.is_none() {
                    return;
                }

                let ev_cancel = if is_leader {
                    let child = cancel.child_token();
                    *leader_cancel = Some(child.clone());
                    child
                } else {
                    if let Some(prev) = leader_cancel.take() {
                        prev.cancel();
                    }
                    CancellationToken::new()
                };

                let _ = cb_tx.send(CbEvent {
                    leader: is_leader,
                    token: inner.token(),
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
                            inner.release(&client).await;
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
                    let remaining_safe_time = lease_duration
                        .saturating_sub(last_heartbeat_success.elapsed())
                        .saturating_sub(buffer)
                        .max(Duration::from_millis(100));

                    let hb_res = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            inner.active.store(false, Ordering::Release);
                            if let Some(lc) = leader_cancel.take() {
                                lc.cancel();
                            }
                            inner.release(&client).await;
                            emit_leader_callback(false, &mut leader_cancel);
                            break;
                        }
                        res = tokio::time::timeout(remaining_safe_time, inner.heartbeat(&client)) => {
                            match res {
                                Ok(r) => r,
                                Err(_) => Err(Error::Timeout),
                            }
                        }
                    };

                    match hb_res {
                        Err(e) => {
                            // Failed to heartbeat. Drop leadership if the next attempt might
                            // exceed the lease duration safely window, or if the lock was
                            // explicitly superseded by another process.
                            if matches!(e, Error::TokenSuperseded)
                                || last_heartbeat_success.elapsed() + buffer >= lease_duration
                            {
                                leader = false;
                                elapsed = Duration::ZERO;
                            }
                            iter_err = Some(e);
                        }
                        Ok(()) => {
                            last_heartbeat_success = Instant::now();
                        }
                    }
                } else {
                    let attempt_res = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            inner.active.store(false, Ordering::Release);
                            break;
                        }
                        res = inner.attempt_leader(&client, lease_duration) => res,
                    };

                    let (got_leader, spanner_elapsed, err) = attempt_res;
                    leader = got_leader;
                    elapsed = spanner_elapsed;
                    iter_err = err;
                    if leader {
                        last_heartbeat_success = Instant::now();
                    }
                }

                // Update buffer based on measured Spanner latency.
                let latency = start.elapsed();
                if avg_latency.is_zero() {
                    avg_latency = latency;
                } else {
                    avg_latency =
                        Duration::from_secs_f64(avg_latency.as_secs_f64() * 0.7 + latency.as_secs_f64() * 0.3);
                }

                buffer = (avg_latency * 3).max(buffer_floor).min(buffer_ceil);

                if leader != was_leader || first_run {
                    emit_leader_callback(leader, &mut leader_cancel);
                    was_leader = leader;
                    first_run = false;
                }

                let mut expire = if leader {
                    if iter_err.is_some() {
                        // Retry quickly on failure, but do not hammer Spanner.
                        // Use the larger of the calculated latency buffer or 1/4th of the lease.
                        buffer.max(lease_duration / 4)
                    } else {
                        (lease_duration / 2).saturating_sub(start.elapsed())
                    }
                } else {
                    let base = if iter_err.is_some() && elapsed.is_zero() {
                        buffer
                    } else {
                        lease_duration.saturating_sub(elapsed)
                    };

                    // Add jitter by up to ~15% of the lease to prevent thundering herd.
                    let max_jitter_nanos = (lease_duration / 7).as_nanos().max(1) as u64;
                    let jitter = Duration::from_nanos(rand::random_range(0..max_jitter_nanos));
                    base + jitter
                };

                if expire <= buffer {
                    expire = buffer;
                } else {
                    expire -= buffer;
                }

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

    /// Returns a clone of the Spanner client, if configured or initialized.
    pub fn client(&self) -> Option<Client> {
        self.inner.db.read().unwrap().clone()
    }

    /// Returns the unique id for this lock instance.
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// Returns the backing Spanner table name.
    pub fn table(&self) -> &str {
        &self.inner.table
    }

    /// Returns the lock name.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    async fn ensure_client(&self) -> Result<Client, Error> {
        if let Some(existing) = self.inner.db.read().unwrap().clone() {
            return Ok(existing);
        }

        if self.inner.db_path.is_empty() {
            return Err(Error::MissingClient);
        }

        let config = ClientConfig::default()
            .with_auth()
            .await
            .map_err(|e| Error::Other(format!("spindle: auth error: {e}")))?;
        let client = Client::new(self.inner.db_path.clone(), config).await?;
        *self.inner.db.write().unwrap() = Some(client.clone());
        Ok(client)
    }

    async fn ensure_lock_table(&self) -> Result<(), Error> {
        let Some(db_admin) = &self.inner.db_admin else {
            return Ok(());
        };

        if self.inner.db_path.is_empty() {
            return Err(Error::MissingDatabasePath);
        }

        let ddl = format!(
            "CREATE TABLE {} (\
                name STRING(MAX) NOT NULL,\
                token TIMESTAMP OPTIONS (allow_commit_timestamp=true),\
                owner STRING(MAX)\
            ) PRIMARY KEY (name)",
            self.inner.table
        );

        let req = UpdateDatabaseDdlRequest {
            database: self.inner.db_path.clone(),
            statements: vec![ddl],
            ..Default::default()
        };

        let mut op = match db_admin.update_database_ddl(req, None).await {
            Ok(op) => op,
            Err(status) => {
                if err_already_exists(&status) {
                    return Ok(());
                }
                return Err(Error::Ddl {
                    table: self.inner.table.clone(),
                    source: status,
                });
            }
        };

        if let Err(status) = op.wait(None).await {
            if err_already_exists(&status) {
                return Ok(());
            }
            return Err(Error::Ddl {
                table: self.inner.table.clone(),
                source: status,
            });
        }

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn token(&self) -> i64 {
        self.inner.token()
    }

    #[cfg(test)]
    pub(crate) fn set_token(&self, v: Option<OffsetDateTime>) {
        self.inner.set_token(v);
    }

    #[cfg(test)]
    pub(crate) fn cb_leader(&self) -> Option<&LeaderCallback> {
        self.inner.cb_leader.as_ref()
    }
}

impl LockInner {
    fn token(&self) -> i64 {
        let guard = self.ttoken.lock().unwrap();
        match *guard {
            Some(dt) => dt.unix_timestamp_nanos() as i64,
            None => 0,
        }
    }

    fn token_odt(&self) -> Option<OffsetDateTime> {
        *self.ttoken.lock().unwrap()
    }

    fn set_token(&self, v: Option<OffsetDateTime>) {
        let mut guard = self.ttoken.lock().unwrap();
        *guard = v;
    }

    /// Returns `(is_leader, elapsed_since_last_heartbeat, error)`.
    async fn attempt_leader(&self, client: &Client, lease_duration: Duration) -> (bool, Duration, Option<Error>) {
        let lease_time_dur = time::Duration::seconds(self.duration as i64);

        // Lock-free read-only check to avoid thundering herd RW transactions.
        match self.read_only_check(client, lease_time_dur).await {
            Ok(Some((owner, elapsed))) => {
                return (false, elapsed, Some(Error::Other(format!("lock held by {owner}"))));
            }
            Ok(None) => {}
            Err(e) => {
                return (false, Duration::ZERO, Some(e));
            }
        }

        // Switch to a read-write transaction to atomically acquire the lock if available.
        info!("[spindle/{}] get lock for {}/{}", self.id, self.table, self.name);

        let table = self.table.clone();
        let name = self.name.clone();
        let id = self.id.clone();

        let tx_res = client
            .read_write_transaction(|tx| {
                let table = table.clone();
                let name = name.clone();
                let id = id.clone();
                Box::pin(async move {
                    let sql = format!(
                        "SELECT owner, token, CURRENT_TIMESTAMP() AS now FROM {} WHERE name = @name",
                        table
                    );
                    let mut stmt = Statement::new(sql);
                    stmt.add_param("name", &name);
                    let mut iter = tx.query(stmt).await?;
                    if let Some(row) = iter.next().await? {
                        let current_owner = row.column_by_name::<String>("owner")?;
                        let last_token = row.column_by_name::<OffsetDateTime>("token")?;
                        let spanner_now = row.column_by_name::<OffsetDateTime>("now")?;
                        let diff = spanner_now - last_token;

                        if current_owner != id && diff < lease_time_dur {
                            let elapsed = non_negative_std_duration(diff);
                            return Err(TxError::LockHeld {
                                owner: current_owner,
                                elapsed,
                            });
                        }
                    }

                    let mutation = insert_or_update(
                        &table,
                        &["name", "owner", "token"],
                        &[&name, &id, &CommitTimestamp::new()],
                    );
                    tx.buffer_write(vec![mutation]);
                    Ok::<(), TxError>(())
                })
            })
            .await;

        match tx_res {
            Ok((commit_result, ())) => match commit_timestamp_to_odt(commit_result.timestamp) {
                Ok(cts) => {
                    self.set_token(Some(cts));
                    info!("[spindle/{}] got the lock with token {}", self.id, self.token());
                    (true, Duration::ZERO, None)
                }
                Err(e) => {
                    error!("[spindle/{}] tx commit timestamp error: {e}", self.id);
                    (false, Duration::ZERO, Some(e))
                }
            },
            Err(TxError::LockHeld { owner, elapsed }) => {
                info!("[spindle/{}] tx failed: lock held by {}", self.id, owner);
                let _ = lease_duration;
                (false, elapsed, Some(Error::Other(format!("lock held by {owner}"))))
            }
            Err(e) => {
                info!("[spindle/{}] tx failed: {e}", self.id);
                (false, Duration::ZERO, Some(Error::Other(e.to_string())))
            }
        }
    }

    async fn read_only_check(
        &self,
        client: &Client,
        lease_time_dur: time::Duration,
    ) -> Result<Option<(String, Duration)>, Error> {
        let sql = format!(
            "SELECT owner, token, CURRENT_TIMESTAMP() AS now FROM {} WHERE name = @name",
            self.table
        );
        let mut stmt = Statement::new(sql);
        stmt.add_param("name", &self.name);

        let mut tx = client.single().await?;
        let mut iter = tx.query(stmt).await?;
        if let Some(row) = iter.next().await? {
            let current_owner = row.column_by_name::<String>("owner")?;
            let last_token = row.column_by_name::<OffsetDateTime>("token")?;
            let spanner_now = row.column_by_name::<OffsetDateTime>("now")?;
            let diff = spanner_now - last_token;

            if current_owner != self.id && diff < lease_time_dur {
                return Ok(Some((current_owner, non_negative_std_duration(diff))));
            }
        }
        Ok(None)
    }

    async fn heartbeat(&self, client: &Client) -> Result<(), Error> {
        let old_token = self.token_odt().ok_or(Error::TokenSuperseded)?;
        let table = self.table.clone();
        let name = self.name.clone();
        let id = self.id.clone();

        let tx_res = client
            .read_write_transaction(|tx| {
                let table = table.clone();
                let name = name.clone();
                let id = id.clone();
                Box::pin(async move {
                    let sql = format!(
                        "UPDATE {} SET token = PENDING_COMMIT_TIMESTAMP() \
                         WHERE name = @name AND token = @oldToken AND owner = @owner",
                        table
                    );
                    let mut stmt = Statement::new(sql);
                    stmt.add_param("name", &name);
                    stmt.add_param("oldToken", &old_token);
                    stmt.add_param("owner", &id);

                    let count = tx.update(stmt).await?;
                    if count == 0 {
                        return Err(TxError::TokenSuperseded);
                    }
                    Ok::<(), TxError>(())
                })
            })
            .await;

        match tx_res {
            Ok((commit_result, ())) => {
                let cts = commit_timestamp_to_odt(commit_result.timestamp)?;
                self.set_token(Some(cts));
                Ok(())
            }
            Err(TxError::TokenSuperseded) => {
                info!(
                    "[spindle/{}] heartbeat failed: id={}, err={}",
                    self.id,
                    self.id,
                    Error::TokenSuperseded
                );
                Err(Error::TokenSuperseded)
            }
            Err(e) => {
                info!("[spindle/{}] heartbeat failed: id={}, err={e}", self.id, self.id);
                Err(Error::Other(e.to_string()))
            }
        }
    }

    async fn release(&self, client: &Client) {
        let Some(old_token) = self.token_odt() else {
            return;
        };

        let table = self.table.clone();
        let name = self.name.clone();
        let id = self.id.clone();

        let release_fut = client.read_write_transaction(|tx| {
            let table = table.clone();
            let name = name.clone();
            let id = id.clone();
            Box::pin(async move {
                let sql = format!(
                    "DELETE FROM {} WHERE name = @name AND token = @oldToken AND owner = @owner",
                    table
                );
                let mut stmt = Statement::new(sql);
                stmt.add_param("name", &name);
                stmt.add_param("oldToken", &old_token);
                stmt.add_param("owner", &id);
                tx.update(stmt).await?;
                Ok::<(), TxError>(())
            })
        });

        match tokio::time::timeout(Duration::from_secs(5), release_fut).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => info!("[spindle/{}] release failed: {e}", self.id),
            Err(_) => info!("[spindle/{}] release failed: timed out", self.id),
        }
    }
}

/// Builds a [`Lock`] instance with optional configuration.
#[derive(Default)]
pub struct LockBuilder {
    client: Option<Client>,
    db_admin: Option<DatabaseAdminClient>,
    db_path: String,
    table: String,
    name: String,
    id: String,
    duration: Option<u64>,
    debug: bool,
    cb_leader: Option<LeaderCallback>,
}

impl LockBuilder {
    /// Creates a new [`LockBuilder`] with default settings (10-second lease duration).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets an existing Spanner [`Client`] to use for lock operations.
    pub fn client(mut self, client: Client) -> Self {
        self.client = Some(client);
        self
    }

    /// Sets the Spanner database admin client used to create the lock table if it does
    /// not already exist. Requires create-table permissions and [`LockBuilder::db`].
    pub fn database_admin_client(mut self, admin: DatabaseAdminClient) -> Self {
        self.db_admin = Some(admin);
        self
    }

    /// Sets the Spanner database path (`projects/{p}/instances/{i}/databases/{db}`).
    ///
    /// Required if [`LockBuilder::client`] is not provided, or if
    /// [`LockBuilder::database_admin_client`] is provided for automatic table creation.
    pub fn db(mut self, db: impl Into<String>) -> Self {
        self.db_path = db.into();
        self
    }

    /// Sets the Spanner table name for the backing storage.
    ///
    /// Must match `[a-zA-Z_][a-zA-Z0-9_]*`.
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

    /// Sets the callback invoked when this node acquires or loses leadership.
    ///
    /// When `state.leader` is `true`, the provided [`CancellationToken`] is cancelled
    /// when leadership is lost. Use `state.token` as a fencing token for downstream
    /// conditional writes. IMPORTANT: The callback must not block.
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
                db: RwLock::new(self.client),
                db_admin: self.db_admin,
                db_path: self.db_path,
                table: self.table,
                name: self.name,
                id,
                duration,
                iter: AtomicI64::new(0),
                ttoken: Mutex::new(None),
                debug: self.debug,
                active: AtomicBool::new(false),
                cb_leader: self.cb_leader,
            }),
        })
    }
}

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

pub(crate) fn err_already_exists(status: &Status) -> bool {
    if status.code() == Code::AlreadyExists {
        return true;
    }
    err_already_exists_str(status.message())
}

pub(crate) fn err_already_exists_str(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("already exists") || lower.contains("duplicate name in schema")
}

fn non_negative_std_duration(diff: time::Duration) -> Duration {
    if diff.is_negative() {
        Duration::ZERO
    } else {
        Duration::new(diff.whole_seconds() as u64, diff.subsec_nanoseconds() as u32)
    }
}

fn commit_timestamp_to_odt(ts: Option<Timestamp>) -> Result<OffsetDateTime, Error> {
    let ts = ts.ok_or_else(|| Error::Other("missing commit timestamp".to_string()))?;
    OffsetDateTime::from_unix_timestamp(ts.seconds)
        .and_then(|dt| dt.replace_nanosecond(ts.nanos as u32))
        .map_err(|e| Error::Other(format!("invalid commit timestamp: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn test_new_defaults() {
        let lock = Lock::builder()
            .table("mytable")
            .name("mylock")
            .build()
            .expect("build should succeed");

        assert_eq!(lock.duration(), 10);
        assert_eq!(lock.table(), "mytable");
        assert_eq!(lock.name(), "mylock");
        assert!(!lock.id().is_empty());
        assert!(!lock.active());
        assert_eq!(lock.iterations(), 0);
        assert!(lock.client().is_none());
    }

    #[test]
    fn test_new_with_options() {
        let lock = Lock::builder()
            .table("mytable")
            .name("mylock")
            .id("custom-id")
            .duration(5)
            .debug(true)
            .build()
            .expect("build should succeed");

        assert_eq!(lock.id(), "custom-id");
        assert_eq!(lock.duration(), 5);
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
        let lock = Lock::builder()
            .table("t")
            .name("n")
            .duration(2)
            .build()
            .expect("build should succeed");

        assert_eq!(lock.duration(), 5);
    }

    #[test]
    fn test_token_set_get() {
        let lock = Lock::builder()
            .table("t")
            .name("n")
            .build()
            .expect("build should succeed");

        assert_eq!(lock.token(), 0);

        let now = OffsetDateTime::now_utc();
        lock.set_token(Some(now));
        assert_eq!(lock.token(), now.unix_timestamp_nanos() as i64);
    }

    #[test]
    fn test_token_concurrency() {
        let lock = Lock::builder()
            .table("t")
            .name("n")
            .build()
            .expect("build should succeed");

        let mut handles = Vec::new();
        for _ in 0..100 {
            let l1 = lock.clone();
            handles.push(thread::spawn(move || {
                l1.set_token(Some(OffsetDateTime::now_utc()));
            }));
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
    fn test_err_already_exists() {
        assert!(!err_already_exists(&Status::internal("something else")));
        assert!(err_already_exists(&Status::already_exists("exists")));
        assert!(err_already_exists(&Status::unknown("Table ALREADY EXISTS in schema")));
        assert!(err_already_exists(&Status::invalid_argument(
            "Duplicate name in schema: foo"
        )));
    }

    #[test]
    fn test_leader_callback() {
        let events: Arc<Mutex<Vec<LeaderState>>> = Arc::new(Mutex::new(Vec::new()));
        let events_cb = events.clone();

        let lock = Lock::builder()
            .table("t")
            .name("n")
            .leader_callback(move |_cancel, state| {
                events_cb.lock().unwrap().push(state);
            })
            .build()
            .expect("build should succeed");

        let cb = lock.cb_leader().expect("callback should be set");
        let now = OffsetDateTime::now_utc();
        lock.set_token(Some(now));

        cb(
            CancellationToken::new(),
            LeaderState {
                leader: true,
                token: lock.token(),
            },
        );
        cb(
            CancellationToken::new(),
            LeaderState {
                leader: false,
                token: 0,
            },
        );

        let got = events.lock().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(
            got[0],
            LeaderState {
                leader: true,
                token: now.unix_timestamp_nanos() as i64
            }
        );
        assert_eq!(
            got[1],
            LeaderState {
                leader: false,
                token: 0
            }
        );
    }
}
