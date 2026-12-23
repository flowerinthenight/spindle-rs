use std::{
    env,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use spindle_rs::clockbound::{Clock, ClockReading, ClockStatus, Error, LeaderState, Lock};
use tokio::sync::Notify;
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;

struct FakeClock {
    half_width_ns: i64,
}

impl FakeClock {
    fn new(half_width: Duration) -> Arc<Self> {
        Arc::new(Self {
            half_width_ns: half_width.as_nanos() as i64,
        })
    }
}

impl Clock for FakeClock {
    fn now(&self) -> Result<ClockReading, Error> {
        let now_ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
        Ok(ClockReading {
            earliest_ns: now_ns - self.half_width_ns,
            latest_ns: now_ns + self.half_width_ns,
            status: ClockStatus::Synchronized,
        })
    }
}

async fn connect_test_pg() -> Option<(String, tokio_postgres::Client)> {
    let dsn = env::var("POSTGRES_DSN").unwrap_or_default();
    if dsn.is_empty() {
        eprintln!("POSTGRES_DSN is not set. Skipping PostgreSQL integration test.");
        return None;
    }
    let (client, connection) = tokio_postgres::connect(&dsn, NoTls)
        .await
        .expect("failed to connect to PostgreSQL");
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("PostgreSQL connection error: {e}");
        }
    });
    Some((dsn, client))
}

#[tokio::test]
async fn test_postgres_failover() {
    let Some((dsn, pg)) = connect_test_pg().await else {
        return;
    };

    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000;
    let table_name = format!("spindle_cb_test_{nanos}");
    let lock_name = "my_test_lock";
    let lease_duration = 5u64;

    let token_a = Arc::new(AtomicI64::new(0));
    let token_b = Arc::new(AtomicI64::new(0));
    let leader_b = Arc::new(AtomicBool::new(false));
    let node_a_leader = Arc::new(Notify::new());
    let node_b_leader = Arc::new(Notify::new());

    let ta_cb = token_a.clone();
    let na_cb = node_a_leader.clone();
    let lock_a = Lock::builder()
        .dsn(dsn.clone())
        .table(&table_name)
        .name(lock_name)
        .duration(lease_duration)
        .id("node-A")
        .ensure_table(true)
        .clock(FakeClock::new(Duration::from_millis(2)))
        .leader_callback(move |_cancel, state: LeaderState| {
            if state.leader {
                ta_cb.store(state.token, Ordering::Release);
                na_cb.notify_one();
            }
        })
        .build()
        .expect("build lock_a");

    let cancel_a = CancellationToken::new();
    let handle_a = lock_a.run(cancel_a.clone()).await.expect("run lock_a");
    tokio::time::timeout(Duration::from_secs(10), node_a_leader.notified())
        .await
        .expect("Node A did not become leader in time");

    let tb_cb = token_b.clone();
    let lb_cb = leader_b.clone();
    let nb_cb = node_b_leader.clone();
    let lock_b = Lock::builder()
        .dsn(dsn)
        .table(&table_name)
        .name(lock_name)
        .duration(lease_duration)
        .id("node-B")
        .clock(FakeClock::new(Duration::from_millis(2)))
        .leader_callback(move |_cancel, state: LeaderState| {
            lb_cb.store(state.leader, Ordering::Release);
            if state.leader {
                tb_cb.store(state.token, Ordering::Release);
                nb_cb.notify_one();
            }
        })
        .build()
        .expect("build lock_b");

    let cancel_b = CancellationToken::new();
    let handle_b = lock_b.run(cancel_b.clone()).await.expect("run lock_b");

    tokio::time::sleep(Duration::from_secs(lease_duration)).await;
    assert!(
        !leader_b.load(Ordering::Acquire),
        "Node B became leader while Node A was still active"
    );

    cancel_a.cancel();
    handle_a.await.expect("join handle_a");

    tokio::time::timeout(Duration::from_secs(lease_duration * 2 + 10), node_b_leader.notified())
        .await
        .expect("Node B did not become leader after Node A was cancelled");

    assert!(
        token_b.load(Ordering::Acquire) > token_a.load(Ordering::Acquire),
        "expected strictly monotonic token: tokenB={} <= tokenA={}",
        token_b.load(Ordering::Acquire),
        token_a.load(Ordering::Acquire)
    );

    cancel_b.cancel();
    handle_b.await.expect("join handle_b");
    let _ = pg.batch_execute(&format!("DROP TABLE IF EXISTS {table_name}")).await;
}

#[tokio::test]
async fn test_postgres_token_superseded() {
    let Some((dsn, pg)) = connect_test_pg().await else {
        return;
    };

    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000;
    let table_name = format!("spindle_cb_sup_{nanos}");
    let lock_name = "my_test_superseded_lock";
    let lease_duration = 5u64;

    let leader_token = Arc::new(AtomicI64::new(0));
    let lost_flag = Arc::new(AtomicBool::new(false));
    let lost_notify = Arc::new(Notify::new());
    let leader_cancel_slot: Arc<Mutex<Option<CancellationToken>>> = Arc::new(Mutex::new(None));

    let lt_cb = leader_token.clone();
    let lf_cb = lost_flag.clone();
    let ln_cb = lost_notify.clone();
    let lc_cb = leader_cancel_slot.clone();

    let lock_a = Lock::builder()
        .dsn(dsn)
        .table(&table_name)
        .name(lock_name)
        .duration(lease_duration)
        .id("node-A")
        .ensure_table(true)
        .clock(FakeClock::new(Duration::from_millis(2)))
        .leader_callback(move |lctx, state: LeaderState| {
            if state.leader {
                lt_cb.store(state.token, Ordering::Release);
                *lc_cb.lock().unwrap() = Some(lctx);
            } else if lt_cb.load(Ordering::Acquire) > 0 && !lf_cb.swap(true, Ordering::AcqRel) {
                ln_cb.notify_one();
            }
        })
        .build()
        .expect("build lock_a");

    let cancel_a = CancellationToken::new();
    let handle_a = lock_a.run(cancel_a.clone()).await.expect("run lock_a");

    let mut became_leader = false;
    for _ in 0..50 {
        if leader_token.load(Ordering::Acquire) > 0 {
            became_leader = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(became_leader, "Node A did not become leader in time");

    let future_ns = (SystemTime::now() + Duration::from_secs(60))
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    pg.execute(
        &format!("UPDATE {table_name} SET owner = $1, token = token + 1, lease_until = $2 WHERE name = $3"),
        &[&"rogue-node", &future_ns, &lock_name],
    )
    .await
    .expect("manually supersede token");

    tokio::time::timeout(Duration::from_secs(lease_duration + 3), lost_notify.notified())
        .await
        .expect("Node A did not lose leadership after token was superseded");

    let lctx = leader_cancel_slot.lock().unwrap().clone().expect("leader token");
    assert!(
        lctx.is_cancelled(),
        "leader CancellationToken should be cancelled when token is superseded"
    );

    cancel_a.cancel();
    handle_a.await.expect("join handle_a");
    let _ = pg.batch_execute(&format!("DROP TABLE IF EXISTS {table_name}")).await;
}
