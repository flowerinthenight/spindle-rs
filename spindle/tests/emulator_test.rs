use std::{
    env,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use google_cloud_gax::grpc::Code;
use google_cloud_googleapis::spanner::admin::{
    database::v1::CreateDatabaseRequest,
    instance::v1::{CreateInstanceRequest, Instance},
};
use google_cloud_spanner::{
    admin::{AdminClientConfig, client::Client as AdminClient},
    client::{Client, ClientConfig},
    statement::Statement,
};
use spindle_rs::{LeaderState, Lock};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const PROJECT_ID: &str = "test-project";
const INSTANCE_ID: &str = "test-instance";

async fn setup_emulator_db(extra_statements: Vec<String>) -> Option<(AdminClient, Client, String)> {
    if env::var("SPANNER_EMULATOR_HOST").unwrap_or_default().is_empty() {
        eprintln!("SPANNER_EMULATOR_HOST is not set. Skipping emulator integration test.");
        return None;
    }

    let admin_config = AdminClientConfig::default()
        .with_auth()
        .await
        .expect("admin config with_auth failed");
    let admin_client = AdminClient::new(admin_config)
        .await
        .expect("failed to create admin client");

    let create_inst_req = CreateInstanceRequest {
        parent: format!("projects/{PROJECT_ID}"),
        instance_id: INSTANCE_ID.to_string(),
        instance: Some(Instance {
            config: format!("projects/{PROJECT_ID}/instanceConfigs/emulator-config"),
            display_name: "Emulator Instance".to_string(),
            node_count: 1,
            ..Default::default()
        }),
    };

    match admin_client.instance().create_instance(create_inst_req, None).await {
        Ok(mut op) => {
            let _ = op.wait(None).await;
        }
        Err(status) if status.code() == Code::AlreadyExists => {}
        Err(status) => {
            eprintln!("CreateInstance err (might already exist): {status}");
        }
    }

    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000;
    let db_id = format!("db{nanos}");
    let db_path = format!("projects/{PROJECT_ID}/instances/{INSTANCE_ID}/databases/{db_id}");

    let create_db_req = CreateDatabaseRequest {
        parent: format!("projects/{PROJECT_ID}/instances/{INSTANCE_ID}"),
        create_statement: format!("CREATE DATABASE `{db_id}`"),
        extra_statements,
        ..Default::default()
    };

    match admin_client.database().create_database(create_db_req, None).await {
        Ok(mut op) => {
            op.wait(None).await.expect("CreateDatabase wait failed");
        }
        Err(status) if status.code() == Code::AlreadyExists => {}
        Err(status) => panic!("Failed to create database: {status}"),
    }

    let client_config = ClientConfig::default()
        .with_auth()
        .await
        .expect("client config with_auth failed");
    let spanner_client = Client::new(db_path.clone(), client_config)
        .await
        .expect("failed to create Spanner client");

    Some((admin_client, spanner_client, db_path))
}

fn lock_table_ddl(table: &str) -> String {
    format!(
        "CREATE TABLE {table} (
            name STRING(MAX) NOT NULL,
            token TIMESTAMP OPTIONS (allow_commit_timestamp=true),
            owner STRING(MAX)
        ) PRIMARY KEY (name)"
    )
}

#[tokio::test]
async fn test_spanner_emulator_failover() {
    let table_name = "test_lock_table";
    let Some((_admin, spanner_client, _db_path)) = setup_emulator_db(vec![lock_table_ddl(table_name)]).await else {
        return;
    };

    let lock_name = "my_test_lock";
    let lease_duration = 5u64;

    let leader_b = Arc::new(AtomicBool::new(false));
    let node_a_leader = Arc::new(Notify::new());
    let node_a_notified = Arc::new(AtomicBool::new(false));
    let node_b_leader = Arc::new(Notify::new());
    let node_b_notified = Arc::new(AtomicBool::new(false));

    let cancel_a = CancellationToken::new();
    let node_a_leader_cb = node_a_leader.clone();
    let node_a_notified_cb = node_a_notified.clone();

    let lock_a = Lock::builder()
        .client(spanner_client.clone())
        .table(table_name)
        .name(lock_name)
        .duration(lease_duration)
        .id("node-A")
        .leader_callback(move |_lctx, state: LeaderState| {
            if state.leader && !node_a_notified_cb.swap(true, Ordering::AcqRel) {
                node_a_leader_cb.notify_one();
            }
        })
        .build()
        .expect("failed to build lock_a");

    let handle_a = lock_a.run(cancel_a.clone()).await.expect("failed to run lock_a");

    tokio::time::timeout(Duration::from_secs(10), node_a_leader.notified())
        .await
        .expect("Node A did not become leader in time");

    let cancel_b = CancellationToken::new();
    let leader_b_cb = leader_b.clone();
    let node_b_leader_cb = node_b_leader.clone();
    let node_b_notified_cb = node_b_notified.clone();

    let lock_b = Lock::builder()
        .client(spanner_client.clone())
        .table(table_name)
        .name(lock_name)
        .duration(lease_duration)
        .id("node-B")
        .leader_callback(move |_lctx, state: LeaderState| {
            leader_b_cb.store(state.leader, Ordering::Release);
            if state.leader && !node_b_notified_cb.swap(true, Ordering::AcqRel) {
                node_b_leader_cb.notify_one();
            }
        })
        .build()
        .expect("failed to build lock_b");

    let handle_b = lock_b.run(cancel_b.clone()).await.expect("failed to run lock_b");

    // Wait a full lease period to ensure Node B does not take over prematurely.
    tokio::time::sleep(Duration::from_secs(lease_duration)).await;
    assert!(
        !leader_b.load(Ordering::Acquire),
        "Node B became leader while Node A is still active"
    );

    // Cancel Node A and wait for clean release.
    cancel_a.cancel();
    handle_a.await.expect("handle_a join failed");

    // Wait for Node B to take over leadership.
    tokio::time::timeout(Duration::from_secs(lease_duration * 2 + 10), node_b_leader.notified())
        .await
        .expect("Node B did not become leader after Node A was cancelled");

    cancel_b.cancel();
    handle_b.await.expect("handle_b join failed");
    spanner_client.close().await;
}

#[tokio::test]
async fn test_spanner_emulator_token_superseded() {
    let table_name = "test_lock_table";
    let Some((_admin, spanner_client, _db_path)) = setup_emulator_db(vec![lock_table_ddl(table_name)]).await else {
        return;
    };

    let lock_name = "my_test_superseded_lock";
    let lease_duration = 5u64;

    let leader_token = Arc::new(AtomicI64::new(0));
    let lost_flag = Arc::new(AtomicBool::new(false));
    let lost_notify = Arc::new(Notify::new());
    let leader_ctx_slot: Arc<Mutex<Option<CancellationToken>>> = Arc::new(Mutex::new(None));

    let leader_token_cb = leader_token.clone();
    let lost_flag_cb = lost_flag.clone();
    let lost_notify_cb = lost_notify.clone();
    let leader_ctx_cb = leader_ctx_slot.clone();

    let cancel_a = CancellationToken::new();
    let lock_a = Lock::builder()
        .client(spanner_client.clone())
        .table(table_name)
        .name(lock_name)
        .duration(lease_duration)
        .id("node-A")
        .leader_callback(move |lctx, state: LeaderState| {
            if state.leader {
                leader_token_cb.store(state.token, Ordering::Release);
                *leader_ctx_cb.lock().unwrap() = Some(lctx);
            } else if leader_token_cb.load(Ordering::Acquire) > 0 && !lost_flag_cb.swap(true, Ordering::AcqRel) {
                lost_notify_cb.notify_one();
            }
        })
        .build()
        .expect("failed to build lock_a");

    let handle_a = lock_a.run(cancel_a.clone()).await.expect("failed to run lock_a");

    // Wait for Node A to become leader.
    let mut became_leader = false;
    for _ in 0..50 {
        if leader_token.load(Ordering::Acquire) > 0 {
            became_leader = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(became_leader, "Node A did not become leader in time");

    // Manually advance the lock token to simulate being superseded by another process.
    let mut tx = spanner_client
        .begin_read_write_transaction()
        .await
        .expect("begin tx failed");
    let mut stmt = Statement::new(format!(
        "UPDATE {table_name} SET token = PENDING_COMMIT_TIMESTAMP() WHERE name = @name"
    ));
    stmt.add_param("name", &lock_name);
    let res = tx.update(stmt).await;
    tx.end(res, None).await.expect("failed to manually update token");

    // The next heartbeat for Node A will fail with Error::TokenSuperseded and lose leadership.
    tokio::time::timeout(Duration::from_secs(lease_duration + 2), lost_notify.notified())
        .await
        .expect("Node A did not lose leadership in time after token was superseded");

    let lctx = leader_ctx_slot
        .lock()
        .unwrap()
        .clone()
        .expect("leader CancellationToken should have been recorded");
    assert!(
        lctx.is_cancelled(),
        "leader CancellationToken should be cancelled when token is superseded"
    );

    cancel_a.cancel();
    handle_a.await.expect("handle_a join failed");
    spanner_client.close().await;
}

#[tokio::test]
async fn test_spanner_emulator_ensure_lock_table() {
    let Some((admin_client, spanner_client, db_path)) = setup_emulator_db(vec![]).await else {
        return;
    };

    let table_name = "auto_created_lock_table";
    let lock_name = "auto_lock";

    let became_leader = Arc::new(Notify::new());
    let became_leader_cb = became_leader.clone();

    let lock1 = Lock::builder()
        .client(spanner_client.clone())
        .database_admin_client(admin_client.database().clone())
        .db(db_path.clone())
        .table(table_name)
        .name(lock_name)
        .duration(5)
        .id("node-1")
        .leader_callback(move |_lctx, state| {
            if state.leader {
                became_leader_cb.notify_one();
            }
        })
        .build()
        .expect("failed to build lock1");

    let cancel1 = CancellationToken::new();
    let handle1 = lock1
        .run(cancel1.clone())
        .await
        .expect("run should auto-create lock table");

    tokio::time::timeout(Duration::from_secs(10), became_leader.notified())
        .await
        .expect("node-1 did not become leader after auto-creating table");

    // Starting a second lock with admin client on the existing table should succeed idempotently.
    let lock2 = Lock::builder()
        .client(spanner_client.clone())
        .database_admin_client(admin_client.database().clone())
        .db(db_path)
        .table(table_name)
        .name(lock_name)
        .duration(5)
        .id("node-2")
        .build()
        .expect("failed to build lock2");

    let cancel2 = CancellationToken::new();
    let handle2 = lock2
        .run(cancel2.clone())
        .await
        .expect("run should tolerate already-existing lock table");

    cancel1.cancel();
    cancel2.cancel();
    handle1.await.expect("handle1 join failed");
    handle2.await.expect("handle2 join failed");
    spanner_client.close().await;
}
