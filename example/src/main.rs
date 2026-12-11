use std::{env, process, time::Duration};

use anyhow::Result;
use google_cloud_spanner::{
    admin::{AdminClientConfig, client::Client as AdminClient},
    client::{Client, ClientConfig},
};
use log::{error, info};
use spindle_rs::{LeaderState, Lock};
use tokio_util::sync::CancellationToken;

fn print_usage() {
    eprintln!("Usage: example --db <db_path> [--table <table_name>] [--name <lock_name>] [--dbg]");
    eprintln!("   or: example <db_path> <table_name> [lock_name]");
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args: Vec<String> = env::args().skip(1).collect();

    let mut db_str = String::new();
    let mut table = String::from("testlease");
    let mut name = String::from("mylock");
    let mut dbg = false;

    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-db" | "--db" if i + 1 < args.len() => {
                db_str = args[i + 1].clone();
                i += 2;
            }
            "-table" | "--table" if i + 1 < args.len() => {
                table = args[i + 1].clone();
                i += 2;
            }
            "-name" | "--name" if i + 1 < args.len() => {
                name = args[i + 1].clone();
                i += 2;
            }
            "-dbg" | "--dbg" => {
                dbg = true;
                i += 1;
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => {
                positional.push(other.to_string());
                i += 1;
            }
        }
    }

    if db_str.is_empty() && !positional.is_empty() {
        db_str = positional[0].clone();
        if positional.len() >= 2 {
            table = positional[1].clone();
        }
        if positional.len() >= 3 {
            name = positional[2].clone();
        }
    }

    if db_str.is_empty() {
        error!("provide the Spanner database path");
        print_usage();
        return Ok(());
    }

    // Auth depends on the environment's ADC (or SPANNER_EMULATOR_HOST if set).
    let client_config = ClientConfig::default().with_auth().await?;
    let db = Client::new(db_str.clone(), client_config).await?;

    let admin_config = AdminClientConfig::default().with_auth().await?;
    let admin_client = AdminClient::new(admin_config).await?;

    // Try running multiple instances of this binary in separate terminals
    // pointing to the same database, table, and lock name. You should see:
    // - Only one instance logs "doing leader work" at a time.
    // - When you Ctrl+C the leader, it releases the lock and shuts down.
    // - Another instance picks up leadership and starts doing work.
    let id = format!("node-{}", process::id());
    let id_cb = id.clone();

    let lock = Lock::builder()
        .client(db.clone())
        .database_admin_client(admin_client.database().clone())
        .db(db_str)
        .table(table)
        .name(name)
        .id(id.clone())
        .duration(15)
        .debug(dbg)
        .leader_callback(move |leader_cancel: CancellationToken, state: LeaderState| {
            let id = id_cb.clone();
            if !state.leader {
                info!("[{id}] lost leadership, stopping work");
                return;
            }

            info!("[{id}] selected as leader, token: {}", state.token);

            // Do leader work using leader_cancel; cancelled when leadership is lost.
            // Use state.token as a fencing token for downstream conditional writes.
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(2));
                ticker.tick().await; // skip immediate first tick
                loop {
                    tokio::select! {
                        _ = leader_cancel.cancelled() => {
                            info!("[{id}] leader context cancelled");
                            return;
                        }
                        _ = ticker.tick() => {
                            info!("[{id}] doing leader work (token={})", state.token);
                        }
                    }
                }
            });
        })
        .build()?;

    let cancel = CancellationToken::new();
    let handle = lock.run(cancel.clone()).await?;

    let cancel_sig = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            cancel_sig.cancel(); // triggers lock release if this node is the leader
        }
    });

    handle.await?;
    db.close().await;
    info!("[{id}] shut down");

    Ok(())
}
