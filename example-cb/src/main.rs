use std::{env, process, sync::Arc, time::Duration};

use anyhow::{Result, bail};
use log::info;
use spindle_rs::clockbound::{Clock, ClockBoundClock, LeaderState, Lock};
use tokio_util::sync::CancellationToken;

fn print_usage() {
    eprintln!(
        "Usage: example-cb [--dsn <postgres_dsn>] [--table <name>] [--name <lock>] \
         [--duration <secs>] [--shm <path>] [--vmclock <path>] [--check-clock] [--dbg]"
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args: Vec<String> = env::args().skip(1).collect();

    let mut dsn = env::var("POSTGRES_DSN").unwrap_or_default();
    let mut table = String::from("testlease");
    let mut name = String::from("mylock");
    let mut duration: u64 = 10;
    let mut shm_path: Option<String> = None;
    let mut vmclock_path: Option<String> = None;
    let mut check_clock = false;
    let mut dbg = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-dsn" | "--dsn" if i + 1 < args.len() => {
                dsn = args[i + 1].clone();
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
            "-duration" | "--duration" if i + 1 < args.len() => {
                duration = args[i + 1].parse()?;
                i += 2;
            }
            "--shm" if i + 1 < args.len() => {
                shm_path = Some(args[i + 1].clone());
                i += 2;
            }
            "--vmclock" if i + 1 < args.len() => {
                vmclock_path = Some(args[i + 1].clone());
                i += 2;
            }
            "--check-clock" => {
                check_clock = true;
                i += 1;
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
                bail!("unknown argument: {other}");
            }
        }
    }

    let clock = match (shm_path.as_deref(), vmclock_path.as_deref()) {
        (Some(shm), Some(vm)) => Arc::new(ClockBoundClock::open_with_paths(shm, vm)?),
        (Some(shm), None) => Arc::new(ClockBoundClock::open_with_paths(shm, "/dev/vmclock0")?),
        (None, Some(vm)) => Arc::new(ClockBoundClock::open_with_paths("/var/run/clockbound/shm1", vm)?),
        (None, None) => Arc::new(ClockBoundClock::open()?),
    };

    if check_clock {
        let reading = clock.now()?;
        let bound_ms = (reading.latest_ns - reading.earliest_ns) as f64 / 1_000_000.0;
        println!(
            "status={} earliest_ns={} latest_ns={} bound_ms={:.3}",
            reading.status, reading.earliest_ns, reading.latest_ns, bound_ms
        );
        return Ok(());
    }

    if dsn.is_empty() {
        print_usage();
        bail!("provide --dsn or set POSTGRES_DSN");
    }

    let id = format!("node-{}", process::id());
    let id_cb = id.clone();

    let lock = Lock::builder()
        .dsn(dsn)
        .table(table)
        .name(name)
        .id(id.clone())
        .duration(duration)
        .ensure_table(true)
        .clock(clock)
        .debug(dbg)
        .leader_callback(move |leader_cancel: CancellationToken, state: LeaderState| {
            let id = id_cb.clone();
            if !state.leader {
                info!("[{id}] lost leadership, stopping work");
                return;
            }

            info!("[{id}] selected as leader, token: {}", state.token);
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(2));
                ticker.tick().await;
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
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        cancel_sig.cancel();
    });

    handle.await?;
    info!("[{id}] shut down");
    Ok(())
}
