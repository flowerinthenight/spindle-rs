use std::{fmt, sync::Mutex};

use clock_bound::{Client as CbClient, ClockStatus as CbStatus, nix::sys::time::TimeSpec};

use crate::clockbound::Error;

/// Clock synchronization status matching AWS ClockBound 3.0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockStatus {
    Unknown,
    Synchronized,
    FreeRunning,
    Disrupted,
}

impl fmt::Display for ClockStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            ClockStatus::Unknown => "UNKNOWN",
            ClockStatus::Synchronized => "SYNCHRONIZED",
            ClockStatus::FreeRunning => "FREE_RUNNING",
            ClockStatus::Disrupted => "DISRUPTED",
        };
        f.write_str(s)
    }
}

/// Bounded timestamp interval `[earliest_ns, latest_ns]` (Unix nanoseconds)
/// bracketing true physical time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockReading {
    pub earliest_ns: i64,
    pub latest_ns: i64,
    pub status: ClockStatus,
}

/// Provides bounded physical timestamps from AWS ClockBound or a test double.
pub trait Clock: Send + Sync {
    fn now(&self) -> Result<ClockReading, Error>;
}

/// Native pure-Rust AWS ClockBound 3.0 client reading shared memory directly.
pub struct ClockBoundClock {
    client: Mutex<CbClient>,
}

impl ClockBoundClock {
    /// Opens the ClockBound 3.0 client using default shared memory and VMClock paths.
    pub fn open() -> Result<Self, Error> {
        let client = CbClient::new().map_err(|e| Error::ClockBound(format!("open failed: {e}")))?;
        Ok(Self {
            client: Mutex::new(client),
        })
    }

    /// Opens the ClockBound 3.0 client using custom shared memory and VMClock paths.
    pub fn open_with_paths(shm_path: &str, vmclock_path: &str) -> Result<Self, Error> {
        let client = CbClient::new_with_paths(shm_path, vmclock_path)
            .map_err(|e| Error::ClockBound(format!("open failed: {e}")))?;
        Ok(Self {
            client: Mutex::new(client),
        })
    }
}

impl Clock for ClockBoundClock {
    fn now(&self) -> Result<ClockReading, Error> {
        let mut client = self.client.lock().unwrap_or_else(|e| e.into_inner());
        let window = client.now().map_err(|e| Error::ClockBound(e.to_string()))?;
        let earliest_ns = timespec_to_nanos(window.earliest())?;
        let latest_ns = timespec_to_nanos(window.latest())?;
        let status = match window.clock_status() {
            CbStatus::Unknown => ClockStatus::Unknown,
            CbStatus::Synchronized => ClockStatus::Synchronized,
            CbStatus::FreeRunning => ClockStatus::FreeRunning,
            CbStatus::Disrupted => ClockStatus::Disrupted,
        };
        Ok(ClockReading {
            earliest_ns,
            latest_ns,
            status,
        })
    }
}

fn timespec_to_nanos(ts: TimeSpec) -> Result<i64, Error> {
    let sec = ts.tv_sec();
    let nsec = ts.tv_nsec();
    sec.checked_mul(1_000_000_000)
        .and_then(|s| s.checked_add(nsec))
        .ok_or_else(|| Error::ClockUnsynchronized(format!("timestamp overflow: {sec}s {nsec}ns")))
}

/// Validates a ClockBound reading, failing closed unless status is
/// [`ClockStatus::Synchronized`] and bounds satisfy `0 < earliest_ns <= latest_ns`.
pub(crate) fn safe_now(clock: &dyn Clock) -> Result<ClockReading, Error> {
    let r = clock.now()?;
    if r.status != ClockStatus::Synchronized {
        return Err(Error::ClockUnsynchronized(format!("status={}", r.status)));
    }
    if r.earliest_ns <= 0 || r.latest_ns <= 0 || r.earliest_ns > r.latest_ns {
        return Err(Error::ClockUnsynchronized(format!(
            "invalid bounds [{}, {}]",
            r.earliest_ns, r.latest_ns
        )));
    }
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clock_bound::test_utils::{VMClockClockStatus, VMClockShmBody, VMClockShmWrite, VMClockShmWriter};
    use std::{
        fs,
        mem::size_of,
        path::Path,
        sync::atomic::{AtomicU64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    const SHM_MAGIC: [u32; 2] = [0x414D_5A4E, 0x4342_0200];
    static FILE_SEQ: AtomicU64 = AtomicU64::new(0);

    #[repr(C, align(8))]
    struct TestShmHeader {
        magic: [u32; 2],
        segsize: u32,
        version: u16,
        generation: u16,
    }

    #[repr(C)]
    struct TestTimeSpec {
        tv_sec: i64,
        tv_nsec: i64,
    }

    #[repr(C)]
    struct TestCebV3 {
        as_of_tsc: u64,
        as_of: TestTimeSpec,
        void_after: TestTimeSpec,
        period_frac: u64,
        period_err_frac: u64,
        bound_nsec: i64,
        disruption_marker: u64,
        max_drift_ppb: u32,
        clock_status: i32,
        clock_disruption_support_enabled: u8,
        period_shift: u8,
        period_err_shift: u8,
        _padding: [u8; 5],
    }

    #[cfg(target_arch = "aarch64")]
    fn read_tsc() -> u64 {
        let rv: u64;
        unsafe {
            std::arch::asm!("isb; mrs {}, cntvct_el0; isb;", out(reg) rv);
        }
        rv
    }

    #[cfg(target_arch = "x86_64")]
    fn read_tsc() -> u64 {
        unsafe { core::arch::x86_64::_rdtsc() }
    }

    fn as_bytes<T>(val: &T) -> &[u8] {
        unsafe { std::slice::from_raw_parts((val as *const T).cast::<u8>(), size_of::<T>()) }
    }

    fn write_cb_v3_segment(path: &Path, disruption_marker: u64, now_sec: i64, as_of_tsc: u64) {
        let ceb = TestCebV3 {
            as_of_tsc,
            as_of: TestTimeSpec {
                tv_sec: now_sec,
                tv_nsec: 0,
            },
            void_after: TestTimeSpec {
                tv_sec: now_sec + 60,
                tv_nsec: 0,
            },
            // ~0.93 ns/tick and ~1e-6 relative period error.
            period_frac: 1u64 << 63,
            period_err_frac: 1u64 << 63,
            bound_nsec: 500_000,
            disruption_marker,
            max_drift_ppb: 1000,
            clock_status: 1, // Synchronized (repr(i32))
            clock_disruption_support_enabled: 1,
            period_shift: 29,
            period_err_shift: 19,
            _padding: [0; 5],
        };

        let header = TestShmHeader {
            magic: SHM_MAGIC,
            segsize: (size_of::<TestShmHeader>() + size_of::<TestCebV3>()) as u32,
            version: 0x0303,
            generation: 2,
        };

        let mut buf = Vec::with_capacity(size_of::<TestShmHeader>() + size_of::<TestCebV3>());
        buf.extend_from_slice(as_bytes(&header));
        buf.extend_from_slice(as_bytes(&ceb));
        fs::write(path, buf).expect("write clockbound v3 shm segment");
    }

    #[test]
    fn clockbound_clock_reads_v3_shm_and_detects_disruption() {
        let seq = FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("spindle-cb-shm-{}-{seq}", std::process::id()));
        fs::create_dir_all(&dir).expect("create temp dir");
        let cb_path = dir.join("shm1");
        let vm_path = dir.join("vmclock0");

        let now_sec = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_secs() as i64;
        write_cb_v3_segment(&cb_path, 1, now_sec, read_tsc());

        let mut vm_writer = VMClockShmWriter::new(&vm_path).expect("create vmclock writer");
        vm_writer.write(&VMClockShmBody {
            disruption_marker: 1,
            clock_status: VMClockClockStatus::Synchronized,
            ..VMClockShmBody::default()
        });

        let clock = ClockBoundClock::open_with_paths(cb_path.to_str().unwrap(), vm_path.to_str().unwrap())
            .expect("open ClockBoundClock on v3 shm");

        let reading = safe_now(&clock).expect("expected synchronized ClockBound reading");
        assert_eq!(reading.status, ClockStatus::Synchronized);
        assert!(reading.earliest_ns > 0);
        assert!(reading.earliest_ns <= reading.latest_ns);
        let expected_ns = now_sec * 1_000_000_000;
        assert!(
            (reading.earliest_ns - expected_ns).abs() < 5_000_000_000,
            "earliest_ns {} too far from {}",
            reading.earliest_ns,
            expected_ns
        );

        // Simulate a VMClock disruption event (live migration / marker change).
        vm_writer.write(&VMClockShmBody {
            disruption_marker: 2,
            clock_status: VMClockClockStatus::Synchronized,
            ..VMClockShmBody::default()
        });
        let disrupted = clock.now().expect("read disrupted clock");
        assert_eq!(disrupted.status, ClockStatus::Disrupted);
        assert!(matches!(safe_now(&clock), Err(Error::ClockUnsynchronized(_))));

        // Missing SHM path must fail cleanly on open.
        let missing = dir.join("does-not-exist");
        assert!(matches!(
            ClockBoundClock::open_with_paths(missing.to_str().unwrap(), vm_path.to_str().unwrap()),
            Err(Error::ClockBound(_))
        ));

        drop(vm_writer);
        let _ = fs::remove_dir_all(&dir);
    }
}
