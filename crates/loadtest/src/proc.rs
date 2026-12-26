//! A process through `/proc/<pid>`: CPU time, memory, threads.

use std::time::Duration;

use anyhow::{Context, Result};

/// Ticks per second of `utime`/`stime` in `/proc/<pid>/stat`: USER_HZ, which is 100 on Linux on all
/// platforms (part of the ABI, does not depend on `CONFIG_HZ`).
const TICKS_PER_SEC: f64 = 100.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    /// CPU time since the start (user + system), ticks.
    pub cpu_ticks: u64,
    pub rss_kb: u64,
    /// Peak RSS since the start.
    pub hwm_kb: u64,
    pub threads: u64,
}

pub fn sample(pid: u32) -> Result<Sample> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .with_context(|| format!("cannot read /proc/{pid}/stat: is the process running?"))?;
    let status = std::fs::read_to_string(format!("/proc/{pid}/status"))
        .with_context(|| format!("cannot read /proc/{pid}/status"))?;
    let (rss_kb, hwm_kb, threads) = parse_status(&status)?;
    Ok(Sample {
        cpu_ticks: parse_stat(&stat)?,
        rss_kb,
        hwm_kb,
        threads,
    })
}

/// Percentage of one core between two samples.
pub fn cpu_pct(then: &Sample, now: &Sample, elapsed: Duration) -> Option<f64> {
    let secs = elapsed.as_secs_f64();
    if secs <= 0.0 {
        return None;
    }
    let ticks = now.cpu_ticks.saturating_sub(then.cpu_ticks) as f64;
    Some(ticks / TICKS_PER_SEC / secs * 100.0)
}

/// `utime + stime` from `/proc/<pid>/stat`. The process name in parentheses may contain spaces and
/// parentheses, so fields are counted after the last `)`: there field 3 (`state`) is the first, and
/// `utime` and `stime` (fields 14 and 15) are the 12th and the 13th.
pub fn parse_stat(stat: &str) -> Result<u64> {
    let rest = stat
        .rsplit_once(')')
        .map(|(_, rest)| rest)
        .context("no process name in /proc/<pid>/stat")?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let field = |i: usize| -> Result<u64> {
        let raw = fields.get(i).context("/proc/<pid>/stat is too short")?;
        raw.parse().context("not a number in /proc/<pid>/stat")
    };
    Ok(field(11)? + field(12)?)
}

/// `VmRSS`, `VmHWM` (kB) and `Threads` from `/proc/<pid>/status`.
pub fn parse_status(status: &str) -> Result<(u64, u64, u64)> {
    let value = |name: &str| -> Result<u64> {
        let line = status
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
            .with_context(|| format!("no {name} in /proc/<pid>/status"))?;
        let number = line.split_whitespace().next().unwrap_or_default();
        number
            .parse()
            .with_context(|| format!("not a number in {name}"))
    };
    Ok((value("VmRSS")?, value("VmHWM")?, value("Threads")?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const STAT: &str = include_str!("../tests/fixtures/stat");
    const STATUS: &str = include_str!("../tests/fixtures/status");

    #[test]
    fn cpu_time_is_counted_after_the_process_name() {
        // In the fixture utime = 1234, stime = 567, and the name has a parenthesis and a space.
        assert_eq!(parse_stat(STAT).expect("valid"), 1234 + 567);
        assert!(parse_stat("42 (x) S 1").is_err());
        assert!(parse_stat("garbage").is_err());
    }

    #[test]
    fn memory_and_threads_come_from_status() {
        assert_eq!(parse_status(STATUS).expect("valid"), (123_456, 234_567, 17));
        assert!(parse_status("VmRSS: 1 kB\n").is_err());
    }

    #[test]
    fn own_process_can_be_sampled() {
        let own = sample(std::process::id()).expect("own process");
        assert!(own.rss_kb > 0 && own.hwm_kb >= own.rss_kb && own.threads >= 1);
    }
}
