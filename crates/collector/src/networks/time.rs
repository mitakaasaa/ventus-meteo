//! Local time of the sources that do not write UTC.

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, TimeDelta, Utc, Weekday};

/// Time in an EU country converted to UTC. `winter` is the offset in winter, hours; in summer it is
/// an hour more.
///
/// In autumn the hour before the clock change comes twice: we take the last of the moments that has
/// already come by `now` (the data is fresh). In spring the skipped hour does not exist: `None`.
pub(super) fn eu_local_to_utc(
    local: NaiveDateTime,
    winter: i64,
    now: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    let candidate = |offset: i64, summer: bool| {
        let utc = (local - TimeDelta::hours(offset)).and_utc();
        (is_summer(utc)? == summer).then_some(utc)
    };
    match (candidate(winter + 1, true), candidate(winter, false)) {
        (Some(first), Some(second)) => Some(if second > now { first } else { second }),
        (one, other) => one.or(other),
    }
}

/// EU summer time: from 01:00 UTC on the last Sunday of March to 01:00 UTC on the last Sunday of
/// October.
fn is_summer(utc: DateTime<Utc>) -> Option<bool> {
    let switch = |month| {
        let last = NaiveDate::from_ymd_opt(utc.year(), month, 31)?;
        let sunday = last - TimeDelta::days(last.weekday().days_since(Weekday::Sun).into());
        Some(sunday.and_hms_opt(1, 0, 0)?.and_utc())
    };
    Some(utc >= switch(3)? && utc < switch(10)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().expect("valid time")
    }

    fn local(s: &str) -> NaiveDateTime {
        s.parse().expect("valid time")
    }

    #[test]
    fn follows_the_summer_time() {
        let now = utc("2027-01-01T00:00:00Z");
        for (winter, from, to) in [
            (2, "2026-12-22T23:30:00", "2026-12-22T21:30:00Z"),
            // Cyprus, a copy of the file from a web archive: Last-Modified is 14:25 UTC.
            (2, "2026-07-17T17:20:00", "2026-07-17T14:20:00Z"),
            (1, "2026-07-01T00:10:00", "2026-06-30T22:10:00Z"),
            // The last minutes of winter time and the first of summer time: 29 March 2026.
            (1, "2026-03-29T01:59:00", "2026-03-29T00:59:00Z"),
            (1, "2026-03-29T03:00:00", "2026-03-29T01:00:00Z"),
            (1, "2026-10-25T03:00:00", "2026-10-25T02:00:00Z"),
        ] {
            let got = eu_local_to_utc(local(from), winter, now);
            assert_eq!(got, Some(utc(to)), "{from}");
        }
        let skipped = local("2026-03-29T02:30:00");
        assert_eq!(eu_local_to_utc(skipped, 1, now), None);
    }

    #[test]
    fn repeated_hour_is_resolved_by_the_clock() {
        // 25 October 2026: 02:50 local time is 00:50 and 01:50 UTC.
        let twice = local("2026-10-25T02:50:00");
        for (now, expected) in [
            ("2026-10-25T00:58:00Z", "2026-10-25T00:50:00Z"),
            ("2026-10-25T01:58:00Z", "2026-10-25T01:50:00Z"),
        ] {
            let got = eu_local_to_utc(twice, 1, utc(now));
            assert_eq!(got, Some(utc(expected)));
        }
    }
}
