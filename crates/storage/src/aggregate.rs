//! Hourly and daily aggregates. The database stores sums and counts, while means, the circular mean
//! of wind direction and the like are computed here, in pure functions that are easy to test.

use chrono::{DateTime, Utc};

/// Resolution of an aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    Hour,
    Day,
}

/// Mean, minimum and maximum of a metric over an interval. `None`: there were no measurements.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Stat {
    pub avg: Option<f32>,
    pub min: Option<f32>,
    pub max: Option<f32>,
}

/// One point of an aggregate: values over the interval `[bucket, bucket + resolution)`,
/// precipitation over `(bucket, bucket + resolution]`.
#[derive(Debug, Clone, PartialEq)]
pub struct Aggregate {
    /// Start of the interval (UTC).
    pub bucket: DateTime<Utc>,
    /// How many observations fell into the interval. 0: the interval has only precipitation.
    pub samples: i64,
    pub temperature: Stat,
    pub dew_point: Stat,
    pub relative_humidity: Stat,
    pub wind_speed: Stat,
    /// Circular mean of the direction, degrees [0, 360). `None`: no data, or there is no prevailing
    /// direction (winds from different sides cancel each other out).
    pub wind_direction: Option<f32>,
    pub pressure_station: Stat,
    pub pressure_msl: Stat,
    pub visibility: Stat,
    /// Precipitation over the interval, mm: for an hour, from the report that closes it; for a day,
    /// the sum of the hours.
    pub precipitation: Option<f32>,
    /// For a daily aggregate: how many hours out of 24 have precipitation data. With fewer than 24
    /// the sum is too low. For an hourly one, `None`.
    pub precipitation_hours: Option<i64>,
}

/// Sum and count of the values of a metric: what the database stores.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct Sums {
    pub sum: Option<f64>,
    pub n: Option<i64>,
    pub min: Option<f32>,
    pub max: Option<f32>,
}

impl Sums {
    pub fn stat(self) -> Stat {
        let avg = match (self.sum, self.n) {
            (Some(sum), Some(n)) if n > 0 => Some((sum / n as f64) as f32),
            _ => None,
        };
        Stat {
            avg,
            min: self.min,
            max: self.max,
        }
    }
}

/// If the mean unit vector of the direction is shorter than this, there is no prevailing direction.
/// 0.1 means that directions are spread almost evenly around the circle.
const MIN_MEAN_RESULTANT: f64 = 0.1;

/// Circular mean from the sums of sin and cos (in radians) of `n` directions.
pub(crate) fn mean_direction(
    sin_sum: Option<f64>,
    cos_sum: Option<f64>,
    n: Option<i64>,
) -> Option<f32> {
    let (s, c, n) = (sin_sum?, cos_sum?, n?);
    if n <= 0 {
        return None;
    }
    let resultant = s.hypot(c) / n as f64;
    if resultant < MIN_MEAN_RESULTANT {
        return None;
    }
    let degrees = s.atan2(c).to_degrees().rem_euclid(360.0);
    // rem_euclid may return exactly 360.0 because of rounding.
    Some(if degrees >= 360.0 {
        0.0
    } else {
        degrees as f32
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sums_of(dirs: &[f64]) -> (Option<f64>, Option<f64>, Option<i64>) {
        let s = dirs.iter().map(|d| d.to_radians().sin()).sum();
        let c = dirs.iter().map(|d| d.to_radians().cos()).sum();
        (Some(s), Some(c), Some(dirs.len() as i64))
    }

    fn close(a: Option<f32>, b: f32) -> bool {
        a.is_some_and(|a| (a - b).abs() < 1e-3)
    }

    #[test]
    fn mean_direction_across_north() {
        let (s, c, n) = sums_of(&[350.0, 10.0]);
        let d = mean_direction(s, c, n);
        // 0° and 360° are the same direction.
        assert!(close(d, 0.0) || close(d, 360.0), "{d:?}");
    }

    #[test]
    fn mean_direction_is_in_0_360() {
        let (s, c, n) = sums_of(&[260.0, 280.0]);
        assert!(close(mean_direction(s, c, n), 270.0));
        let (s, c, n) = sums_of(&[80.0, 100.0]);
        assert!(close(mean_direction(s, c, n), 90.0));
    }

    #[test]
    fn opposite_directions_have_no_mean() {
        let (s, c, n) = sums_of(&[0.0, 180.0]);
        assert_eq!(mean_direction(s, c, n), None);
    }

    #[test]
    fn no_data_no_direction() {
        assert_eq!(mean_direction(None, None, Some(0)), None);
        assert_eq!(mean_direction(Some(0.0), Some(0.0), Some(0)), None);
    }

    #[test]
    fn stat_average_is_sum_over_n() {
        let s = Sums {
            sum: Some(30.0),
            n: Some(4),
            min: Some(5.0),
            max: Some(10.0),
        };
        assert_eq!(
            s.stat(),
            Stat {
                avg: Some(7.5),
                min: Some(5.0),
                max: Some(10.0)
            }
        );
        assert_eq!(Sums::default().stat(), Stat::default());
    }
}
