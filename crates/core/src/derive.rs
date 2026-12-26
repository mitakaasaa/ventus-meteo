//! Metrics that a source does not provide but that follow exactly from others.

/// Magnus coefficients over water (WMO-No. 8, annex 4.B). Over water in freezing weather too: that
/// is how dew point, unlike frost point, is defined.
const A: f64 = 17.62;
const B: f64 = 243.12;

/// Dew point (°C) from temperature (°C) and relative humidity (%). `None` at zero humidity (there
/// is no dew point) and outside the range of the formula.
pub fn dew_point(temperature: f32, relative_humidity: f32) -> Option<f32> {
    let (t, rh) = (f64::from(temperature), f64::from(relative_humidity));
    if !(rh > 0.0 && rh <= 100.0 && t > -B) {
        return None;
    }
    let gamma = (rh / 100.0).ln() + A * t / (B + t);
    let dew = (B * gamma / (A - gamma)) as f32;
    // Dew point is never above the temperature: at 100 % rounding would make it so.
    dew.is_finite().then(|| dew.min(temperature))
}

/// Relative humidity corrected for the sensor: in fog and after rounding it reads slightly above
/// 100 %, which is saturation. Above 102 % it is a fault, and the value is left as is.
pub fn saturated(relative_humidity: f32) -> f32 {
    if (100.0..=102.0).contains(&relative_humidity) {
        100.0
    } else {
        relative_humidity
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_known_values() {
        // The expected values are the same WMO saturation table read backwards.
        for (t, rh, expected) in [
            (20.0, 50.0, 9.3),
            (0.0, 80.0, -3.0),
            (-10.0, 90.0, -11.3),
            (30.0, 20.0, 4.6),
        ] {
            let dew = dew_point(t, rh).expect("defined");
            assert!((dew - expected).abs() < 0.1, "{t} °C, {rh} %: {dew}");
        }
    }

    #[test]
    fn slightly_over_saturated_is_saturated() {
        assert_eq!(saturated(99.9), 99.9);
        assert_eq!(saturated(100.6), 100.0);
        assert_eq!(saturated(102.0), 100.0);
        assert_eq!(saturated(103.0), 103.0);
    }

    #[test]
    fn never_exceeds_temperature_and_needs_humidity() {
        assert_eq!(dew_point(7.5, 100.0), Some(7.5));
        assert_eq!(dew_point(7.5, 0.0), None);
        assert_eq!(dew_point(7.5, 101.0), None);
        assert_eq!(dew_point(f32::NAN, 50.0), None);
    }
}
