//! Conversion of provider units to SI.
//!
//! The provider gives the unit as a string (as in the source), and the function returns the value
//! in the SI unit of the metric. An unknown unit is an error: it is better to lose a value than to
//! store it in wrong units.

use thiserror::Error;

use crate::metric::Metric;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unsupported unit {unit:?} for metric {metric}")]
pub struct UnitError {
    pub metric: &'static str,
    pub unit: String,
}

const KMH_TO_MS: f64 = 1.0 / 3.6;
const KNOT_TO_MS: f64 = 1852.0 / 3600.0;

/// Converts `value`, measured in `unit`, to the SI unit of `metric`.
pub fn to_si(metric: Metric, value: f64, unit: &str) -> Result<f32, UnitError> {
    let (factor, offset) = match (metric, unit.trim()) {
        (Metric::Temperature | Metric::DewPoint, "°C" | "C" | "degC") => (1.0, 0.0),
        (Metric::Temperature | Metric::DewPoint, "K") => (1.0, -273.15),

        (Metric::RelativeHumidity, "%") => (1.0, 0.0),

        (Metric::WindSpeed, "m/s") => (1.0, 0.0),
        (Metric::WindSpeed, "km/h") => (KMH_TO_MS, 0.0),
        (Metric::WindSpeed, "knots" | "kt" | "kn") => (KNOT_TO_MS, 0.0),

        (Metric::WindDirection, "°" | "deg" | "degrees") => (1.0, 0.0),

        (Metric::PressureStation | Metric::PressureMsl, "hPa" | "mbar" | "mb") => (1.0, 0.0),
        (Metric::PressureStation | Metric::PressureMsl, "kPa") => (10.0, 0.0),
        (Metric::PressureStation | Metric::PressureMsl, "Pa") => (0.01, 0.0),

        (Metric::Visibility, "m") => (1.0, 0.0),
        (Metric::Visibility, "km") => (1000.0, 0.0),

        (Metric::Precipitation1h, "mm" | "kg/m²" | "kg/m2") => (1.0, 0.0),

        _ => {
            return Err(UnitError {
                metric: metric.name(),
                unit: unit.to_owned(),
            });
        }
    };

    // Computed in f64 and narrowed to f32 only at the end, so that rounding errors do not add up.
    Ok((value * factor + offset) as f32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_converts(metric: Metric, value: f64, unit: &str, expected: f32) {
        let converted = to_si(metric, value, unit).expect("supported unit");
        assert!((converted - expected).abs() < 1e-4, "{converted}");
    }

    #[test]
    fn kmh_to_ms() {
        assert_converts(Metric::WindSpeed, 36.0, "km/h", 10.0);
    }

    #[test]
    fn knots_to_ms() {
        assert_converts(Metric::WindSpeed, 10.0, "knots", 5.14444);
    }

    #[test]
    fn kelvin_to_celsius() {
        assert_converts(Metric::Temperature, 273.15, "K", 0.0);
    }

    #[test]
    fn km_to_m_and_kpa_to_hpa() {
        assert_eq!(to_si(Metric::Visibility, 2.5, "km"), Ok(2500.0));
        assert_converts(Metric::PressureMsl, 101.3, "kPa", 1013.0);
    }

    #[test]
    fn unknown_unit_is_an_error() {
        assert!(to_si(Metric::WindSpeed, 10.0, "mph").is_err());
        // A unit of another metric is an error too: km/h makes no sense for temperature.
        assert!(to_si(Metric::Temperature, 10.0, "km/h").is_err());
    }
}
