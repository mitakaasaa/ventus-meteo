//! What the parsers of different sources do with values in the same way.

use ventus_core::derive::{dew_point, saturated};
use ventus_core::units::to_si;
use ventus_core::{Metric, Metrics};

/// Converts a value from a WMO report to SI. `None`: unusable, because of an unknown unit, a
/// placeholder (−32767) or a value outside the physical limits.
pub(crate) fn convert(metric: Metric, raw: f64, unit: &str) -> Option<f32> {
    let value = to_si(metric, raw, unit).ok()?;
    let value = match metric {
        Metric::RelativeHumidity => saturated(value),
        // −0.1 is a trace of precipitation (less than 0.05 mm) in WMO reports.
        Metric::Precipitation1h if (-0.1001..0.0).contains(&value) => 0.0,
        _ => value,
    };
    metric.is_plausible(value).then_some(value)
}

/// Precipitation of a national network, mm. A negative value down to −0.1 is a trace: there was
/// precipitation, but less than 0.1 mm.
pub(crate) fn trace_as_zero(mm: f64) -> f64 {
    if (-0.1..0.0).contains(&mm) { 0.0 } else { mm }
}

/// The dew point by temperature and humidity, for sources that do not give it.
pub(crate) fn derived_dew_point(metrics: &Metrics) -> Option<f32> {
    let (temperature, humidity) = metrics.temperature.zip(metrics.relative_humidity)?;
    dew_point(temperature, humidity)
        .map(|dew| (dew * 10.0).round() / 10.0)
        .filter(|dew| Metric::DewPoint.is_plausible(*dew))
}
