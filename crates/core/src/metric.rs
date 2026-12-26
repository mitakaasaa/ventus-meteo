use crate::observation::Metrics;

/// A metric: its name (for the API and MQTT topics), SI unit and physically possible range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Metric {
    Temperature,
    DewPoint,
    RelativeHumidity,
    WindSpeed,
    WindDirection,
    PressureStation,
    PressureMsl,
    Visibility,
    Precipitation1h,
}

impl Metric {
    /// Number of metrics.
    pub const COUNT: usize = 9;

    /// All metrics; the position in the array matches [`Metric::index`].
    pub const ALL: [Metric; Metric::COUNT] = [
        Metric::Temperature,
        Metric::DewPoint,
        Metric::RelativeHumidity,
        Metric::WindSpeed,
        Metric::WindDirection,
        Metric::PressureStation,
        Metric::PressureMsl,
        Metric::Visibility,
        Metric::Precipitation1h,
    ];

    /// Position in [`Metric::ALL`]: the index into per-metric arrays (`[T; Metric::COUNT]`).
    pub const fn index(self) -> usize {
        match self {
            Self::Temperature => 0,
            Self::DewPoint => 1,
            Self::RelativeHumidity => 2,
            Self::WindSpeed => 3,
            Self::WindDirection => 4,
            Self::PressureStation => 5,
            Self::PressureMsl => 6,
            Self::Visibility => 7,
            Self::Precipitation1h => 8,
        }
    }

    /// Name in the API and in MQTT (`metrics` in `weather/{station}`).
    pub fn name(self) -> &'static str {
        match self {
            Self::Temperature => "temperature",
            Self::DewPoint => "dew_point",
            Self::RelativeHumidity => "relative_humidity",
            Self::WindSpeed => "wind_speed",
            Self::WindDirection => "wind_direction",
            Self::PressureStation => "pressure_station",
            Self::PressureMsl => "pressure_msl",
            Self::Visibility => "visibility",
            Self::Precipitation1h => "precipitation_1h",
        }
    }

    /// Metric by its [`Metric::name`] (for example, when reading events from the database).
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|m| m.name() == name)
    }

    /// SI unit in which the metric is stored inside the system.
    pub fn unit(self) -> &'static str {
        match self {
            Self::Temperature | Self::DewPoint => "°C",
            Self::RelativeHumidity => "%",
            Self::WindSpeed => "m/s",
            Self::WindDirection => "°",
            Self::PressureStation | Self::PressureMsl => "hPa",
            Self::Visibility => "m",
            Self::Precipitation1h => "mm",
        }
    }

    /// Physically possible range (inclusive). A value outside it is a sensor or parsing error, not
    /// weather. The bounds leave a margin beyond the world records.
    pub fn valid_range(self) -> (f32, f32) {
        match self {
            Self::Temperature => (-95.0, 65.0),
            Self::DewPoint => (-100.0, 40.0),
            Self::RelativeHumidity => (0.0, 100.0),
            Self::WindSpeed => (0.0, 120.0),
            Self::WindDirection => (0.0, 360.0),
            Self::PressureStation => (300.0, 1100.0),
            Self::PressureMsl => (850.0, 1090.0),
            Self::Visibility => (0.0, 100_000.0),
            Self::Precipitation1h => (0.0, 400.0),
        }
    }

    pub fn is_plausible(self, value: f32) -> bool {
        let (min, max) = self.valid_range();
        value.is_finite() && (min..=max).contains(&value)
    }

    /// Value of this metric in the set.
    pub fn get(self, m: &Metrics) -> Option<f32> {
        match self {
            Self::Temperature => m.temperature,
            Self::DewPoint => m.dew_point,
            Self::RelativeHumidity => m.relative_humidity,
            Self::WindSpeed => m.wind_speed,
            Self::WindDirection => m.wind_direction,
            Self::PressureStation => m.pressure_station,
            Self::PressureMsl => m.pressure_msl,
            Self::Visibility => m.visibility,
            Self::Precipitation1h => m.precipitation_1h,
        }
    }

    /// Mutable reference to the value of this metric in the set.
    pub fn slot(self, m: &mut Metrics) -> &mut Option<f32> {
        match self {
            Self::Temperature => &mut m.temperature,
            Self::DewPoint => &mut m.dew_point,
            Self::RelativeHumidity => &mut m.relative_humidity,
            Self::WindSpeed => &mut m.wind_speed,
            Self::WindDirection => &mut m.wind_direction,
            Self::PressureStation => &mut m.pressure_station,
            Self::PressureMsl => &mut m.pressure_msl,
            Self::Visibility => &mut m.visibility,
            Self::Precipitation1h => &mut m.precipitation_1h,
        }
    }
}

/// In JSON (rule definitions) a metric is its [`Metric::name`], as in the API and topics.
impl serde::Serialize for Metric {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.name())
    }
}

impl<'de> serde::Deserialize<'de> for Metric {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        Self::from_name(&name)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown metric {name:?}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_bounds_are_inclusive() {
        assert!(Metric::RelativeHumidity.is_plausible(0.0));
        assert!(Metric::RelativeHumidity.is_plausible(100.0));
        assert!(!Metric::RelativeHumidity.is_plausible(100.1));
        assert!(!Metric::WindSpeed.is_plausible(-0.1));
    }

    #[test]
    fn non_finite_is_never_plausible() {
        assert!(!Metric::Temperature.is_plausible(f32::NAN));
        assert!(!Metric::Temperature.is_plausible(f32::INFINITY));
    }

    #[test]
    fn get_and_slot_point_to_the_same_field() {
        for metric in Metric::ALL {
            let mut m = Metrics::default();
            *metric.slot(&mut m) = Some(1.5);
            assert_eq!(metric.get(&m), Some(1.5), "{}", metric.name());
        }
    }

    #[test]
    fn index_matches_position_in_all() {
        for (i, metric) in Metric::ALL.into_iter().enumerate() {
            assert_eq!(metric.index(), i, "{}", metric.name());
        }
    }

    #[test]
    fn from_name_is_inverse_of_name() {
        for metric in Metric::ALL {
            assert_eq!(Metric::from_name(metric.name()), Some(metric));
        }
        assert_eq!(Metric::from_name("Temperature"), None);
        assert_eq!(Metric::from_name(""), None);
    }

    #[test]
    fn names_are_unique() {
        let mut names: Vec<_> = Metric::ALL.iter().map(|m| m.name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), Metric::ALL.len());
    }
}
