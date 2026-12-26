//! ARSO (Slovenia): the latest values of the automatic stations in one XML,
//! `https://meteo.arso.gov.si/uploads/probase/www/observ/surface/text/sl/`.

use chrono::NaiveDateTime;
use ventus_core::{Metric, Source};

use super::readings::{Station, child_text, parse_xml};
use super::{Http, Readings};
use crate::ProviderError;

const FILE: &str = "uploads/probase/www/observ/surface/text/sl/observationAms_si_latest.xml";

/// The element with the value and the element with its unit.
const METRICS: [(&str, &str, Metric); 8] = [
    ("t", "t_var_unit", Metric::Temperature),
    ("td", "td_var_unit", Metric::DewPoint),
    ("rh", "rh_var_unit", Metric::RelativeHumidity),
    ("ffavg_val", "ffavg_var_unit", Metric::WindSpeed),
    ("ddavg_val", "ddavg_var_unit", Metric::WindDirection),
    ("p", "p_var_unit", Metric::PressureStation),
    ("msl", "msl_var_unit", Metric::PressureMsl),
    ("vis_val", "vis_unit", Metric::Visibility),
];

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    parse(&String::from_utf8_lossy(&http.get(http.url(FILE)?).await?))
}

pub fn parse(xml: &str) -> Result<Readings, ProviderError> {
    let document = parse_xml(xml)?;
    let mut readings = Readings::new(Source::Arso);
    let records = document.descendants();
    for record in records.filter(|n| n.has_tag_name("metData")) {
        let text = |name: &str| child_text(record, name);
        let number = |name: &str| text(name).and_then(|v| v.parse::<f64>().ok());
        let time = text("valid_UTC")
            .and_then(|t| NaiveDateTime::parse_from_str(t, "%d.%m.%Y %H:%M UTC").ok());
        let (Some(time), Some(code)) = (time, text("domain_meteosiId")) else {
            readings.malformed += 1;
            continue;
        };
        let station = Station {
            code,
            name: text("domain_longTitle").unwrap_or_default(),
            lat: number("domain_lat").unwrap_or(f64::NAN),
            lon: number("domain_lon").unwrap_or(f64::NAN),
            elevation: number("domain_altitude"),
            wmo: None,
        };
        let Some(station) = readings.station(&station) else {
            continue;
        };
        let at = time.and_utc();
        for (name, unit, metric) in METRICS {
            if let (Some(value), Some(unit)) = (number(name), text(unit)) {
                readings.set(&station, at, metric, value, unit);
            }
        }
        // Precipitation is over an interval that ends at the measurement time; its length is in
        // `rrHh`, hours.
        let ten_minutes = number("rrHh").is_some_and(|hours| (hours - 1.0 / 6.0).abs() < 0.01);
        if let (Some(mm), true) = (number("rr_val"), ten_minutes) {
            readings.rain(&station, at, mm);
        }
    }
    Ok(readings)
}
