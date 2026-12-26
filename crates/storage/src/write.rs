//! Writing stations and observations in one transaction.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use ventus_core::{Observation, Source, StationId, StationInfo};

use crate::{Storage, StorageError, WRITE_LOCK_TIMEOUT};

impl Storage {
    /// Writes stations and observations in one transaction (stations first, observations refer to
    /// them). Writing the same observation again does not create a duplicate: values are merged as
    /// in the hot state (a non-empty new one overrides the old one).
    pub async fn write(
        &self,
        stations: &[StationInfo],
        observations: &[Observation],
    ) -> Result<(), StorageError> {
        let mut tx = self.begin(WRITE_LOCK_TIMEOUT).await?;
        upsert_stations(&mut tx, stations).await?;
        upsert_observations(&mut tx, observations).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn upsert_stations(
    tx: &mut sqlx::PgConnection,
    stations: &[StationInfo],
) -> Result<(), StorageError> {
    if stations.is_empty() {
        return Ok(());
    }
    let now = Utc::now();
    let n = stations.len();
    let mut id = Vec::with_capacity(n);
    let mut source = Vec::with_capacity(n);
    let mut name = Vec::with_capacity(n);
    let mut lat = Vec::with_capacity(n);
    let mut lon = Vec::with_capacity(n);
    let mut elevation = Vec::with_capacity(n);
    let mut icao = Vec::with_capacity(n);
    let mut wmo = Vec::with_capacity(n);
    let mut tc = Vec::with_capacity(n);
    for s in stations {
        id.push(s.id.as_str().to_owned());
        source.push(s.source.as_str().to_owned());
        name.push(s.name.clone());
        lat.push(s.lat);
        lon.push(s.lon);
        elevation.push(s.elevation);
        icao.push(s.aliases.icao.clone());
        wmo.push(s.aliases.wmo.clone());
        tc.push(s.aliases.tc.clone());
    }
    let updated_at = vec![now; n];

    // UPDATE only if the metadata has changed: otherwise all ~400 rows would be rewritten every
    // minute (extra WAL and dead row versions).
    sqlx::query!(
        r#"
        INSERT INTO station (id, source, name, lat, lon, elevation, icao, wmo, tc, updated_at)
        SELECT * FROM UNNEST(
            $1::text[], $2::text[], $3::text[], $4::float8[], $5::float8[],
            $6::real[], $7::text[], $8::text[], $9::text[], $10::timestamptz[]
        )
        ON CONFLICT (id) DO UPDATE SET
            source = EXCLUDED.source,
            name = EXCLUDED.name,
            lat = EXCLUDED.lat,
            lon = EXCLUDED.lon,
            elevation = EXCLUDED.elevation,
            icao = EXCLUDED.icao,
            wmo = EXCLUDED.wmo,
            tc = EXCLUDED.tc,
            updated_at = EXCLUDED.updated_at
        WHERE (station.source, station.name, station.lat, station.lon, station.elevation,
               station.icao, station.wmo, station.tc)
              IS DISTINCT FROM
              (EXCLUDED.source, EXCLUDED.name, EXCLUDED.lat, EXCLUDED.lon, EXCLUDED.elevation,
               EXCLUDED.icao, EXCLUDED.wmo, EXCLUDED.tc)
        "#,
        &id,
        &source,
        &name,
        &lat,
        &lon,
        &elevation as &[Option<f32>],
        &icao as &[Option<String>],
        &wmo as &[Option<String>],
        &tc as &[Option<String>],
        &updated_at,
    )
    .execute(&mut *tx)
    .await?;
    Ok(())
}

async fn upsert_observations(
    tx: &mut sqlx::PgConnection,
    observations: &[Observation],
) -> Result<(), StorageError> {
    // In one INSERT ... ON CONFLICT a key must not occur twice ("command cannot affect row a second
    // time"), so duplicates are merged first.
    let observations = dedupe(observations);
    if observations.is_empty() {
        return Ok(());
    }
    let n = observations.len();
    let mut station_id = Vec::with_capacity(n);
    let mut observed_at = Vec::with_capacity(n);
    let mut source = Vec::with_capacity(n);
    let mut fetched_at = Vec::with_capacity(n);
    let mut temperature = Vec::with_capacity(n);
    let mut dew_point = Vec::with_capacity(n);
    let mut relative_humidity = Vec::with_capacity(n);
    let mut wind_speed = Vec::with_capacity(n);
    let mut wind_direction = Vec::with_capacity(n);
    let mut pressure_station = Vec::with_capacity(n);
    let mut pressure_msl = Vec::with_capacity(n);
    let mut visibility = Vec::with_capacity(n);
    let mut precipitation_1h = Vec::with_capacity(n);
    for o in &observations {
        let m = &o.metrics;
        station_id.push(o.station.as_str().to_owned());
        observed_at.push(o.observed_at);
        source.push(o.source.as_str().to_owned());
        fetched_at.push(o.fetched_at);
        temperature.push(m.temperature);
        dew_point.push(m.dew_point);
        relative_humidity.push(m.relative_humidity);
        wind_speed.push(m.wind_speed);
        wind_direction.push(m.wind_direction);
        pressure_station.push(m.pressure_station);
        pressure_msl.push(m.pressure_msl);
        visibility.push(m.visibility);
        precipitation_1h.push(m.precipitation_1h);
    }

    sqlx::query!(
        r#"
        INSERT INTO observation (
            station_id, observed_at, source, fetched_at,
            temperature, dew_point, relative_humidity, wind_speed, wind_direction,
            pressure_station, pressure_msl, visibility, precipitation_1h
        )
        SELECT * FROM UNNEST(
            $1::text[], $2::timestamptz[], $3::text[], $4::timestamptz[],
            $5::real[], $6::real[], $7::real[], $8::real[], $9::real[],
            $10::real[], $11::real[], $12::real[], $13::real[]
        )
        ON CONFLICT (station_id, observed_at, source) DO UPDATE SET
            fetched_at = GREATEST(observation.fetched_at, EXCLUDED.fetched_at),
            temperature = COALESCE(EXCLUDED.temperature, observation.temperature),
            dew_point = COALESCE(EXCLUDED.dew_point, observation.dew_point),
            relative_humidity = COALESCE(EXCLUDED.relative_humidity, observation.relative_humidity),
            wind_speed = COALESCE(EXCLUDED.wind_speed, observation.wind_speed),
            wind_direction = COALESCE(EXCLUDED.wind_direction, observation.wind_direction),
            pressure_station = COALESCE(EXCLUDED.pressure_station, observation.pressure_station),
            pressure_msl = COALESCE(EXCLUDED.pressure_msl, observation.pressure_msl),
            visibility = COALESCE(EXCLUDED.visibility, observation.visibility),
            precipitation_1h = COALESCE(EXCLUDED.precipitation_1h, observation.precipitation_1h)
        "#,
        &station_id,
        &observed_at,
        &source,
        &fetched_at,
        &temperature as &[Option<f32>],
        &dew_point as &[Option<f32>],
        &relative_humidity as &[Option<f32>],
        &wind_speed as &[Option<f32>],
        &wind_direction as &[Option<f32>],
        &pressure_station as &[Option<f32>],
        &pressure_msl as &[Option<f32>],
        &visibility as &[Option<f32>],
        &precipitation_1h as &[Option<f32>],
    )
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Merges observations with the same key (station, time, source), preserving the order of first
/// appearance. Merging is as in the hot state: non-empty values of the later one override,
/// `fetched_at` is the greatest.
pub(crate) fn dedupe(observations: &[Observation]) -> Vec<Observation> {
    let mut out: Vec<Observation> = Vec::with_capacity(observations.len());
    let mut index: HashMap<(&StationId, DateTime<Utc>, Source), usize> =
        HashMap::with_capacity(observations.len());
    for o in observations {
        match index.get(&(&o.station, o.observed_at, o.source)) {
            Some(&i) => {
                let existing = &mut out[i];
                existing.metrics.merge_from(&o.metrics);
                existing.fetched_at = existing.fetched_at.max(o.fetched_at);
            }
            None => {
                index.insert((&o.station, o.observed_at, o.source), out.len());
                out.push(o.clone());
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use ventus_core::Metrics;

    use super::*;

    fn obs(id: &str, min: u32, fetched_min: u32, m: Metrics) -> Observation {
        let t = |min| {
            Utc.with_ymd_and_hms(2026, 12, 6, 18, min, 0)
                .single()
                .expect("valid time")
        };
        Observation {
            station: StationId::new("msc", id),
            source: Source::MscSwob,
            observed_at: t(min),
            fetched_at: t(fetched_min),
            metrics: m,
        }
    }

    #[test]
    fn dedupe_merges_same_key_and_keeps_order() {
        let a1 = obs(
            "a",
            0,
            1,
            Metrics {
                temperature: Some(1.0),
                ..Metrics::default()
            },
        );
        let b = obs("b", 0, 1, Metrics::default());
        let a2 = obs(
            "a",
            0,
            2,
            Metrics {
                pressure_msl: Some(1013.0),
                ..Metrics::default()
            },
        );
        let a_other_time = obs("a", 1, 2, Metrics::default());

        let out = dedupe(&[a1, b, a2, a_other_time]);
        assert_eq!(out.len(), 3);
        assert_eq!(out[0].station.as_str(), "msc-a");
        assert_eq!(out[0].metrics.temperature, Some(1.0));
        assert_eq!(out[0].metrics.pressure_msl, Some(1013.0));
        assert_eq!(out[0].fetched_at.format("%M").to_string(), "02");
        assert_eq!(out[1].station.as_str(), "msc-b");
    }
}
