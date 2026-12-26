//! What checking the rules costs: one report from each of 400 stations against a single rule, a
//! threshold one and ones with windows of different lengths. Time per station is the result divided
//! by 400. The stations are one-minute, 10-minute and hourly: how a window is stored depends on the
//! rate.
//!
//! `cargo bench -p ventus-processor`

#![allow(clippy::expect_used)]

use std::hint::black_box;

use chrono::{DateTime, TimeDelta, Utc};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use serde_json::json;
use ventus_core::{Batch, Metrics, Observation, Rule, RuleId, Source, StationId};
use ventus_processor::{RuleEngine, Windows};

const STATIONS: usize = 400;

/// Report of a station for minute `minute`.
fn observation(station: usize, minute: i64) -> Observation {
    let at = DateTime::<Utc>::UNIX_EPOCH + TimeDelta::days(20_000) + TimeDelta::minutes(minute);
    Observation {
        station: StationId::new("msc", &station.to_string()),
        source: Source::MscSwob,
        observed_at: at,
        fetched_at: at,
        metrics: Metrics {
            temperature: Some((minute % 100) as f32 * 0.1),
            precipitation_1h: Some(0.1),
            ..Metrics::default()
        },
    }
}

fn batch(minute: i64) -> Batch {
    Batch {
        observations: (0..STATIONS).map(|s| observation(s, minute)).collect(),
        ..Batch::new(Source::MscSwob)
    }
}

/// An engine with one rule (there will be no transitions) and a full day of measurements every
/// `step` minutes.
fn engine(definition: serde_json::Value, step: usize) -> RuleEngine {
    let spec = serde_json::from_value(definition).expect("valid definition");
    let id = RuleId::new("bench").expect("valid rule id");
    let mut windows = Windows::default();
    for minute in (0..24 * 60).step_by(step) {
        for o in batch(minute).observations {
            windows.insert(&o.station, o.observed_at, &o.metrics);
        }
    }
    RuleEngine::restore(vec![Rule { id, spec }], &[], &[], windows)
}

fn window(metric: &str, aggregate: &str, hours: u32) -> serde_json::Value {
    json!({"kind": "window", "metric": metric, "aggregate": aggregate,
           "window_secs": hours * 3600, "direction": "above", "threshold": 1000.0})
}

fn evaluate(c: &mut Criterion) {
    let threshold = json!({"kind": "threshold", "metric": "temperature", "direction": "above",
                           "threshold": 1000.0});
    let avg_24h = window("temperature", "avg", 24);
    let sum_24h = window("precipitation_1h", "sum", 24);
    let cases = [
        ("minute", 1, "threshold", threshold),
        ("minute", 1, "avg 1 h", window("temperature", "avg", 1)),
        ("minute", 1, "avg 24 h", avg_24h.clone()),
        ("minute", 1, "drop 24 h", window("temperature", "drop", 24)),
        ("minute", 1, "sum 24 h", sum_24h.clone()),
        ("10-minute", 10, "avg 24 h", avg_24h.clone()),
        ("10-minute", 10, "sum 24 h", sum_24h.clone()),
        ("hourly", 60, "avg 24 h", avg_24h),
        ("hourly", 60, "sum 24 h", sum_24h),
    ];
    for (stations, step, name, definition) in cases {
        let mut engine = engine(definition, step);
        // Each batch is the next report: the engine would skip a repeated measurement.
        let step = step as i64;
        let mut minute = 24 * 60 - step;
        c.bench_function(&format!("400 {stations} stations, {name}"), |b| {
            b.iter_batched(
                || {
                    minute += step;
                    batch(minute)
                },
                |batch| black_box(engine.evaluate(&batch)),
                BatchSize::SmallInput,
            );
        });
    }
}

criterion_group!(benches, evaluate);
criterion_main!(benches);
