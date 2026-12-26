//! Parsing of `--name value` arguments. Three commands do not need a crate for that.

use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};

/// The default load database, the one in `docs/develop/load-testing.md`.
pub const DATABASE_URL: &str = "postgres://weatherd:weatherd@localhost:5432/ventus_load";
/// API of weatherd in the load test (`WEATHERD_HTTP_ADDR=127.0.0.1:8090`): 8080 stays with the main
/// one.
pub const BASE_URL: &str = "http://127.0.0.1:8090";
pub const OUT_DIR: &str = "loadtest-results";
/// `setup` writes the keys of the load users here, `api` reads them.
pub const KEYS_FILE: &str = "loadtest-results/keys.txt";

#[derive(Debug)]
pub struct Args(HashMap<String, String>);

impl Args {
    /// Arguments after the command name.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self> {
        let mut map = HashMap::new();
        let mut args = args.into_iter();
        while let Some(name) = args.next() {
            let Some(key) = name.strip_prefix("--") else {
                bail!("expected --name value, got {name:?}");
            };
            let value = args
                .next()
                .with_context(|| format!("{name} needs a value"))?;
            ensure!(
                map.insert(key.to_owned(), value).is_none(),
                "{name} is given twice"
            );
        }
        Ok(Self(map))
    }

    /// The value, or an error if the argument is missing.
    pub fn required<T>(&mut self, key: &str) -> Result<T>
    where
        T: FromStr,
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        self.optional(key)?
            .with_context(|| format!("--{key} is required"))
    }

    pub fn get_or<T>(&mut self, key: &str, default: T) -> Result<T>
    where
        T: FromStr,
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        Ok(self.optional(key)?.unwrap_or(default))
    }

    fn optional<T>(&mut self, key: &str) -> Result<Option<T>>
    where
        T: FromStr,
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        self.0
            .remove(key)
            .map(|raw| {
                raw.parse()
                    .with_context(|| format!("invalid --{key} {raw:?}"))
            })
            .transpose()
    }

    pub fn duration(&mut self, key: &str) -> Result<Duration> {
        let raw = self
            .0
            .remove(key)
            .with_context(|| format!("--{key} is required"))?;
        parse_duration(&raw).with_context(|| format!("invalid --{key} {raw:?}"))
    }

    /// An error if unknown arguments are left: a typo must not pass silently.
    pub fn finish(self) -> Result<()> {
        let mut unknown: Vec<&String> = self.0.keys().collect();
        unknown.sort();
        ensure!(unknown.is_empty(), "unknown arguments: {unknown:?}");
        Ok(())
    }
}

/// An error if one of the files is already in `out`: a run must not overwrite the results of
/// another.
pub fn refuse_overwrite(out: &Path, files: &[&str]) -> Result<()> {
    for file in files {
        let path = out.join(file);
        ensure!(
            !path.exists(),
            "{} already exists: choose another --out",
            path.display()
        );
    }
    Ok(())
}

/// The longest duration: enough for any run, and adding it to the current time cannot overflow.
const MAX_DURATION_SECS: u64 = 30 * 24 * 3600;

/// `90s`, `60m`, `1h`.
pub fn parse_duration(raw: &str) -> Result<Duration> {
    let units = [('s', 1), ('m', 60), ('h', 3600)];
    let (number, unit_secs) = units
        .iter()
        .find_map(|&(unit, secs)| Some((raw.strip_suffix(unit)?, secs)))
        .context("expected a number with s, m or h")?;
    let number: u64 = number.parse().context("expected a number with s, m or h")?;
    let secs = number.saturating_mul(unit_secs);
    ensure!(secs > 0, "duration must be positive");
    ensure!(
        secs <= MAX_DURATION_SECS,
        "duration must be at most 30 days"
    );
    Ok(Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Result<Args> {
        Args::parse(list.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn named_values_are_parsed_and_unknown_ones_rejected() {
        let mut a = args(&["--pid", "42", "--out", "dir"]).expect("valid");
        assert_eq!(a.required::<u32>("pid").expect("pid"), 42);
        assert_eq!(a.get_or("rules", 50_u32).expect("default"), 50);
        assert!(a.finish().is_err(), "--out was not consumed");

        assert!(args(&["pid", "42"]).is_err());
        assert!(args(&["--pid"]).is_err());
        assert!(args(&["--pid", "1", "--pid", "2"]).is_err());
        let mut a = args(&["--pid", "x"]).expect("valid");
        assert!(a.required::<u32>("pid").is_err());
    }

    #[test]
    fn durations_have_units() {
        assert_eq!(parse_duration("90s").ok(), Some(Duration::from_secs(90)));
        assert_eq!(parse_duration("60m").ok(), Some(Duration::from_secs(3600)));
        assert_eq!(parse_duration("2h").ok(), Some(Duration::from_secs(7200)));
        assert!(parse_duration("720h").is_ok());
        // The Cyrillic `м` is easy to type instead of the Latin `m`.
        for bad in [
            "",
            "m",
            "10",
            "10d",
            "0s",
            "-5m",
            "10м",
            "721h",
            "18446744073709551615h",
        ] {
            assert!(parse_duration(bad).is_err(), "{bad:?}");
        }
    }
}
