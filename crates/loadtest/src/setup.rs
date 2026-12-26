//! `loadtest setup`: the load database, users with keys and their rules.
//!
//! The migration creates the system rules `frost`, `fog`, `strong_wind`. User rules are a mix like
//! that of real users: 60 % threshold ones, 30 % with a 1 h window, 10 % with a 24 h window, on
//! temperature, wind, pressure, precipitation and visibility. All of them are for all stations: the
//! worst case for the engine. A repeated run brings the set to `--rules`: disables the extra rules
//! of previous runs and enables the needed ones.

use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{Context, Result, bail, ensure};
use chrono::TimeDelta;
use serde_json::json;
use sqlx::postgres::PgConnectOptions;
use sqlx::{ConnectOptions, Connection, PgConnection};
use ventus_api::ApiKey;
use ventus_core::{RuleId, RuleSpec, UserName};
use ventus_storage::{CreateOutcome, NewUserRule, Storage, UpdateOutcome, UserRulePatch};

use crate::args::{self, Args};

/// The name of the load database begins with this.
const LOAD_DATABASE_PREFIX: &str = "ventus_load";
/// SQLSTATE "no such table": the database has no migrations yet.
const UNDEFINED_TABLE: &str = "42P01";
/// This many rules the API allows one user.
const RULES_PER_USER: u32 = 20;
/// The keys outlive the whole stage: rules without a valid key are not checked.
const KEY_LIFETIME: TimeDelta = TimeDelta::days(30);

#[derive(Debug)]
pub struct Options {
    pub database_url: String,
    pub rules: u32,
    pub keys: PathBuf,
}

impl Options {
    pub fn from_args(mut args: Args) -> Result<Self> {
        let options = Self {
            database_url: args.get_or("database-url", args::DATABASE_URL.to_owned())?,
            rules: args.get_or("rules", 50)?,
            keys: args.get_or("keys", PathBuf::from(args::KEYS_FILE))?,
        };
        args.finish()?;
        Ok(options)
    }
}

pub async fn run(options: Options) -> Result<()> {
    create_database(&options.database_url).await?;
    // Before the migrations: the load test must not change anything in a real database.
    refuse_real_data(&options.database_url).await?;
    let storage = Storage::connect(&options.database_url, 2)
        .await
        .context("cannot connect to the load database")?;
    storage.migrate().await.context("migration failed")?;

    let users: Vec<UserName> = (1..=options.rules.div_ceil(RULES_PER_USER))
        .map(|n| UserName::new(format!("load{n}")))
        .collect::<Result<_, _>>()?;
    let keys = add_users(&storage, &users).await?;
    let (wanted, created) = create_rules(&storage, &users, options.rules).await?;
    let owners = load_users(&options.database_url).await?;
    let (enabled, disabled) = switch_rules(&storage, &owners, &wanted).await?;

    if let Some(dir) = options.keys.parent() {
        std::fs::create_dir_all(dir)?;
    }
    write_secret(&options.keys, &keys)?;
    let (system, user) = active_rules(&options.database_url).await?;
    writeln!(
        std::io::stdout(),
        "users: {}, rules created: {created}, enabled again: {enabled}, disabled: {disabled}; \
         checked by the engine: {system} system and {user} user rules; keys: {}",
        users.len(),
        options.keys.display()
    )?;
    if user < i64::from(options.rules) {
        tracing::warn!(
            wanted = options.rules,
            active = user,
            "fewer user rules than asked: some were deleted or have other definitions"
        );
    }
    Ok(())
}

/// Adds the missing users and a new key for each. Returns the text of the keys file: lines
/// "name key".
async fn add_users(storage: &Storage, users: &[UserName]) -> Result<String> {
    let mut keys = String::new();
    for user in users {
        storage.add_user(user).await?;
        let key = ApiKey::generate().context("cannot get random bytes from the os")?;
        storage
            .add_key(user, &key.hash(), KEY_LIFETIME)
            .await?
            .context("user disappeared")?;
        keys.push_str(&format!("{user} {}\n", key.reveal()));
    }
    Ok(keys)
}

/// Creates the missing ones of `count` rules, [`RULES_PER_USER`] for each user in turn. Returns the
/// ids of all `count` rules and how many were created.
async fn create_rules(
    storage: &Storage,
    users: &[UserName],
    count: u32,
) -> Result<(HashSet<RuleId>, u32)> {
    let mut wanted = HashSet::new();
    let mut created = 0;
    for (i, (slug, definition)) in definitions(count)?.into_iter().enumerate() {
        let owner = &users[i / RULES_PER_USER as usize];
        let rule = NewUserRule {
            id: RuleId::for_user(owner, &slug)?,
            name: format!("load rule {slug}"),
            description: Some("loadtest setup".to_owned()),
            enabled: true,
            definition,
        };
        wanted.insert(rule.id.clone());
        match storage
            .create_user_rule(owner, &rule, i64::from(RULES_PER_USER))
            .await?
        {
            CreateOutcome::Created(_) => created += 1,
            CreateOutcome::IdTaken => {}
            CreateOutcome::LimitReached => bail!("{owner} already has {RULES_PER_USER} rules"),
        }
    }
    Ok((wanted, created))
}

/// Rules of previous runs: exactly the first `--rules` (`wanted`) are enabled, the others disabled.
/// Otherwise `--rules 0` after `--rules 50` would leave all fifty working (the scenario "3 rules
/// against 50"). Returns how many were enabled and how many disabled.
async fn switch_rules(
    storage: &Storage,
    owners: &[UserName],
    wanted: &HashSet<RuleId>,
) -> Result<(u32, u32)> {
    let (mut enabled, mut disabled) = (0, 0);
    for owner in owners {
        for rule in storage.user_rules(owner).await? {
            let want = wanted.contains(&rule.id);
            if rule.enabled == want {
                continue;
            }
            let patch = UserRulePatch {
                enabled: Some(want),
                ..UserRulePatch::default()
            };
            match storage.update_user_rule(owner, &rule.id, &patch).await? {
                UpdateOutcome::Updated(_) if want => enabled += 1,
                UpdateOutcome::Updated(_) => disabled += 1,
                other => bail!("cannot switch rule {}: {other:?}", rule.id),
            }
        }
    }
    Ok((enabled, disabled))
}

/// A connection for queries that [`Storage`] does not have.
async fn connect(url: &str) -> Result<PgConnection> {
    Ok(PgConnectOptions::from_str(url)?.connect().await?)
}

/// Users created by this command earlier.
async fn load_users(url: &str) -> Result<Vec<UserName>> {
    let mut conn = connect(url).await?;
    let names = sqlx::query_scalar!(r#"SELECT name FROM api_user WHERE name ~ '^load[0-9]+$'"#)
        .fetch_all(&mut conn)
        .await?;
    conn.close().await?;
    Ok(names
        .into_iter()
        .filter_map(|name| UserName::new(name).ok())
        .collect())
}

/// How many rules the engine will check: the system ones and those of users who have a valid key
/// (rules without a key are not checked).
async fn active_rules(url: &str) -> Result<(i64, i64)> {
    let mut conn = connect(url).await?;
    let counts = sqlx::query!(
        r#"
        SELECT count(*) FILTER (WHERE owner IS NULL) AS "system!",
               count(*) FILTER (WHERE owner IS NOT NULL AND EXISTS (
                   SELECT FROM api_key k
                   WHERE k.user_name = rule.owner AND k.revoked_at IS NULL
                     AND k.expires_at > now()
               )) AS "user!"
        FROM rule
        WHERE enabled AND deleted_at IS NULL
        "#
    )
    .fetch_one(&mut conn)
    .await?;
    conn.close().await?;
    Ok((counts.system, counts.user))
}

/// Creates the database from the address if it does not exist: connects to the service database
/// `postgres` of the same server.
async fn create_database(url: &str) -> Result<()> {
    let options = PgConnectOptions::from_str(url).context("invalid --database-url")?;
    let name = load_database_name(&options)?;
    let mut conn = options.database("postgres").connect().await?;
    let exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1) AS "exists!""#,
        name,
    )
    .fetch_one(&mut conn)
    .await?;
    if !exists {
        // The only query not made with `query!`: DDL with a database name is not a prepared
        // statement. The name was checked above: only `[a-z0-9_]`.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut conn)
            .await?;
        tracing::info!(database = name, "load database created");
    }
    conn.close().await?;
    Ok(())
}

/// Name of the load database from the address. It goes into DDL as is (it cannot be passed as a
/// parameter), and the prefix prevents applying migrations to someone else's database that has no
/// `station` table (and no check by it).
fn load_database_name(options: &PgConnectOptions) -> Result<String> {
    let name = options
        .get_database()
        .context("--database-url has no database name")?
        .to_owned();
    ensure!(
        name.starts_with(LOAD_DATABASE_PREFIX)
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        "database name {name:?} must start with {LOAD_DATABASE_PREFIX} and be [a-z0-9_]"
    );
    Ok(name)
}

/// The load test must not spoil a real database: its stations are not synthetic. Works before the
/// migrations too: no table yet means no stations.
async fn refuse_real_data(url: &str) -> Result<()> {
    let mut conn = connect(url).await?;
    // `'synthetic'` is `Source::Synthetic.as_str()`.
    let real = sqlx::query_scalar!(
        r#"SELECT count(*) AS "count!" FROM station WHERE source <> 'synthetic'"#
    )
    .fetch_one(&mut conn)
    .await;
    conn.close().await?;
    let real = match real {
        Ok(real) => real,
        Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some(UNDEFINED_TABLE) => 0,
        Err(e) => return Err(e.into()),
    };
    ensure!(
        real == 0,
        "the database holds {real} real stations: the load test needs its own database"
    );
    Ok(())
}

/// Only the owner of the file can see a key: permissions are also set on a file that already exists
/// (`mode` applies only on creation).
fn write_secret(path: &Path, text: &str) -> Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("cannot write {}", path.display()))?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    file.write_all(text.as_bytes())?;
    Ok(())
}

/// `n` rules: (slug, definition). Of every ten, six are threshold ones, three have a 1 h window and
/// one a 24 h window. The templates repeat from ten to ten with a shifted threshold: the rules
/// differ and do not fire at the same time.
pub fn definitions(n: u32) -> Result<Vec<(String, RuleSpec)>> {
    (0..n)
        .map(|i| {
            let (decade, place) = (i / 10, i % 10);
            let shift = f64::from(decade);
            let definition = match place {
                0..=5 => threshold(decade * 6 + place, shift),
                6..=8 => window(3600, decade * 3 + place - 6, shift),
                _ => window(86_400, decade, shift),
            };
            let spec: RuleSpec = serde_json::from_value(definition.clone())
                .with_context(|| format!("bad rule template {definition}"))?;
            spec.validate()
                .with_context(|| format!("invalid rule template {definition}"))?;
            Ok((format!("r{i:02}"), spec))
        })
        .collect()
}

fn threshold(k: u32, v: f64) -> serde_json::Value {
    let (metric, direction, threshold, hysteresis, debounce) = match k % 6 {
        0 => ("temperature", "below", -5.0 - v, 0.5, 300),
        1 => ("temperature", "above", 10.0 + v, 0.5, 300),
        2 => ("wind_speed", "above", 12.0 + v, 2.0, 120),
        3 => ("pressure_msl", "below", 1000.0 + v, 1.0, 0),
        4 => ("precipitation_1h", "above", 1.0 + v * 0.5, 0.5, 0),
        _ => ("visibility", "below", 2000.0 + v * 500.0, 300.0, 0),
    };
    json!({"kind": "threshold", "metric": metric, "direction": direction,
           "threshold": threshold, "hysteresis": hysteresis, "debounce_secs": debounce,
           "cooldown_secs": 1800})
}

fn window(secs: u32, k: u32, v: f64) -> serde_json::Value {
    let (metric, aggregate, direction, threshold, hysteresis) = match (secs, k % 5) {
        (3600, 0) => ("temperature", "min", "below", -3.0 - v, 0.5),
        (3600, 1) => ("temperature", "max", "above", 8.0 + v, 0.5),
        (3600, 2) => ("wind_speed", "avg", "above", 9.0 + v, 1.0),
        (3600, 3) => ("precipitation_1h", "sum", "above", 1.5 + v * 0.5, 0.5),
        (3600, _) => ("pressure_station", "drop", "above", 1.0 + v * 0.5, 0.3),
        (_, 0) => ("temperature", "avg", "below", 0.0 - v, 0.5),
        (_, 1) => ("precipitation_1h", "sum", "above", 8.0 + v * 2.0, 2.0),
        (_, 2) => ("temperature", "max", "below", -8.0 - v, 0.5),
        (_, 3) => ("pressure_msl", "rise", "above", 8.0 + v, 1.0),
        (_, _) => ("wind_speed", "max", "above", 16.0 + v, 2.0),
    };
    json!({"kind": "window", "metric": metric, "aggregate": aggregate, "window_secs": secs,
           "direction": direction, "threshold": threshold, "hysteresis": hysteresis,
           "cooldown_secs": 1800})
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn rule_mix_is_valid_and_varied() {
        let rules = definitions(50).expect("valid templates");
        assert_eq!(rules.len(), 50);
        let mut kinds = (0, 0, 0);
        for (slug, spec) in &rules {
            match spec.window().map(|w| w.secs) {
                None => kinds.0 += 1,
                Some(3600) => kinds.1 += 1,
                Some(86_400) => kinds.2 += 1,
                Some(other) => panic!("{slug}: window {other}"),
            }
        }
        assert_eq!(kinds, (30, 15, 5));
        let slugs: HashSet<&String> = rules.iter().map(|(slug, _)| slug).collect();
        assert_eq!(slugs.len(), 50, "slugs are unique");
        let distinct: HashSet<String> = rules
            .iter()
            .map(|(_, spec)| serde_json::to_string(spec).expect("serializable"))
            .collect();
        assert_eq!(distinct.len(), 50, "no two rules are the same");
        let metrics: HashSet<&str> = rules.iter().map(|(_, s)| s.metric().name()).collect();
        for metric in [
            "temperature",
            "wind_speed",
            "precipitation_1h",
            "pressure_msl",
        ] {
            assert!(metrics.contains(metric), "{metric}");
        }
    }

    #[test]
    fn only_a_load_database_is_accepted() {
        let name = |url: &str| load_database_name(&PgConnectOptions::from_str(url).expect("url"));
        let base = "postgres://u:p@localhost:5432";
        assert_eq!(
            name(&format!("{base}/ventus_load")).expect("ok"),
            "ventus_load"
        );
        assert!(name(&format!("{base}/ventus_load_100k")).is_ok());
        for wrong in [
            "weatherd",
            "postgres",
            "ventus_scratch",
            "ventus_load;drop",
            "Ventus_load",
        ] {
            assert!(name(&format!("{base}/{wrong}")).is_err(), "{wrong}");
        }
    }

    #[test]
    fn slugs_make_valid_rule_ids() {
        let owner = UserName::new("load3").expect("valid name");
        for (slug, _) in definitions(100).expect("valid templates") {
            RuleId::for_user(&owner, &slug).expect("valid id");
        }
    }
}
