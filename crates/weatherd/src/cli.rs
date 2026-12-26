//! Administrator commands: users and access keys of the API.
//!
//! There is no HTTP endpoint for issuing keys on purpose: whoever can run the binary with access to
//! the database is the administrator, and there is nothing to attack over the network.

use std::io::Write;

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use ventus_api::ApiKey;
use ventus_core::UserName;
use ventus_storage::Storage;

/// How many days a key is valid if the period is not given.
const KEY_DAYS: u32 = 90;
/// More than this is almost certainly a typo, and in effect a key that never expires.
const KEY_MAX_DAYS: u32 = 366;

const USAGE: &str = "\
usage:
  weatherd                          run the service
  weatherd user add <name>          add a user
  weatherd key add <name> [<days>]  issue an API key valid for <days> (1-366, default 90);
                                    it is printed once and cannot be shown again
  weatherd key list [<name>]        list keys (ids, not the keys themselves)
  weatherd key revoke <id>          revoke a key, effective immediately

Rules of a user are checked while the user has a valid key and 30 minutes after that.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Serve,
    Help,
    Admin(Admin),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admin {
    AddUser(UserName),
    AddKey { user: UserName, days: u32 },
    ListKeys(Option<UserName>),
    RevokeKey(i64),
}

impl Command {
    /// `args` without the program name.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self> {
        let args: Vec<String> = args.into_iter().collect();
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let command = match args[..] {
            [] => return Ok(Self::Serve),
            ["help" | "-h" | "--help"] => return Ok(Self::Help),
            ["user", "add", name] => Admin::AddUser(name.parse()?),
            ["key", "add", name] => Admin::AddKey {
                user: name.parse()?,
                days: KEY_DAYS,
            },
            ["key", "add", name, days] => Admin::AddKey {
                user: name.parse()?,
                days: key_days(days)?,
            },
            ["key", "list"] => Admin::ListKeys(None),
            ["key", "list", name] => Admin::ListKeys(Some(name.parse()?)),
            ["key", "revoke", id] => Admin::RevokeKey(key_id(id)?),
            _ => bail!("unknown command\n{USAGE}"),
        };
        Ok(Self::Admin(command))
    }
}

fn key_id(id: &str) -> Result<i64> {
    id.parse()
        .context("key id must be a number, see `weatherd key list`")
}

fn key_days(days: &str) -> Result<u32> {
    let days = days
        .parse()
        .context("key lifetime must be a number of days")?;
    ensure!(
        (1..=KEY_MAX_DAYS).contains(&days),
        "key lifetime must be 1-{KEY_MAX_DAYS} days"
    );
    Ok(days)
}

pub fn print_usage(out: &mut impl Write) -> Result<()> {
    Ok(writeln!(out, "{USAGE}")?)
}

/// `out` is the result of a command, `notes` are explanations for a human: `KEY=$(weatherd key add
/// alice)` gets only the key.
pub async fn run(
    command: Admin,
    storage: &Storage,
    out: &mut impl Write,
    notes: &mut impl Write,
) -> Result<()> {
    match command {
        Admin::AddUser(user) => {
            if !storage.add_user(&user).await? {
                bail!("user {user} already exists");
            }
            writeln!(notes, "user {user} added")?;
        }
        Admin::AddKey { user, days } => {
            let key = ApiKey::generate().context("cannot get random bytes from the os")?;
            let lifetime = TimeDelta::days(i64::from(days));
            let Some(issued) = storage.add_key(&user, &key.hash(), lifetime).await? else {
                bail!("no user {user}, add it first: weatherd user add {user}");
            };
            writeln!(out, "{}", key.reveal())?;
            writeln!(
                notes,
                "key {} of {user}, valid until {}: save it now, it cannot be shown again",
                issued.id,
                time(issued.expires_at),
            )?;
        }
        Admin::ListKeys(user) => {
            writeln!(out, "id\tuser\tcreated_at\texpires_at\trevoked_at")?;
            for key in storage.keys(user.as_ref()).await? {
                writeln!(
                    out,
                    "{}\t{}\t{}\t{}\t{}",
                    key.id,
                    key.user,
                    time(key.created_at),
                    time(key.expires_at),
                    key.revoked_at.map_or_else(|| "-".to_owned(), time),
                )?;
            }
        }
        Admin::RevokeKey(id) => {
            if !storage.revoke_key(id).await? {
                bail!("no active key {id}");
            }
            writeln!(notes, "key {id} revoked")?;
        }
    }
    Ok(())
}

fn time(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use super::*;

    fn parse(line: &str) -> Result<Command> {
        Command::parse(line.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn commands_are_parsed() {
        let alice = UserName::new("alice").expect("valid name");
        for (line, expected) in [
            ("", Command::Serve),
            ("--help", Command::Help),
            (
                "user add alice",
                Command::Admin(Admin::AddUser(alice.clone())),
            ),
            (
                "key add alice",
                Command::Admin(Admin::AddKey {
                    user: alice.clone(),
                    days: 90,
                }),
            ),
            (
                "key add alice 7",
                Command::Admin(Admin::AddKey {
                    user: alice.clone(),
                    days: 7,
                }),
            ),
            ("key list", Command::Admin(Admin::ListKeys(None))),
            (
                "key list alice",
                Command::Admin(Admin::ListKeys(Some(alice))),
            ),
            ("key revoke 12", Command::Admin(Admin::RevokeKey(12))),
        ] {
            assert_eq!(parse(line).expect("valid command"), expected, "{line:?}");
        }
        // A typo must not start a second instance of the service.
        for bad in [
            "serve",
            "user",
            "user add",
            "user add Alice",
            "user add weatherd",
            "key add a b",
            "key add a 0",
            "key add a 367",
            "key add a -1",
            "key add a 1 2",
            "key revoke alice",
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn issued_key_works_and_is_printed_once(pool: PgPool) {
        let storage = Storage::from_pool(pool);
        let run = async |line: &str| {
            let Command::Admin(command) = parse(line).expect("valid command") else {
                panic!("admin command expected");
            };
            let (mut out, mut notes) = (Vec::new(), Vec::new());
            run(command, &storage, &mut out, &mut notes).await?;
            let text = |bytes| String::from_utf8(bytes).expect("utf-8");
            anyhow::Ok((text(out), text(notes)))
        };
        let user_of = async |key: &ApiKey| {
            let user = storage.user_by_key(&key.hash()).await.expect("lookup");
            user.map(|u| u.to_string())
        };

        assert!(run("key add alice").await.is_err(), "no such user");
        run("user add alice").await.expect("added");
        assert!(run("user add alice").await.is_err(), "already exists");
        let (out, notes) = run("key add alice").await.expect("issued");
        let key = ApiKey::parse(out.trim_end()).expect("only the key on stdout");
        assert!(!notes.contains(key.reveal()));
        assert_eq!(user_of(&key).await.as_deref(), Some("alice"));

        let (list, _) = run("key list").await.expect("listed");
        assert!(!list.contains(key.reveal()));
        let row = list.lines().nth(1).expect("one key");
        let id = row.split('\t').next().expect("id");
        assert!(row.ends_with("\t-"), "active: {row}");
        run(&format!("key revoke {id}")).await.expect("revoked");
        assert_eq!(user_of(&key).await, None);
        assert!(run(&format!("key revoke {id}")).await.is_err());
        let (list, _) = run("key list alice").await.expect("listed");
        assert!(!list.trim_end().ends_with("\t-"), "revoked: {list}");
    }
}
