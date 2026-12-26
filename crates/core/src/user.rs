//! A user is an owner of rules.

use std::fmt;
use std::str::FromStr;

use thiserror::Error;

/// Maximum length of a name.
const USER_NAME_MAX_LEN: usize = 16;
/// Names taken by the service itself: `weatherd` is its login at the broker, `system` is reserved
/// so that no one can pass for the system.
const RESERVED: [&str; 2] = ["weatherd", "system"];
/// Beginning of the names of the broker's test users (`deploy/docker-compose.yml`): everyone knows
/// their password, and an owner with such a name would give away their `users/{name}/...` to
/// anyone.
const RESERVED_PREFIX: &str = "test_";

/// User name, for example `alice`.
///
/// It goes into the ids of the user's rules (`alice-gale`, [`crate::RuleId`]) and into MQTT topics
/// (`users/alice/...`), hence only `[a-z0-9_]`, 1–16 characters. There is no hyphen on purpose: it
/// separates the name from the rest of a rule id.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UserName(String);

impl UserName {
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidUserName> {
        let name = name.into();
        let valid = !name.is_empty()
            && name.len() <= USER_NAME_MAX_LEN
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !valid {
            return Err(InvalidUserName::Characters(name));
        }
        if RESERVED.contains(&name.as_str()) || name.starts_with(RESERVED_PREFIX) {
            return Err(InvalidUserName::Reserved(name));
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for UserName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for UserName {
    type Err = InvalidUserName;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InvalidUserName {
    #[error("invalid user name {0:?}: expected 1-16 characters from [a-z0-9_]")]
    Characters(String),
    #[error("user name {0:?} is reserved")]
    Reserved(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_is_a_safe_prefix_and_topic_level() {
        for ok in ["alice", "bob_2", "0", &"a".repeat(16)] {
            assert_eq!(UserName::new(ok).expect("valid").as_str(), ok);
        }
        for bad in [
            "",
            "Alice",
            "a-b",
            "a/b",
            "a+",
            "#",
            "a.b",
            "имя",
            &"a".repeat(17),
        ] {
            assert!(UserName::new(bad).is_err(), "{bad:?}");
        }
        assert_eq!(
            UserName::new("weatherd"),
            Err(InvalidUserName::Reserved("weatherd".into()))
        );
        assert_eq!(
            UserName::new("test_alice"),
            Err(InvalidUserName::Reserved("test_alice".into()))
        );
        assert!(UserName::new("tester").is_ok());
        assert!(UserName::new("my_test_").is_ok());
    }
}
