//! Access key: `ventus_` and 64 hexadecimal characters (256 random bits).

use std::fmt;

use sha2::{Digest, Sha256};
use ventus_storage::KeyHash;

/// The prefix lets secret scanners, and a person who finds the key in someone's log, recognise it.
const PREFIX: &str = "ventus_";
const KEY_BYTES: usize = 32;

/// An access key. Only [`ApiKey::reveal`] gives its text: there is no `Display`, and `Debug` hides
/// it, so it will not get into a log by accident.
#[derive(Clone, PartialEq, Eq)]
pub struct ApiKey(String);

impl ApiKey {
    /// A new random key (the source of randomness is the OS).
    pub fn generate() -> Result<Self, getrandom::Error> {
        let mut bytes = [0; KEY_BYTES];
        getrandom::fill(&mut bytes)?;
        let mut key = String::with_capacity(PREFIX.len() + 2 * KEY_BYTES);
        key.push_str(PREFIX);
        for byte in bytes {
            for nibble in [byte >> 4, byte & 0x0f] {
                key.push(char::from(b"0123456789abcdef"[usize::from(nibble)]));
            }
        }
        Ok(Self(key))
    }

    /// `None`: does not look like a key. Checking the form cuts off garbage before the database
    /// query.
    pub fn parse(key: &str) -> Option<Self> {
        let hex = key.strip_prefix(PREFIX)?;
        let valid = hex.len() == 2 * KEY_BYTES
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'));
        valid.then(|| Self(key.to_owned()))
    }

    /// What is stored in the database: the key cannot be recovered from a dump of the table.
    /// Comparing hashes does not have to take constant time: guessing a hash piece by piece would
    /// require building a key with a given beginning of the hash.
    pub fn hash(&self) -> KeyHash {
        Sha256::digest(self.0.as_bytes()).into()
    }

    /// Text of the key, to be shown to its owner once, when it is issued.
    pub fn reveal(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_key_parses_and_is_unique() {
        let key = ApiKey::generate().expect("os randomness");
        assert_eq!(ApiKey::parse(key.reveal()), Some(key.clone()));
        assert_eq!(key.reveal().len(), PREFIX.len() + 64);
        let another = ApiKey::generate().expect("os randomness");
        assert_ne!(key, another);
        assert_ne!(key.hash(), another.hash());
    }

    /// The hash is of the whole text of the key: `printf %s "$KEY" | sha256sum` gives the same as
    /// in the database.
    #[test]
    fn hash_is_sha256_of_the_text() {
        let key = ApiKey::parse(&format!("ventus_{}", "0".repeat(64))).expect("valid key");
        let hex: String = key.hash().iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "623fd4d8351eda7f601aa4c71049f58ab6bd383ff6528c72ff36cca85b2e09ac"
        );
    }

    #[test]
    fn malformed_keys_are_rejected() {
        let hex = "0123456789abcdef".repeat(4);
        assert!(ApiKey::parse(&format!("ventus_{hex}")).is_some());
        for bad in [
            String::new(),
            hex.clone(),
            format!("ventus_{}", &hex[1..]),
            format!("ventus_{hex}0"),
            format!("ventus_{}", hex.to_uppercase()),
            format!("ventus_{hex} "),
            format!("Ventus_{hex}"),
        ] {
            assert!(ApiKey::parse(&bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn debug_does_not_reveal_the_key() {
        let key = ApiKey::generate().expect("os randomness");
        assert_eq!(format!("{key:?}"), "ApiKey(..)");
    }
}
