//! API users and their keys. The key itself never gets here, only its SHA-256.

use chrono::{DateTime, TimeDelta, Utc};
use ventus_core::UserName;

use crate::{Storage, StorageError};

/// SHA-256 of an access key.
pub type KeyHash = [u8; 32];

/// An issued key without the key itself: only the one who issued it has seen it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiKeyInfo {
    pub id: i64,
    pub user: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    /// When it was revoked (by an administrator or by the user, with logout).
    pub revoked_at: Option<DateTime<Utc>>,
}

impl Storage {
    /// `false`: there is already such a user.
    pub async fn add_user(&self, user: &UserName) -> Result<bool, StorageError> {
        let result = sqlx::query!(
            "INSERT INTO api_user (name) VALUES ($1) ON CONFLICT DO NOTHING",
            user.as_str(),
        )
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// A new key that is valid for `lifetime`; `None`: there is no such user.
    pub async fn add_key(
        &self,
        user: &UserName,
        hash: &KeyHash,
        lifetime: TimeDelta,
    ) -> Result<Option<ApiKeyInfo>, StorageError> {
        let key = sqlx::query_as!(
            ApiKeyInfo,
            r#"
            INSERT INTO api_key (user_name, key_hash, expires_at)
            SELECT name, $2, now() + $3::interval FROM api_user WHERE name = $1
            RETURNING id, user_name AS "user", created_at, expires_at, revoked_at
            "#,
            user.as_str(),
            hash.as_slice(),
            lifetime as _,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(key)
    }

    /// Keys of a user (`None`: of all users), by ascending id.
    pub async fn keys(&self, user: Option<&UserName>) -> Result<Vec<ApiKeyInfo>, StorageError> {
        let keys = sqlx::query_as!(
            ApiKeyInfo,
            r#"
            SELECT id, user_name AS "user", created_at, expires_at, revoked_at
            FROM api_key
            WHERE $1::text IS NULL OR user_name = $1
            ORDER BY id
            "#,
            user.map(UserName::as_str),
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(keys)
    }

    /// Revokes a key: takes effect from the very next request. `false`: there is no such key or it
    /// is already revoked.
    pub async fn revoke_key(&self, id: i64) -> Result<bool, StorageError> {
        let result = sqlx::query!(
            "UPDATE api_key SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL",
            id,
        )
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Revokes the key being used now (logout). `false`: it is no longer valid.
    pub async fn revoke_key_by_hash(&self, hash: &KeyHash) -> Result<bool, StorageError> {
        let result = sqlx::query!(
            "UPDATE api_key SET revoked_at = now()
             WHERE key_hash = $1 AND revoked_at IS NULL AND expires_at > now()",
            hash.as_slice(),
        )
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Whose key this is; `None`: the key is unknown, revoked or expired.
    pub async fn user_by_key(&self, hash: &KeyHash) -> Result<Option<UserName>, StorageError> {
        let name = sqlx::query_scalar!(
            "SELECT user_name FROM api_key
             WHERE key_hash = $1 AND revoked_at IS NULL AND expires_at > now()",
            hash.as_slice(),
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(name.and_then(|name| {
            UserName::new(name)
                // The table checks the name too, but the `test_*` users created before the ban have
                // stayed in it (migration `20261220000000`; it revoked their keys).
                .inspect_err(|error| tracing::error!(%error, "api key of an invalid user"))
                .ok()
        }))
    }
}
