//! User rules: CRUD for the API. Loading rules for the engine is in `rule`.
//!
//! The owner is in the condition of every query rather than in a check after reading: for these
//! functions someone else's rule does not exist, and there is no place to forget the check.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ventus_core::{RuleId, RuleSpec, StationId, UserName};

use crate::rule::parse_definition;
use crate::{Storage, StorageError};

/// SQLSTATE of an error raised by a trigger (`RAISE EXCEPTION`).
const RAISE_EXCEPTION: &str = "P0001";
/// How long an HTTP request waits for a row held by someone else's transaction. Less than a
/// background write: a waiting request holds a connection, the whole service has only a few of
/// them, and repeated edits of one locked rule would leave everyone else without the database.
const LOCK_TIMEOUT: Duration = Duration::from_millis(300);

#[derive(Debug, Clone, PartialEq)]
pub struct UserRule {
    pub id: RuleId,
    pub name: String,
    pub description: Option<String>,
    pub enabled: bool,
    /// An error: the definition was spoiled past the API; the text says what is wrong.
    pub definition: Result<RuleSpec, String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewUserRule {
    /// Built from the owner's name ([`RuleId::for_user`]).
    pub id: RuleId,
    pub name: String,
    pub description: Option<String>,
    pub enabled: bool,
    pub definition: RuleSpec,
}

/// An edit: `None`, the field does not change.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UserRulePatch {
    pub name: Option<String>,
    /// `Some(None)`: remove the description.
    pub description: Option<Option<String>>,
    pub enabled: Option<bool>,
    pub definition: Option<RuleSpec>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum CreateOutcome {
    Created(UserRule),
    /// The user already has or had a rule with this id: ids are not reused.
    IdTaken,
    /// The user already has `limit` rules.
    LimitReached,
}

#[derive(Debug, Clone, PartialEq)]
pub enum UpdateOutcome {
    Updated(UserRule),
    NotFound,
    /// The edit changes what must not be changed (kind, metric, aggregate, direction); the text
    /// says what exactly.
    Rejected(String),
}

impl Storage {
    /// The user's rules that are not deleted, by ascending id.
    pub async fn user_rules(&self, owner: &UserName) -> Result<Vec<UserRule>, StorageError> {
        let rows = sqlx::query_as!(
            UserRuleRow,
            r#"
            SELECT id, name, description, enabled, definition::text AS "definition!",
                   created_at, updated_at
            FROM rule
            WHERE owner = $1 AND deleted_at IS NULL
            ORDER BY id
            "#,
            owner.as_str(),
        )
        .fetch_all(&self.pool)
        .await?;
        let mut rules = Vec::with_capacity(rows.len());
        for row in rows {
            match RuleId::new(row.id.as_str()) {
                Ok(id) => rules.push(row.into_rule(id)),
                // The table checks the id too: one can get here only by weakening its CHECK.
                Err(error) => tracing::error!(%error, "rule skipped"),
            }
        }
        Ok(rules)
    }

    /// `None`: this user has no such rule (it does not exist, is deleted or belongs to someone
    /// else).
    pub async fn user_rule(
        &self,
        owner: &UserName,
        id: &RuleId,
    ) -> Result<Option<UserRule>, StorageError> {
        let row = sqlx::query_as!(
            UserRuleRow,
            r#"
            SELECT id, name, description, enabled, definition::text AS "definition!",
                   created_at, updated_at
            FROM rule
            WHERE id = $1 AND owner = $2 AND deleted_at IS NULL
            "#,
            id.as_str(),
            owner.as_str(),
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|row| row.into_rule(id.clone())))
    }

    /// Creates a rule if the user has fewer than `limit` of them (deleted ones do not count).
    pub async fn create_user_rule(
        &self,
        owner: &UserName,
        rule: &NewUserRule,
        limit: i64,
    ) -> Result<CreateOutcome, StorageError> {
        let definition = serde_json::to_string(&rule.definition)?;
        let mut tx = self.begin(LOCK_TIMEOUT).await?;
        // Lock on the user: otherwise two simultaneous requests together would exceed the limit.
        sqlx::query!(
            "SELECT name FROM api_user WHERE name = $1 FOR UPDATE",
            owner.as_str(),
        )
        .fetch_optional(&mut *tx)
        .await?;
        let taken = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT FROM rule WHERE id = $1) AS "taken!""#,
            rule.id.as_str(),
        )
        .fetch_one(&mut *tx)
        .await?;
        if taken {
            return Ok(CreateOutcome::IdTaken);
        }
        let count = sqlx::query_scalar!(
            r#"SELECT count(*) AS "count!" FROM rule WHERE owner = $1 AND deleted_at IS NULL"#,
            owner.as_str(),
        )
        .fetch_one(&mut *tx)
        .await?;
        if count >= limit {
            return Ok(CreateOutcome::LimitReached);
        }
        let row = sqlx::query_as!(
            UserRuleRow,
            r#"
            INSERT INTO rule (id, owner, name, description, enabled, definition)
            VALUES ($1, $2, $3, $4, $5, $6::text::jsonb)
            RETURNING id, name, description, enabled, definition::text AS "definition!",
                      created_at, updated_at
            "#,
            rule.id.as_str(),
            owner.as_str(),
            rule.name,
            rule.description,
            rule.enabled,
            definition,
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(CreateOutcome::Created(row.into_rule(rule.id.clone())))
    }

    pub async fn update_user_rule(
        &self,
        owner: &UserName,
        id: &RuleId,
        patch: &UserRulePatch,
    ) -> Result<UpdateOutcome, StorageError> {
        let definition = patch.definition.as_ref().map(serde_json::to_string);
        let definition = definition.transpose()?;
        let mut tx = self.begin(LOCK_TIMEOUT).await?;
        let updated = sqlx::query_as!(
            UserRuleRow,
            r#"
            UPDATE rule
            SET name = COALESCE($3, name),
                description = CASE WHEN $4 THEN $5 ELSE description END,
                enabled = COALESCE($6, enabled),
                definition = COALESCE($7::text::jsonb, definition)
            WHERE id = $1 AND owner = $2 AND deleted_at IS NULL
            RETURNING id, name, description, enabled, definition::text AS "definition!",
                      created_at, updated_at
            "#,
            id.as_str(),
            owner.as_str(),
            patch.name,
            patch.description.is_some(),
            patch.description.clone().flatten(),
            patch.enabled,
            definition,
        )
        .fetch_optional(&mut *tx)
        .await;
        match updated {
            Ok(row) => {
                tx.commit().await?;
                Ok(row.map_or(UpdateOutcome::NotFound, |row| {
                    UpdateOutcome::Updated(row.into_rule(id.clone()))
                }))
            }
            // What must not be changed is decided by the trigger `rule_before_update`: it alone
            // knows whether the rule has worked, and it also covers edits made past the API.
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some(RAISE_EXCEPTION) => {
                Ok(UpdateOutcome::Rejected(e.message().to_owned()))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// `false`: this user has no such rule.
    pub async fn delete_user_rule(
        &self,
        owner: &UserName,
        id: &RuleId,
    ) -> Result<bool, StorageError> {
        let mut tx = self.begin(LOCK_TIMEOUT).await?;
        let result = sqlx::query!(
            r#"
            UPDATE rule SET deleted_at = now()
            WHERE id = $1 AND owner = $2 AND deleted_at IS NULL
            "#,
            id.as_str(),
            owner.as_str(),
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    /// Stations from `stations` that the service does not know.
    pub async fn unknown_stations(
        &self,
        stations: &[StationId],
    ) -> Result<HashSet<StationId>, StorageError> {
        if stations.is_empty() {
            return Ok(HashSet::new());
        }
        let ids: Vec<String> = stations.iter().map(|s| s.as_str().to_owned()).collect();
        let known = sqlx::query_scalar!("SELECT id FROM station WHERE id = ANY($1)", &ids)
            .fetch_all(&self.pool)
            .await?;
        let known: HashSet<StationId> = known.into_iter().map(StationId::from).collect();
        let unknown = stations.iter().filter(|s| !known.contains(s));
        Ok(unknown.cloned().collect())
    }
}

struct UserRuleRow {
    id: String,
    name: String,
    description: Option<String>,
    enabled: bool,
    definition: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl UserRuleRow {
    fn into_rule(self, id: RuleId) -> UserRule {
        UserRule {
            id,
            name: self.name,
            description: self.description,
            enabled: self.enabled,
            definition: parse_definition(&self.definition),
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}
