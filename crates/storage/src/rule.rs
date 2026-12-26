//! Rules: loading, and the mark that changes have been applied.
//!
//! `definition` is stored as JSONB, while the schema is in the code (`RuleSpec`): the JSON is
//! parsed and checked here. A broken rule is not checked, since one rule with a typo must not stop
//! the service and the other rules, but it does not count as disabled either: its state is left
//! alone ([`RuleSet::broken`]).

use chrono::TimeDelta;
use ventus_core::{BrokenRule, Event, Rule, RuleId, RuleSet, RuleSpec};

use crate::event::insert_events;
use crate::{Storage, StorageError, WRITE_LOCK_TIMEOUT};

/// How long a user's rules are checked after the user's last key has expired or been revoked. The
/// margin is there so that replacing a key does not close ongoing states.
const OWNER_GRACE: TimeDelta = TimeDelta::minutes(30);

impl Storage {
    /// Enabled rules that are not deleted, by ascending id. A user's rules only while the user has
    /// a valid key and for another [`OWNER_GRACE`]: otherwise the rules of someone who came once
    /// and never returned would be computed forever. For the engine this is the same as disabled
    /// ones, but `enabled` does not change: with a new key they will be checked again by
    /// themselves.
    pub async fn rules(&self) -> Result<RuleSet, StorageError> {
        let rows = sqlx::query_as!(
            RuleRow,
            r#"
            SELECT id, definition::text AS "definition!"
            FROM rule
            WHERE enabled AND deleted_at IS NULL
              AND (owner IS NULL OR EXISTS (
                  SELECT FROM api_key
                  -- LEAST skips NULL: a key that is not revoked ends at `expires_at`.
                  WHERE user_name = rule.owner
                    AND LEAST(expires_at, revoked_at) > now() - $1::interval
              ))
            ORDER BY id
            "#,
            OWNER_GRACE as _,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rule_set(rows))
    }

    /// The definitions the rule engine last checked the rules with (including rules disabled and
    /// deleted since then), by ascending id. State is restored with them at startup, and changes
    /// are applied on top. A rule that has not been checked yet or whose past definition cannot be
    /// parsed (the format has changed) does not get here.
    pub async fn applied_rules(&self) -> Result<Vec<Rule>, StorageError> {
        let rows = sqlx::query_as!(
            RuleRow,
            r#"
            SELECT id, applied_definition::text AS "definition!"
            FROM rule
            WHERE applied_definition IS NOT NULL
            ORDER BY id
            "#,
        )
        .fetch_all(&self.pool)
        .await?;
        let set = rule_set(rows);
        for BrokenRule { id, error } in &set.broken {
            tracing::warn!(rule = %id, error, "cannot parse previously applied rule definition");
        }
        Ok(set.rules)
    }

    /// Writes the applied rule changes in one transaction: the events that closed the states of
    /// changed and disabled rules, and the definitions the state was checked against (`applied`).
    /// Only together: otherwise a restart between them would close the states twice or not at all.
    pub async fn commit_rule_changes(
        &self,
        closed: &[Event],
        applied: &[Rule],
    ) -> Result<(), StorageError> {
        let mut id = Vec::with_capacity(applied.len());
        let mut definition = Vec::with_capacity(applied.len());
        for rule in applied {
            id.push(rule.id.as_str().to_owned());
            definition.push(serde_json::to_string(&rule.spec)?);
        }
        let mut tx = self.begin(WRITE_LOCK_TIMEOUT).await?;
        insert_events(&mut *tx, closed).await?;
        // The definition is the one that was loaded, not the current one: the rule may have been
        // changed since then.
        sqlx::query!(
            r#"
            UPDATE rule SET applied_definition = loaded.definition::jsonb
            FROM UNNEST($1::text[], $2::text[]) AS loaded(id, definition)
            WHERE rule.id = loaded.id
              AND rule.applied_definition IS DISTINCT FROM loaded.definition::jsonb
            "#,
            &id,
            &definition,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}

/// A row of the `rule` table: what the rule engine needs. JSON is read as text: a number that
/// Postgres can store and `f64` cannot (`1e400`) should spoil one rule, not the reading of all
/// rows.
struct RuleRow {
    id: String,
    definition: String,
}

fn rule_set(rows: Vec<RuleRow>) -> RuleSet {
    let mut set = RuleSet::default();
    for row in rows {
        let id = match RuleId::new(row.id) {
            Ok(id) => id,
            Err(error) => {
                tracing::error!(%error, "invalid rule id, rule skipped");
                continue;
            }
        };
        match parse_definition(&row.definition) {
            Ok(spec) => set.rules.push(Rule { id, spec }),
            Err(error) => set.broken.push(BrokenRule { id, error }),
        }
    }
    set
}

/// Parses and checks a definition; the error is a text for a human.
pub(crate) fn parse_definition(definition: &str) -> Result<RuleSpec, String> {
    let spec: RuleSpec = serde_json::from_str(definition).map_err(|e| e.to_string())?;
    spec.validate().map_err(|e| e.to_string())?;
    Ok(spec)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use ventus_core::Metric;

    use super::*;

    fn row(id: &str, definition: Value) -> RuleRow {
        RuleRow {
            id: id.to_owned(),
            definition: definition.to_string(),
        }
    }

    fn threshold() -> Value {
        json!({"kind": "threshold", "metric": "temperature", "direction": "below",
               "threshold": 0.0})
    }

    #[test]
    fn broken_rules_are_reported_not_dropped() {
        let set = rule_set(vec![
            // A typo in a field.
            row(
                "typo",
                json!({"kind": "threshold", "metric": "temperature", "direction": "below",
                       "treshold": 0.0}),
            ),
            // It can be parsed but makes no sense.
            row(
                "nonsense",
                json!({"kind": "threshold", "metric": "temperature", "direction": "below",
                       "threshold": 0.0, "hysteresis": -1.0}),
            ),
            // Postgres can store such a number, f64 cannot.
            RuleRow {
                definition: threshold().to_string().replace("0.0", "1e400"),
                ..row("huge", threshold())
            },
            // An id that cannot be a topic level (past the CHECK of the table): there can be no
            // events with such an id, and it has no state.
            row("Frost", threshold()),
            row("frost", threshold()),
        ]);
        let broken: Vec<&str> = set.broken.iter().map(|b| b.id.as_str()).collect();
        assert_eq!(broken, ["typo", "nonsense", "huge"]);
        // The error text shows what to fix.
        assert!(set.broken[0].error.contains("treshold"), "{:?}", set.broken);
        assert!(set.broken[1].error.contains("hysteresis"));
        assert_eq!(set.rules.len(), 1, "other rules keep working");
        assert_eq!(set.rules[0].spec.metric(), Metric::Temperature);
    }
}
