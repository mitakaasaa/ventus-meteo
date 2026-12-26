# Change the rules for everybody

The service comes with three rules that apply to all stations and are visible to everybody: `frost`,
`fog` and `strong_wind`. You can change them, turn them off and add your own. They are rows of the table
`rule`, and changes take effect within a minute, without a restart.

Rules of a single user are different: users manage them [over REST](../guide/create-a-rule.md).

## Before you start

Open the database on the server, as root:

```bash
cd /opt/ventus
docker compose exec postgres psql -U weatherd
```

See what there is:

```sql
SELECT id, enabled, customized, definition FROM rule WHERE owner IS NULL AND deleted_at IS NULL;
```

The fields of a definition are described in [Create your own rule](../guide/create-a-rule.md).

## Change a threshold

```sql
UPDATE rule SET definition = jsonb_set(definition, '{threshold}', '-2.0') WHERE id = 'frost';
```

Stations where the rule is active but the new condition is not met get an `ended` event with the reason
`rule_changed`.

The metric, the aggregate and the direction of a rule cannot be changed. Add another rule instead.

To return a built-in rule to what it was:

```sql
UPDATE rule SET definition = default_definition WHERE id = 'frost';
```

## Turn a rule off

```sql
UPDATE rule SET enabled = false WHERE id = 'fog';
```

Where the rule was active, it ends with the reason `rule_disabled`.

## Add a rule

```sql
INSERT INTO rule (id, name, definition) VALUES ('heat', 'Heat',
  '{"kind": "threshold", "metric": "temperature", "direction": "above",
    "threshold": 30.0, "hysteresis": 1.0, "debounce_secs": 600, "cooldown_secs": 1800}');
```

The id becomes part of MQTT topics and event types, and **it can never be used again**, even after the
rule is deleted. Use lowercase letters, digits and `_`. A hyphen is not allowed: it marks the rules of
users.

## Delete a rule

```sql
UPDATE rule SET deleted_at = now() WHERE id = 'heat';
```

**This cannot be undone.** `DELETE` is refused.

## Check the result

A minute later look at the log:

```bash
journalctl -u weatherd --since '-3 min' | grep -E 'rules reloaded|invalid rule'
```

- `rules reloaded ... broken=0`: the change is in use.
- `invalid rule definition, rule is not evaluated`: there is a mistake in the definition, and the message
  names it. The rule is not checked until you correct it, but nothing has been closed.
