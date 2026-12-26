-- Rules: what to check on every measurement. The metadata (whose rule, when created) is in columns,
-- the rule itself is JSON in `definition`. The schema of `definition` lives in the code
-- (`ventus_core::RuleSpec`): the JSON is parsed and validated on load, and an invalid rule is
-- skipped with an error in the log. Here is only a minimal check of its shape, so that the schema
-- is not duplicated in two places.
--
-- weatherd reads the rules at startup; a change takes effect after a restart (until there is REST).

CREATE TABLE rule (
    -- = RuleId: goes into the MQTT topics `events/{station}/{rule}` and into the CloudEvents
    -- `type`.
    id          TEXT PRIMARY KEY CHECK (id ~ '^[a-z0-9_-]{1,64}$'),
    definition  JSONB NOT NULL
                CHECK (jsonb_typeof(definition) = 'object' AND definition ? 'kind'),
    enabled     BOOLEAN NOT NULL DEFAULT true,
    name        TEXT NOT NULL,          -- human-readable: "Frost"
    description TEXT,
    owner       TEXT,                   -- NULL: a system rule
    -- Default of a system rule; NULL: no default (a user rule). A migration with a new default
    -- always changes it, but changes `definition` only if the rule was not edited by hand:
    --   UPDATE rule SET definition = CASE WHEN customized THEN definition ELSE <new> END,
    --                   default_definition = <new> WHERE id = ...;
    default_definition JSONB,
    -- "Edited by hand". Computed, not set by a trigger: a trigger could not tell a human's edit
    -- from a migration.
    customized  BOOLEAN NOT NULL GENERATED ALWAYS AS
                (default_definition IS NOT NULL AND definition <> default_definition) STORED,
    -- The definition weatherd last started with (written by weatherd itself): it shows that the
    -- condition was changed and the ongoing states have to be checked against it. The definition
    -- rather than a version number: "made a typo and put it back" is not a change. NULL: not
    -- applied yet.
    applied_definition JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- The rule is deleted. The row stays: `id` is never reused, otherwise the event history would
    -- mix two different rules under one id.
    deleted_at  TIMESTAMPTZ
);

CREATE FUNCTION rule_before_update() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    field TEXT;
BEGIN
    IF NEW.id <> OLD.id THEN
        RAISE EXCEPTION 'rule %: id cannot be changed', OLD.id
            USING HINT = 'create another rule';
    END IF;
    -- Another metric or direction is another rule. But only if the rule has already worked: until
    -- weatherd has started with it at least once there are no events and nothing to mix, and a typo
    -- in a new rule could not be fixed otherwise (the id is taken forever).
    IF OLD.applied_definition IS NOT NULL THEN
        FOREACH field IN ARRAY ARRAY['kind', 'metric', 'direction'] LOOP
            IF NEW.definition->>field IS DISTINCT FROM OLD.definition->>field THEN
                RAISE EXCEPTION 'rule %: % cannot be changed', OLD.id, field
                    USING HINT = 'create another rule';
            END IF;
        END LOOP;
    END IF;
    -- `applied_definition` is set by weatherd at startup, which is not an edit of the rule.
    IF (NEW.definition, NEW.default_definition, NEW.enabled, NEW.name, NEW.description,
        NEW.owner, NEW.deleted_at)
       IS DISTINCT FROM
       (OLD.definition, OLD.default_definition, OLD.enabled, OLD.name, OLD.description,
        OLD.owner, OLD.deleted_at) THEN
        NEW.updated_at := now();
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER rule_before_update BEFORE UPDATE ON rule
    FOR EACH ROW EXECUTE FUNCTION rule_before_update();

CREATE FUNCTION rule_before_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'rule %: rows are never deleted, the id must not be reused', OLD.id
        USING HINT = 'UPDATE rule SET deleted_at = now()';
END
$$;

CREATE TRIGGER rule_before_delete BEFORE DELETE ON rule
    FOR EACH ROW EXECUTE FUNCTION rule_before_delete();

-- System rules, initial values: change them with SQL (UPDATE definition) and restart weatherd.
-- Units are the SI units of the metric; durations are seconds of the measurements' `observed_at`.
-- Fog has no debounce: visibility comes mostly in hourly reports (and special ones), and a
-- confirmation would take an hour.
INSERT INTO rule (id, name, description, definition, default_definition)
SELECT id, name, description, definition, definition
FROM (VALUES
    ('frost', 'Frost',
     'Air temperature below 0 °C; ends at 0.5 °C and above.',
     '{"kind": "threshold", "metric": "temperature", "direction": "below", "threshold": 0.0,
       "hysteresis": 0.5, "debounce_secs": 300, "cooldown_secs": 1800}'::jsonb),
    ('fog', 'Fog',
     'Visibility below 1000 m (the WMO definition of fog); ends at 1200 m and above.',
     '{"kind": "threshold", "metric": "visibility", "direction": "below", "threshold": 1000.0,
       "hysteresis": 200.0, "debounce_secs": 0, "cooldown_secs": 1800}'::jsonb),
    ('strong_wind', 'Strong wind',
     'Mean wind above 15 m/s; ends at 13 m/s and below.',
     '{"kind": "threshold", "metric": "wind_speed", "direction": "above", "threshold": 15.0,
       "hysteresis": 2.0, "debounce_secs": 120, "cooldown_secs": 1800}'::jsonb)
) AS system_rules(id, name, description, definition);
