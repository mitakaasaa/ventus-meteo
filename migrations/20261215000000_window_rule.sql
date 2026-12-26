-- Window rules (`kind: "window"`): the threshold is compared with an aggregate over a period, not
-- with a measurement.

-- The window the rule had at the moment of the transition: its length may change later, and `value`
-- makes no sense without it. NULL: a rule on a single measurement.
ALTER TABLE event
    ADD COLUMN aggregate   TEXT
        CHECK (aggregate IN ('min', 'max', 'avg', 'sum', 'rise', 'drop')),
    ADD COLUMN window_secs INTEGER CHECK (window_secs > 0),
    ADD CONSTRAINT event_window_is_whole
        CHECK ((aggregate IS NULL) = (window_secs IS NULL));

-- `aggregate` joins the immutable fields of a rule: maximum wind and mean wind are different rules,
-- and their events would mix under one id. The window length may be changed, like the threshold.
-- The rest of the function is as before (20261211000000_rule.sql).
CREATE OR REPLACE FUNCTION rule_before_update() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    field TEXT;
BEGIN
    IF NEW.id <> OLD.id THEN
        RAISE EXCEPTION 'rule %: id cannot be changed', OLD.id
            USING HINT = 'create another rule';
    END IF;
    IF OLD.applied_definition IS NOT NULL THEN
        FOREACH field IN ARRAY ARRAY['kind', 'metric', 'aggregate', 'direction'] LOOP
            IF NEW.definition->>field IS DISTINCT FROM OLD.definition->>field THEN
                RAISE EXCEPTION 'rule %: % cannot be changed', OLD.id, field
                    USING HINT = 'create another rule';
            END IF;
        END LOOP;
    END IF;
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
