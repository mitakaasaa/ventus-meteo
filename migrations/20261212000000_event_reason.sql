-- Reason of the transition. Until now only a measurement could cause one; now a rule may be
-- changed or disabled while it is active, and then weatherd closes it itself:
--   threshold     - a measurement crossed the threshold;
--   rule_changed  - the condition was changed and the last measurement does not match the new one;
--   rule_disabled - the rule is no longer checked at the station. There is no measurement: value,
--                   threshold, fetched_at and source are NULL, observed_at is the closing time.
ALTER TABLE event
    ADD COLUMN reason TEXT NOT NULL DEFAULT 'threshold'
        CHECK (reason IN ('threshold', 'rule_changed', 'rule_disabled')),
    ALTER COLUMN value DROP NOT NULL,
    ALTER COLUMN threshold DROP NOT NULL,
    ALTER COLUMN fetched_at DROP NOT NULL,
    ALTER COLUMN source DROP NOT NULL,
    -- Only a measurement starts a rule.
    ADD CONSTRAINT event_started_by_measurement
        CHECK (transition = 'ended' OR reason = 'threshold'),
    ADD CONSTRAINT event_has_measurement
        CHECK (reason = 'rule_disabled' OR
               num_nulls(value, threshold, fetched_at, source) = 0);

-- The default was needed only for the old rows: new ones must name the reason.
ALTER TABLE event ALTER COLUMN reason DROP DEFAULT;
