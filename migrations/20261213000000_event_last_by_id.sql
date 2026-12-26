-- The last transition of a (station, rule) pair is the last one created (by id), not the last by
-- observed_at. For rule_disabled observed_at is the closing time, not the time of a measurement: a
-- rule that was disabled and enabled again at once may start on a measurement made seconds earlier.
-- By observed_at the last one would still be ended, and started would repeat after a restart.
DROP INDEX event_last_transition_idx;
CREATE INDEX event_last_transition_idx ON event (station_id, rule, id DESC);
