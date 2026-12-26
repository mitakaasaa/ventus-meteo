# How rules work

The exact behaviour of the rule engine and the reasons for it. Code: `crates/processor/src/rules.rs`, windows
in `window.rs` and `minutes.rs`, definitions in `crates/core/src/rule.rs`. How to use rules is described in
[Create your own rule](../../guide/create-a-rule.md).

## States and transitions

The engine keeps a state for each pair of station and rule. For a rule `below` a threshold `T` with hysteresis
`H` (`above` is the mirror image):

- not active: starts when the value is strictly below `T`. The event has `threshold = T`;
- active: ends when the value is at least `T + H`. The event has `threshold = T + H`;
- between them nothing happens.

**Time is the time of measurements**, not the clock of the service. So the behaviour is the same for live
data, for late data and for data collected after a stop. A measurement that is not newer than the last one
checked for this pair is ignored: history is not rewritten. The only thing that uses the clock is `stale`,
since a silent station has no time of its own.

## Debounce

The condition has to hold on all measurements for `debounce_secs`. One measurement that does not fit resets
the waiting; a report without this metric does not. The event carries the value and the time of the
measurement that confirmed it.

This depends on how often the metric arrives at this station. The engine takes the median of the last 7
intervals (`Cadence` in `core`). With fewer than 3 the interval is unknown: gaps are then judged as at an
hourly station, and a transition is never immediate.

- **A known interval at least as long as the debounce**: the transition is immediate, from one measurement.
  Waiting for a confirmation would take an hour. Hysteresis protects against flicker.
- **A gap** of more than 2.5 intervals (at least 10 minutes) resets the waiting: two points at the ends of a
  gap confirm nothing. But only once in a series. Some stations send their data in a batch once an hour, and
  otherwise a rule there could never start.

## Cooldown

After an end, the next start is possible only `cooldown_secs` later. It does not delay an end.

## Windows

A window rule compares an aggregate over the period that ends with the measurement: `(t − length, t]`. For
`rise` and `drop` the beginning is included, because "in 3 hours" means a comparison with exactly 3 hours ago.
There is no plain difference with the value of 3 hours ago on purpose: there may be no measurement in that
minute.

Results are rounded to 0.001. Otherwise the error of `f32` would produce transitions exactly on the threshold.

### Gaps

A measurement speaks for the hour before it. A window is complete if at least 90 % of it is covered: a day may
lack two hourly reports, three hours may lack none. In an incomplete window a transition happens **only if the
missing data could not undo it** (`Reading::proves`): 25 mm in half of the window is already more than 20, but
"the rain has ended" cannot be said. An average over an incomplete window proves nothing.

Two details:

- for `rise` and `drop` the 90 % are counted together with the hour before the window, because its first
  measurement speaks for that hour;
- for `min`, `max` and `avg`, a measurement after more than 90 minutes of silence speaks only for its own
  minute if it is the oldest in the window. Otherwise a single value after a break would count as an hour.

If it cannot be decided, there was no check: the state, the waiting and `previous_value` stay as they are, and
`stale` counts from the last real check. A station that never covers 90 % of a day can start a daily rule but
never end it. It stays `active: true, stale: true`.

### Precipitation

`precipitation_1h` is a sum for the last hour, and one-minute stations send it every minute. So only values at
least an hour apart are added. A value whose hour begins before the window counts in part.

Next to a gap it is unknown how much of the rain in a skipped value has been counted already. The engine keeps
two estimates, "at least" and "if it rained evenly", and uses the one that favours the present state. With a
single estimate a rule would start and end every hour after a gap in the rain.

### Buffers

For each station and metric there are 25 hours of measurements, at most one per minute. 25 and not 24, because
a measurement may be checked late, and `rise` needs the beginning of the window too. A buffer is a list while
it has fewer than 750 measurements, and a ring with a slot for every minute from then on. It returns to a list
at 600, so that it does not change back and forth. Buffers exist for all metrics, whether a rule needs them or
not: a new rule does not have to wait for a day. `wind_direction` has none, as there are no rules on it.

## `stale`

A rule is stale when the last measurement of its metric is older than 2.5 intervals (at least 10 minutes) plus
the margin of the source, `Source::max_delay`. A short interval is trusted only if **all** the last 7
intervals are short. An hourly station sends extra reports in bad weather, and its silence until the next full
hour would otherwise look like a failure, just when it matters.

It is not an event, because the rule has not changed its state. It is checked after every batch and once a
minute.

## Changes of a rule

| Change | What happens to active states |
|---|---|
| Threshold, hysteresis or length of the window | each is compared with the new condition by the last known measurement. It stays if the rule would also start now, otherwise it ends with `rule_changed` |
| Debounce, cooldown, name | nothing |
| Turned off, deleted, station removed, owner without a key for 30 minutes | ends with `rule_disabled`, and the retained message in `alerts` is deleted |
| The definition is broken | nothing: the rule is not checked, its states stay. A typo must not end all frosts |

- Closing everything at every edit would send false ends to all stations.
- `id`, `kind`, `metric`, `aggregate` and `direction` cannot be changed once the rule has been checked.
  Otherwise one id would mix the history of two rules. A trigger in the database enforces this. For the same
  reason rows are never deleted.
- Closing events and the new `applied_definition` are written in one transaction. If the service stopped
  between them, the states would be closed twice or never.
- A rule that waits for enough data after an edit is compared later (`RuleState::recheck`). A restart forgets
  this, and then the ordinary check decides.

The reloader compares the table with what is in use once a minute. If anything fails, the next pass simply
does it again. It is the only one that reads the rules: two readers could apply two edits in the wrong order.

New defaults of built-in rules in a migration must not overwrite manual changes:

```sql
UPDATE rule
SET definition = CASE WHEN customized THEN definition ELSE '<new>' END, default_definition = '<new>'
WHERE id = 'frost';
```

## Restart

The state of a pair is its last row in `event`, and windows are filled from the measurements.
`RuleEngine::restore` builds the engine as it was, and `reload` then applies the present rules, as with any
edit. The waiting of a debounce is not saved.

## Accepted limits

- **Two reports of a station in one minute** (Canada at the full hour): the first one to arrive is checked,
  while the database has both merged. A transition may shift. One of 8,253 in a check of a day.
- **An event that went out over MQTT but not into the database** is created again after a restart, with
  another id.
- **A station with fewer than four measurements in the last day** before a stop has an unknown interval, so a
  rule with debounce may start one report later.

## How it was checked

Transitions of 72 hours were computed again from the raw measurements by a separate script, with 10 rules of
all kinds: 8,252 of 8,253 agree. The remaining one is the two reports in one minute.
