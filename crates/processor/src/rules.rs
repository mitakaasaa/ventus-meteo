//! Rule engine: checks the rules on every measurement and creates transition events
//! (`started`/`ended`): edge-triggered, with hysteresis, debounce and cooldown.
//!
//! - The set of rules is "compiled" into an index: metric → rules on it. A measurement is checked
//!   only by the rules of its own metrics.
//! - State is kept per (station, rule) pair: whether the rule is active, the last measurement
//!   checked, since when the transition condition has held (debounce), when the rule ended
//!   (cooldown). The state of a station is created on its first observation, a window buffer on the
//!   first measurement of the metric, and the buffer grows, shrinks and changes its kind only when
//!   the number of measurements in it changes; there are no other allocations on the hot path,
//!   events are created only on transitions.
//! - Time is the `observed_at` of measurements, not the service clock: the behaviour is the same
//!   with live data and with a provider delay. A measurement that is not newer than the last one
//!   checked for the pair is ignored: the history of transitions is not rewritten after the fact.
//!   The exception is [`RuleEngine::refresh`]: a station that went silent has no `observed_at`.
//! - Debounce depends on how often the metric arrives at the station ([`Cadence`]): a gap in the
//!   data resets the wait, and if reports are rarer than the debounce itself, there is nothing to
//!   wait for and the transition is immediate.
//! - A window rule compares with the threshold not a measurement but an aggregate over the window
//!   that this measurement closes ([`StationWindows`]); everything else is the same. If gaps in the
//!   data make the window inconclusive, there was no check: the state and the wait do not change,
//!   and staleness is counted from the last check that did take place.
//! - The set of rules changes on the fly ([`RuleEngine::reload`]): states are carried over by rule
//!   id; active states of changed and disabled rules are closed by `ended` events with a cause of
//!   their own ([`Cause`]).
//! - A restart is an edit of the set like any other: [`RuleEngine::restore`] restores the engine
//!   with the previous definitions from the last transition of each pair (table `event`), and
//!   `reload` applies the current ones. Measurements that are already in the database are not run
//!   again (the collector catches up on those missed during downtime). The debounce wait and the
//!   previous value are not preserved: the first event after a restart has `previous_value` `null`
//!   (the value of the transition may be many days old, which is hardly "the previous
//!   measurement").
//! - The id of an event is created here and nowhere else ([`new_event`]): `Uuid::now_v7()` is
//!   monotonic within a process, so the order of ids is the order of creation (the cursor of
//!   `/v1/events`).

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, TimeDelta, Utc};
use uuid::Uuid;
use ventus_core::{
    Batch, BrokenRule, Cadence, Cause, Event, Measurement, Metric, Observation, Rule, RuleId,
    RuleSet, Source, StationId, ThresholdSpec, Transition, Trigger, Window,
};
use ventus_events::{Freshness, RuleChanges};

use crate::window::{Reading, StationWindows, Windows};

/// Slot of a rule in the engine: its index is the index of the rule's state at every station.
#[derive(Debug)]
struct Slot {
    id: RuleId,
    metric: Metric,
    /// `None`: a rule on a single measurement.
    window: Option<Window>,
    /// The definition by which the rule is checked (for a suspended one, was checked); `None`: it
    /// is unknown what it was.
    compiled: Option<CompiledRule>,
    /// The definition in the database is broken: the rule is not checked, but its states are kept.
    suspended: bool,
}

impl Slot {
    fn new(rule: Rule) -> Self {
        Self {
            id: rule.id,
            metric: rule.spec.metric(),
            window: rule.spec.window(),
            compiled: Some(CompiledRule::new(rule.spec.condition())),
            suspended: false,
        }
    }

    /// Whether this is the same rule, perhaps with a different threshold and window length. A
    /// different metric, aggregate or direction makes a different rule: past events do not belong
    /// to it (this is possible until `applied_definition` is written to the database). An unknown
    /// previous direction (`compiled` is `None`) does not count as a difference.
    fn same_rule(&self, other: &Self) -> bool {
        let aggregate = |slot: &Self| slot.window.map(|w| w.aggregate);
        let direction = |slot: &Self| slot.compiled.as_ref().map(|c| c.spec.direction);
        let same_direction = match (direction(self), direction(other)) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        self.id == other.id
            && self.metric == other.metric
            && aggregate(self) == aggregate(other)
            && same_direction
    }

    /// Whether both definitions decide in the same way if a value matches. If the previous one is
    /// unknown, the condition is considered different.
    fn same_condition(&self, other: &Self) -> bool {
        match (&self.compiled, &other.compiled) {
            (Some(a), Some(b)) => self.window == other.window && a.spec.same_condition(&b.spec),
            _ => false,
        }
    }

    /// Compares with the threshold the measurement `value` or the aggregate over the window that it
    /// closed. `None`: inconclusive, the window has gaps that could change the conclusion.
    fn verdict(
        &self,
        windows: &StationWindows,
        active: bool,
        at: DateTime<Utc>,
        value: f32,
    ) -> Option<Verdict> {
        let spec = &self.compiled.as_ref()?.spec;
        let reading = match self.window {
            None => Reading::exact(value),
            Some(window) => windows.read(self.metric, window, at)?,
        };
        let value = reading.value(spec.direction, active);
        let wants_change = if active {
            spec.exits(value)
        } else {
            spec.enters(value)
        };
        reading
            .proves(spec.direction, active != wants_change)
            .then_some(Verdict {
                value,
                wants_change,
            })
    }
}

/// Result of the comparison with the threshold.
struct Verdict {
    value: f32,
    /// The transition condition (start or end) holds.
    wants_change: bool,
}

/// A rule ready to be checked.
#[derive(Debug)]
struct CompiledRule {
    spec: ThresholdSpec,
    /// `None`: all stations.
    stations: Option<HashSet<StationId>>,
    debounce: TimeDelta,
    cooldown: TimeDelta,
}

impl CompiledRule {
    fn new(spec: &ThresholdSpec) -> Self {
        Self {
            stations: spec.stations.as_ref().map(|s| s.iter().cloned().collect()),
            debounce: spec.debounce(),
            cooldown: spec.cooldown(),
            spec: spec.clone(),
        }
    }

    fn applies_to(&self, station: &StationId) -> bool {
        self.stations.as_ref().is_none_or(|s| s.contains(station))
    }
}

impl Slot {
    /// Checks the measurement `value` of the rule's metric. `Some`: the rule changed its state.
    /// `cadence` is how often the metric arrived before this measurement; `windows` already
    /// contains it.
    fn step(
        &self,
        state: &mut RuleState,
        cadence: &Cadence,
        windows: &StationWindows,
        obs: &Observation,
        value: f32,
    ) -> Option<Event> {
        let rule = self.compiled.as_ref()?;
        let at = obs.observed_at;
        let gap = state.last_seen.map(|seen| at - seen);
        if gap.is_some_and(|gap| gap <= TimeDelta::zero()) {
            return None;
        }
        if state.recheck && state.active {
            let closed = self.finish_recheck(state, windows, obs, value);
            if closed.is_some() {
                return closed;
            }
        }
        let verdict = self.verdict(windows, state.active, at, value);
        state.unproven = verdict.is_none();
        let Verdict {
            value,
            wants_change,
        } = verdict?;
        let previous_value = state.last_value;
        state.last_seen = Some(at);
        state.last_value = Some(value);

        if !wants_change {
            // A measurement that does not match resets the debounce wait.
            state.reset_pending();
            return None;
        }
        if !state.debounce_is_over(at, gap, cadence, rule.debounce) {
            return None;
        }
        // The wait is not reset: when the cooldown is over, the debounce already counts.
        if !state.active && state.is_cooling_down(at, rule.cooldown) {
            return None;
        }

        state.active = !state.active;
        state.reset_pending();
        state.recheck = false;
        state.published = true;
        // The publisher does the same on a transition: if the data is stale, the next `refresh`
        // will say so.
        state.stale_since = None;
        let (transition, threshold) = if state.active {
            (Transition::Started, rule.spec.threshold)
        } else {
            state.last_ended_at = Some(at);
            (Transition::Ended, rule.spec.exit_threshold())
        };
        Some(new_event(
            self,
            &obs.station,
            transition,
            at,
            Cause::Threshold(Trigger {
                value,
                previous_value,
                threshold,
                fetched_at: obs.fetched_at,
                source: obs.source,
            }),
        ))
    }

    /// The condition of the rule was changed while the rule was active: checks the state against
    /// the new condition by the last known measurement. Returns an event if the rule had to be
    /// closed. If the measurement matches, the new rule would have started from scratch too, and
    /// there is nothing to close. If it is inconclusive (an incomplete window, no measurements),
    /// the state stays, and the first conclusive check does the comparison (`RuleState::recheck`).
    fn recheck(
        &self,
        station: &StationId,
        state: &mut RuleState,
        metric: &MetricState,
        windows: &StationWindows,
    ) -> Option<Event> {
        let threshold = self.compiled.as_ref()?.spec.threshold;
        state.recheck = true;
        let (at, last) = metric.last()?;
        let verdict = self.verdict(windows, false, at, last.value);
        state.unproven = verdict.is_none();
        let verdict = verdict?;
        if verdict.wants_change {
            // The decision was made by this measurement: older ones, which the first poll after a
            // restart brings again, do not revise it.
            state.recheck = false;
            state.last_seen = Some(at);
            state.last_value = Some(verdict.value);
            return None;
        }
        let trigger = Trigger {
            value: verdict.value,
            // There is no previous one: the last measurement may be many days old.
            previous_value: None,
            threshold,
            fetched_at: last.fetched_at,
            source: last.source,
        };
        Some(self.close_changed(station, state, at, trigger))
    }

    /// The condition was changed when nothing could be concluded ([`Slot::recheck`]): the first
    /// conclusive check decides, in the same way as the check at the moment of the edit would have.
    /// Returns an event if the rule had to be closed.
    fn finish_recheck(
        &self,
        state: &mut RuleState,
        windows: &StationWindows,
        obs: &Observation,
        value: f32,
    ) -> Option<Event> {
        let threshold = self.compiled.as_ref()?.spec.threshold;
        let verdict = self.verdict(windows, false, obs.observed_at, value)?;
        if verdict.wants_change {
            state.recheck = false;
            return None;
        }
        let trigger = Trigger {
            value: verdict.value,
            // The previous check was over the same window: when the window length changes, `reload`
            // forgets its value.
            previous_value: state.last_value,
            threshold,
            fetched_at: obs.fetched_at,
            source: obs.source,
        };
        let closed = self.close_changed(&obs.station, state, obs.observed_at, trigger);
        state.last_value = Some(verdict.value);
        Some(closed)
    }

    /// Closes a state that the new condition of the rule does not confirm: `ended` with the cause
    /// `rule_changed` by the measurement `trigger` made at `at`. After such a closing there is no
    /// cooldown.
    fn close_changed(
        &self,
        station: &StationId,
        state: &mut RuleState,
        at: DateTime<Utc>,
        trigger: Trigger,
    ) -> Event {
        let cause = Cause::RuleChanged(trigger);
        let closed = new_event(self, station, Transition::Ended, at, cause);
        *state = RuleState::after(&closed);
        closed
    }

    /// Checks a state that has missed measurements (a restart, a broken definition) against the
    /// last known one. If that measurement confirms the state, the check counts: late measurements
    /// older than it are not judged, and a window rule that has been on for long is not considered
    /// stale until the first poll.
    fn confirm_by_last(
        &self,
        state: &mut RuleState,
        metric: &MetricState,
        windows: &StationWindows,
    ) {
        let checked = metric.last().and_then(|(at, last)| {
            let verdict = self.verdict(windows, state.active, at, last.value)?;
            Some((at, verdict))
        });
        state.unproven = checked.is_none();
        // The measurement calls for a transition, but there is no event: debounce or cooldown was
        // pending, or the definition was broken. The next check decides, including a repeat of the
        // same measurement by the first poll.
        let confirmed = checked.filter(|(_, verdict)| !verdict.wants_change);
        state.last_seen = state.last_seen.max(confirmed.map(|(at, _)| at));
    }

    /// State of the rule at the station `id` after a reload: `state` is the one from before it,
    /// under the definition `before`. What the publisher and the database have to learn goes to
    /// `changes`.
    fn carry_over(
        &self,
        before: &Self,
        mut state: RuleState,
        id: &StationId,
        station: &StationState,
        now: DateTime<Utc>,
        changes: &mut RuleChanges,
    ) -> RuleState {
        let metric = &station.metrics[self.metric.index()];
        let Some(rule) = self.compiled.as_ref().filter(|_| !self.suspended) else {
            // We will not see what happened during downtime: the wait does not count.
            state.reset_pending();
            return state;
        };
        if !rule.applies_to(id) {
            retire(changes, self, id, &state, now);
            return RuleState::default();
        }
        if before.compiled.as_ref().is_some_and(|b| !b.applies_to(id)) {
            // The station was added to the scope: for it the rule is new. After a restart the pair
            // may have a state from the time when the station was in the scope before; the publisher
            // knows about it, and both have to forget it.
            retire(changes, self, id, &state, now);
            return RuleState::starting(self, metric, now);
        }
        let same_condition = before.same_condition(self);
        if before.suspended && (same_condition || !state.active) {
            // The definition has been fixed. An active state under another condition is judged below.
            self.confirm_by_last(&mut state, metric, &station.windows);
        }
        if !same_condition {
            state.reset_pending();
            if before.window != self.window {
                // The previous value is over a window of a different length.
                state.last_value = None;
            }
            if state.active {
                let closed = self.recheck(id, &mut state, metric, &station.windows);
                changes.closed.extend(closed);
            }
        }
        state
    }
}

/// State of a rule at a station.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct RuleState {
    active: bool,
    /// A gap in the data has already reset this wait.
    gap_seen: bool,
    /// The pair has a state in `alerts/...`: there has been at least one transition.
    published: bool,
    /// The last measurement is inconclusive (an incomplete window): it does not confirm the state.
    unproven: bool,
    /// The condition of the rule was changed when nothing could be concluded: the first conclusive
    /// check compares the active state with the new condition ([`Slot::recheck`]). Lost on a
    /// restart.
    recheck: bool,
    /// `observed_at` of the last measurement checked: one that is not newer is ignored. An
    /// inconclusive measurement (an incomplete window) does not count as checked.
    last_seen: Option<DateTime<Utc>>,
    /// The last value checked (for a window rule, the aggregate): the `previous_value` of the next
    /// event.
    last_value: Option<f32>,
    /// Since which measurement the transition condition has held (debounce).
    pending_since: Option<DateTime<Utc>>,
    /// When the rule last ended (cooldown).
    last_ended_at: Option<DateTime<Utc>>,
    /// The staleness flag that the publisher already knows about ([`Freshness::stale_since`]).
    stale_since: Option<DateTime<Utc>>,
}

impl RuleState {
    /// State after the transition `event`.
    fn after(event: &Event) -> Self {
        // Cooldown applies only after a real end: a rule that was changed or enabled again starts
        // from scratch.
        let ended =
            event.transition == Transition::Ended && matches!(event.cause, Cause::Threshold(_));
        Self {
            active: event.transition == Transition::Started,
            published: event.cause != Cause::RuleDisabled,
            last_seen: Some(event.observed_at),
            last_ended_at: ended.then_some(event.observed_at),
            ..Self::default()
        }
    }

    /// A new rule `slot`: it counts from the next measurement of the metric. The previous one is
    /// already known, but not an aggregate over a window: it has never been computed for this rule.
    /// And not a value older than [`Windows::HORIZON`]: after such downtime there are measurements
    /// between it and the next one checked that catching up will bring later, so it was not the
    /// previous one.
    fn starting(slot: &Slot, metric: &MetricState, now: DateTime<Utc>) -> Self {
        let last = metric.last();
        let previous =
            last.filter(|(at, _)| slot.window.is_none() && *at >= now - Windows::HORIZON);
        Self {
            last_seen: last.map(|(at, _)| at),
            last_value: previous.map(|(_, m)| m.value),
            ..Self::default()
        }
    }

    /// The measurement at `at` matches the transition condition: whether the condition has already
    /// held for the whole `debounce`. `gap` is the time since the previous measurement checked,
    /// `cadence` is how often the metric arrives.
    fn debounce_is_over(
        &mut self,
        at: DateTime<Utc>,
        gap: Option<TimeDelta>,
        cadence: &Cadence,
        debounce: TimeDelta,
    ) -> bool {
        // A gap in the data resets the wait: two points on the edges of a hole confirm nothing. But
        // only once per series of matching measurements: a station that sends its reports in one
        // batch an hour would otherwise reset the wait every hour and never finish it. A gap before
        // the first matching measurement does not count: there is nothing to reset, and the allowed
        // reset will be needed for a hole inside the series.
        if self.pending_since.is_some()
            && !self.gap_seen
            && gap.is_some_and(|gap| gap > cadence.max_gap())
        {
            self.pending_since = None;
            self.gap_seen = true;
        }
        let since = *self.pending_since.get_or_insert(at);
        // Reports come no more often than the debounce lasts: a confirmation would have to wait for
        // the next one (an hour), so a single measurement decides.
        let sparse = cadence.interval().is_some_and(|i| i >= debounce);
        sparse || at - since >= debounce
    }

    fn is_cooling_down(&self, at: DateTime<Utc>, cooldown: TimeDelta) -> bool {
        self.last_ended_at
            .is_some_and(|ended| at - ended < cooldown)
    }

    fn reset_pending(&mut self) {
        self.pending_since = None;
        self.gap_seen = false;
    }
}

/// The last measurement of the metric at the station; its time is [`Cadence::last`].
#[derive(Debug, Clone, Copy)]
struct LastValue {
    value: f32,
    fetched_at: DateTime<Utc>,
    source: Source,
}

/// What is known about a metric at a station, whether there are rules on it or not: a new rule does
/// not need hours to learn how often the metric arrives.
#[derive(Debug, Clone, Copy, Default)]
struct MetricState {
    cadence: Cadence,
    last: Option<LastValue>,
}

impl MetricState {
    /// Takes a measurement into account. One that is not newer than the last is ignored.
    fn observe(&mut self, at: DateTime<Utc>, value: LastValue) {
        if self.cadence.last().is_none_or(|last| at > last) {
            self.cadence.observe(at);
            self.last = Some(value);
        }
    }

    fn last(&self) -> Option<(DateTime<Utc>, LastValue)> {
        self.cadence.last().zip(self.last)
    }

    /// Whether the measurement made at `at` is stale by `now`: allowed silence plus the usual delay
    /// of the source. If no measurements of the metric are known (they are gone from the database),
    /// there is no margin: the transition that the state is known from is older than the retention
    /// period.
    fn is_stale(&self, at: DateTime<Utc>, now: DateTime<Utc>) -> bool {
        let delay = self
            .last
            .map_or(TimeDelta::zero(), |last| last.source.max_delay());
        self.cadence.is_stale(at, now, delay)
    }
}

#[derive(Debug, Default)]
struct StationState {
    /// One per rule, in the order of `RuleEngine::slots`.
    rules: Vec<RuleState>,
    /// By `Metric::index`.
    metrics: [MetricState; Metric::COUNT],
    /// Always accumulated: a new window rule does not have to wait for the window to fill up.
    windows: StationWindows,
}

#[derive(Debug, Default)]
pub struct RuleEngine {
    slots: Vec<Slot>,
    /// Indices of the checked rules in `slots` by metric (`Metric::index`).
    by_metric: [Vec<usize>; Metric::COUNT],
    stations: HashMap<StationId, StationState>,
    /// Reusable buffer: the order of a batch's observations by time.
    order: Vec<usize>,
}

impl RuleEngine {
    /// An engine without history: all rules are inactive.
    pub fn new(rules: Vec<Rule>) -> Self {
        let mut engine = Self::default();
        engine.set_slots(rules.into_iter().map(Slot::new).collect());
        engine
    }

    /// The engine as it was when it stopped. To take the edits made since then into account, use
    /// [`RuleEngine::reload`].
    ///
    /// - `applied`: the definitions the rules were checked with (`Storage::applied_rules`);
    /// - `last_transitions`: the last transition of each (station, rule) pair from the database;
    /// - `recent`: the latest measurements of all metrics (oldest first within each (station,
    ///   metric) pair; at startup `weatherd/src/restore.rs` reads them): they tell how often the
    ///   metric arrives and what the last value was;
    /// - `windows`: all measurements over [`Windows::HORIZON`].
    pub fn restore(
        applied: Vec<Rule>,
        last_transitions: &[Event],
        recent: &[Measurement],
        windows: Windows,
    ) -> Self {
        let mut slots: Vec<Slot> = applied.into_iter().map(Slot::new).collect();
        let mut index: HashMap<RuleId, usize> = slots
            .iter()
            .enumerate()
            .map(|(i, slot)| (slot.id.clone(), i))
            .collect();
        for event in last_transitions {
            if !index.contains_key(&event.rule) {
                // The previous definition is unknown, but the rule did have transitions: `reload`
                // decides what to do with its state.
                index.insert(event.rule.clone(), slots.len());
                slots.push(Slot {
                    id: event.rule.clone(),
                    metric: event.metric,
                    window: event.window,
                    compiled: None,
                    suspended: true,
                });
            }
        }
        let mut engine = Self::default();
        engine.set_slots(slots);

        for (id, windows) in windows.into_stations() {
            if let Some(station) = engine.station(&id) {
                station.windows = windows;
            }
        }
        for m in recent {
            let Some(station) = engine.station(&m.station) else {
                continue;
            };
            station.metrics[m.metric.index()].observe(
                m.observed_at,
                LastValue {
                    value: m.value,
                    fetched_at: m.fetched_at,
                    source: m.source,
                },
            );
        }
        for event in last_transitions {
            let Some(&i) = index.get(&event.rule) else {
                continue;
            };
            let slots = &engine.slots;
            let Some(station) = station_of(&mut engine.stations, &event.station, slots.len())
            else {
                continue;
            };
            let metric = &mut station.metrics[event.metric.index()];
            let mut state = RuleState::after(event);
            if event.window.is_some() {
                slots[i].confirm_by_last(&mut state, metric, &station.windows);
            } else if let Some(t) = event.cause.trigger() {
                // The station's measurements are already gone from the database by retention, so
                // the last one known is the measurement of the transition itself. For a window rule
                // the event does not have it: `value` is an aggregate.
                metric.observe(
                    event.observed_at,
                    LastValue {
                        value: t.value,
                        fetched_at: t.fetched_at,
                        source: t.source,
                    },
                );
            }
            station.rules[i] = state;
        }
        engine
    }

    /// Replaces the set of rules, carrying the states over, and returns what has changed because of
    /// that. A repeat with the same set changes nothing.
    ///
    /// - The rule is not in the set or the station is out of its scope: the state is removed, an
    ///   active one is closed by an event (`rule_disabled`, the time is `now`).
    /// - The condition is different: an active state is checked against it by the last measurement
    ///   ([`Slot::recheck`]), the debounce wait starts over.
    /// - Other edits (debounce, cooldown) do not touch the state.
    /// - The definition is broken: the rule is not checked, the state stays as it was.
    ///
    /// "The condition is different" is decided here, by the engine's previous definition and not by
    /// the database: there `applied_definition` lags behind until the writer writes it.
    ///
    /// [`RuleChanges::closed`] has to be written to the database together with the rule definitions
    /// (`Storage::commit_rule_changes`).
    pub fn reload(&mut self, set: RuleSet, now: DateTime<Utc>) -> RuleChanges {
        let mut old = std::mem::take(&mut self.slots);
        let (slots, origins) = next_slots(&mut old, set);
        let removed: Vec<usize> = (0..old.len())
            .filter(|&i| !origins.contains(&Some(i)))
            .collect();

        let mut changes = RuleChanges::default();
        // In the order of stations: event ids ascend in an order that does not depend on the
        // HashMap.
        let mut stations: Vec<_> = std::mem::take(&mut self.stations).into_iter().collect();
        stations.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        for (id, station) in &mut stations {
            let previous = std::mem::take(&mut station.rules);
            for &i in &removed {
                retire(&mut changes, &old[i], id, &previous[i], now);
            }
            station.rules = slots
                .iter()
                .zip(&origins)
                .map(|(slot, origin)| match *origin {
                    Some(i) => {
                        slot.carry_over(&old[i], previous[i], id, station, now, &mut changes)
                    }
                    None => {
                        let metric = &station.metrics[slot.metric.index()];
                        RuleState::starting(slot, metric, now)
                    }
                })
                .collect();
        }
        self.stations = stations.into_iter().collect();
        self.set_slots(slots);
        changes.freshness = self.refresh(now);
        changes
    }

    /// Which `alerts/...` states have stopped being confirmed by fresh measurements since the last
    /// call, or are confirmed again. A station that went silent sends no measurements, so this has
    /// to be called by a timer too; `now` is the service clock.
    pub fn refresh(&mut self, now: DateTime<Utc>) -> Vec<Freshness> {
        let mut changes = Vec::new();
        for (id, station) in &mut self.stations {
            for (slot, state) in self.slots.iter().zip(&mut station.rules) {
                if !state.published {
                    continue;
                }
                let metric = &station.metrics[slot.metric.index()];
                let checked_at = if state.unproven {
                    // Measurements arrive but are inconclusive: the age is that of the last check.
                    state.last_seen
                } else {
                    metric.cadence.last()
                };
                let stale_since = checked_at.filter(|&at| metric.is_stale(at, now));
                if state.stale_since != stale_since {
                    state.stale_since = stale_since;
                    changes.push(Freshness {
                        station: id.clone(),
                        rule: slot.id.clone(),
                        stale_since,
                    });
                }
            }
        }
        changes
    }

    /// Checks a batch and returns the transition events in the order of creation. Observations are
    /// checked by ascending `observed_at` (the batch is shared, so indices are sorted).
    ///
    /// Out-of-order past ([`Origin::History`]) only fills the windows. "Not newer than the last one
    /// checked" does not protect from such measurements: a pair for which nothing has been decided
    /// yet has none checked, and a transition from the past would come after newer ones, while the
    /// next one would have a wrong time.
    ///
    /// [`Origin::History`]: ventus_core::Origin::History
    pub fn evaluate(&mut self, batch: &Batch) -> Vec<Event> {
        let mut events = Vec::new();
        let check = batch.origin.in_order();
        let observations = &batch.observations;
        let mut order = std::mem::take(&mut self.order);
        order.clear();
        order.extend(0..observations.len());
        // At equal times the order of the batch is kept (the index is the second key). An unstable
        // sort does not allocate, while a stable one would allocate a buffer on large batches (the
        // first poll after a restart has thousands of observations).
        order.sort_unstable_by_key(|&i| (observations[i].observed_at, i));
        for &i in &order {
            self.observe(&observations[i], check, &mut events);
        }
        self.order = order;
        events
    }

    /// `check`: whether to check the rules (otherwise the measurement is only stored).
    fn observe(&mut self, obs: &Observation, check: bool, events: &mut Vec<Event>) {
        let Self {
            slots,
            by_metric,
            stations,
            ..
        } = self;
        let Some(station) = station_of(stations, &obs.station, slots.len()) else {
            return;
        };
        for metric in Metric::ALL {
            // A report without the metric is not a measurement for the rule (it does not reset the
            // wait).
            let Some(value) = metric.get(&obs.metrics).filter(|v| v.is_finite()) else {
                continue;
            };
            station.windows.insert(metric, obs.observed_at, value);
            let seen = &mut station.metrics[metric.index()];
            let rules = if check {
                by_metric[metric.index()].as_slice()
            } else {
                &[]
            };
            for &index in rules {
                let slot = &slots[index];
                let Some(rule) = &slot.compiled else {
                    continue;
                };
                if !rule.applies_to(&obs.station) {
                    continue;
                }
                let state = &mut station.rules[index];
                let event = slot.step(state, &seen.cadence, &station.windows, obs, value);
                events.extend(event);
            }
            seen.observe(
                obs.observed_at,
                LastValue {
                    value,
                    fetched_at: obs.fetched_at,
                    source: obs.source,
                },
            );
        }
    }

    /// Sets the rules and rebuilds the index by metric. The caller itself brings station states
    /// (`StationState::rules`) to the same indices.
    fn set_slots(&mut self, slots: Vec<Slot>) {
        for indices in &mut self.by_metric {
            indices.clear();
        }
        for (i, slot) in slots.iter().enumerate() {
            if !slot.suspended {
                self.by_metric[slot.metric.index()].push(i);
            }
        }
        self.slots = slots;
    }

    fn station(&mut self, id: &StationId) -> Option<&mut StationState> {
        station_of(&mut self.stations, id, self.slots.len())
    }
}

/// Slots of the new set and, for each, the index in `old` of the same rule, whose states it takes
/// over (`None`: there was no such rule before). Definitions of suspended rules move over from
/// `old`.
///
/// A different metric, aggregate or direction makes a different rule: its states are not carried
/// over. The database does not let them be changed for a rule that has been checked, but it does
/// not learn about the check at once, only when the writer writes `applied_definition`.
fn next_slots(old: &mut [Slot], set: RuleSet) -> (Vec<Slot>, Vec<Option<usize>>) {
    let mut slots = Vec::with_capacity(set.rules.len() + set.broken.len());
    let mut origins = Vec::with_capacity(slots.capacity());
    for rule in set.rules {
        let slot = Slot::new(rule);
        origins.push(old.iter().position(|s| s.same_rule(&slot)));
        slots.push(slot);
    }
    for BrokenRule { id, error } in set.broken {
        tracing::error!(rule = %id, error, "invalid rule definition, rule is not evaluated");
        // The rule has never been checked: there are no states and nothing to keep.
        let Some(index) = old.iter().position(|s| s.id == id) else {
            continue;
        };
        slots.push(Slot {
            id,
            metric: old[index].metric,
            window: old[index].window,
            compiled: old[index].compiled.take(),
            suspended: true,
        });
        origins.push(Some(index));
    }
    (slots, origins)
}

/// The rule is no longer checked at the station: an active state is closed by an event,
/// `alerts/...` is cleared.
fn retire(
    changes: &mut RuleChanges,
    slot: &Slot,
    station: &StationId,
    state: &RuleState,
    now: DateTime<Utc>,
) {
    if state.active {
        changes.closed.push(new_event(
            slot,
            station,
            Transition::Ended,
            // No earlier than the last measurement, including that of `started` itself.
            state.last_seen.map_or(now, |seen| now.max(seen)),
            Cause::RuleDisabled,
        ));
    }
    if state.published {
        changes.retired.push((station.clone(), slot.id.clone()));
    }
}

/// State of a station; created on first access (the only allocation). Two lookups instead of one
/// `entry()`: this way the id is cloned only for a new station. `None` never happens: the station
/// has just been inserted.
fn station_of<'a>(
    stations: &'a mut HashMap<StationId, StationState>,
    id: &StationId,
    rules: usize,
) -> Option<&'a mut StationState> {
    if !stations.contains_key(id) {
        stations.insert(
            id.clone(),
            StationState {
                rules: vec![RuleState::default(); rules],
                ..StationState::default()
            },
        );
    }
    stations.get_mut(id)
}

/// The only place where an event and its id are created.
fn new_event(
    slot: &Slot,
    station: &StationId,
    transition: Transition,
    observed_at: DateTime<Utc>,
    cause: Cause,
) -> Event {
    Event {
        id: Uuid::now_v7(),
        rule: slot.id.clone(),
        station: station.clone(),
        transition,
        observed_at,
        metric: slot.metric,
        window: slot.window,
        cause,
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use ventus_core::{Direction, Metrics, RuleSpec, Source, WindowAggregate, WindowSpec};

    use super::*;

    fn at(minute: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 11, 6, 0, 0)
            .single()
            .expect("valid time")
            + TimeDelta::minutes(minute)
    }

    fn threshold(metric: Metric, direction: Direction, t: f32, h: f32) -> ThresholdSpec {
        ThresholdSpec {
            metric,
            direction,
            threshold: t,
            hysteresis: h,
            debounce_secs: 0,
            cooldown_secs: 0,
            stations: None,
        }
    }

    fn rule(id: &str, spec: ThresholdSpec) -> Rule {
        Rule {
            id: RuleId::new(id).expect("valid rule id"),
            spec: RuleSpec::Threshold(spec),
        }
    }

    /// Frost: below 0 °C, ends at 0.5 °C.
    fn frost() -> ThresholdSpec {
        threshold(Metric::Temperature, Direction::Below, 0.0, 0.5)
    }

    /// Frost that has to hold for `debounce_secs`.
    fn frost_debounced(debounce_secs: u32) -> ThresholdSpec {
        ThresholdSpec {
            debounce_secs,
            ..frost()
        }
    }

    /// Frost that does not start again for `cooldown_secs` after its end.
    fn frost_with_cooldown(cooldown_secs: u32) -> ThresholdSpec {
        ThresholdSpec {
            cooldown_secs,
            ..frost()
        }
    }

    /// Frost with a single station in its scope.
    fn frost_only_at(station: &str) -> ThresholdSpec {
        ThresholdSpec {
            stations: Some(vec![StationId::new("msc", station)]),
            ..frost()
        }
    }

    fn engine(spec: ThresholdSpec) -> RuleEngine {
        RuleEngine::new(vec![rule("frost", spec)])
    }

    fn obs_at(station: &str, minute: i64, metrics: Metrics) -> Observation {
        Observation {
            station: StationId::new("msc", station),
            source: Source::MscSwob,
            observed_at: at(minute),
            fetched_at: at(minute) + TimeDelta::seconds(30),
            metrics,
        }
    }

    fn temp(minute: i64, t: f32) -> Observation {
        obs_at(
            "a",
            minute,
            Metrics {
                temperature: Some(t),
                ..Metrics::default()
            },
        )
    }

    fn wind(minute: i64, v: f32) -> Observation {
        obs_at(
            "a",
            minute,
            Metrics {
                wind_speed: Some(v),
                ..Metrics::default()
            },
        )
    }

    fn batch(observations: Vec<Observation>) -> Batch {
        Batch {
            observations,
            ..Batch::new(Source::MscSwob)
        }
    }

    /// Runs the measurements one by one (each is a batch of its own) and returns all events.
    fn run(engine: &mut RuleEngine, observations: Vec<Observation>) -> Vec<Event> {
        observations
            .into_iter()
            .flat_map(|o| engine.evaluate(&batch(vec![o])))
            .collect()
    }

    /// (minute, transition, threshold) of the events, for comparison.
    fn summary(events: &[Event]) -> Vec<(DateTime<Utc>, Transition, f32)> {
        events
            .iter()
            .map(|e| (e.observed_at, e.transition, trigger(e).threshold))
            .collect()
    }

    fn trigger(event: &Event) -> &Trigger {
        event.cause.trigger().expect("event has a measurement")
    }

    #[test]
    fn below_starts_strictly_under_threshold_and_ends_at_threshold_plus_hysteresis() {
        let mut e = engine(frost());
        let events = run(
            &mut e,
            vec![
                temp(0, 0.0),  // exactly at the threshold is not below
                temp(1, -0.1), // started, threshold 0
                temp(2, 0.0),  // hysteresis band [0, 0.5): no events
                temp(3, 0.4),
                temp(4, 0.5), // ended, threshold 0.5
                temp(5, 0.6),
            ],
        );
        assert_eq!(
            summary(&events),
            [
                (at(1), Transition::Started, 0.0),
                (at(4), Transition::Ended, 0.5)
            ]
        );
        let started = &events[0];
        assert_eq!(trigger(started).value, -0.1);
        assert_eq!(trigger(started).previous_value, Some(0.0));
        assert_eq!(started.rule.as_str(), "frost");
        assert_eq!(started.station.as_str(), "msc-a");
        assert_eq!(started.metric, Metric::Temperature);
        assert_eq!(trigger(started).fetched_at, at(1) + TimeDelta::seconds(30));
        assert_eq!(trigger(started).source, Source::MscSwob);
        assert_eq!(trigger(&events[1]).previous_value, Some(0.4));
        assert!(events[0].id < events[1].id, "ids follow creation order");
    }

    #[test]
    fn above_is_mirrored() {
        let mut e = RuleEngine::new(vec![rule(
            "strong_wind",
            threshold(Metric::WindSpeed, Direction::Above, 15.0, 2.0),
        )]);
        let events = run(
            &mut e,
            vec![wind(0, 15.0), wind(1, 15.1), wind(2, 13.1), wind(3, 13.0)],
        );
        assert_eq!(
            summary(&events),
            [
                (at(1), Transition::Started, 15.0),
                (at(3), Transition::Ended, 13.0)
            ]
        );
    }

    #[test]
    fn debounce_needs_the_condition_to_hold_for_the_whole_period() {
        let mut e = engine(frost_debounced(300));
        // 4 minutes are not enough; exactly 5 minutes from the first match give a transition, with
        // the value of the confirming measurement.
        let events = run(&mut e, vec![temp(0, -1.0), temp(4, -2.0), temp(5, -3.0)]);
        assert_eq!(summary(&events), [(at(5), Transition::Started, 0.0)]);
        assert_eq!(trigger(&events[0]).value, -3.0);

        // A measurement that does not match resets the wait.
        let mut e = engine(frost_debounced(300));
        let events = run(
            &mut e,
            vec![
                temp(0, -1.0),
                temp(2, 0.2), // not below the threshold: reset
                temp(3, -1.0),
                temp(7, -1.0),
                temp(8, -1.0),
            ],
        );
        assert_eq!(summary(&events), [(at(8), Transition::Started, 0.0)]);

        // A report without temperature is not a measurement: the wait is not reset.
        let mut e = engine(frost_debounced(300));
        let events = run(
            &mut e,
            vec![
                temp(0, -1.0),
                obs_at("a", 2, Metrics::default()),
                temp(5, -1.0),
            ],
        );
        assert_eq!(summary(&events), [(at(5), Transition::Started, 0.0)]);
    }

    #[test]
    fn debounce_applies_to_ending_too() {
        let mut e = engine(frost_debounced(120));
        let events = run(
            &mut e,
            vec![
                temp(0, -1.0),
                temp(2, -1.0), // started
                temp(3, 1.0),
                temp(4, 0.1), // hysteresis band: the end condition does not hold, reset
                temp(5, 1.0),
                temp(6, 1.0),
                temp(7, 1.0), // 2 minutes since minute 5: ended
            ],
        );
        assert_eq!(
            summary(&events),
            [
                (at(2), Transition::Started, 0.0),
                (at(7), Transition::Ended, 0.5)
            ]
        );
    }

    #[test]
    fn cooldown_suppresses_restart_until_it_passes() {
        let mut e = engine(frost_with_cooldown(1800));
        let events = run(
            &mut e,
            vec![
                temp(0, -1.0), // started
                temp(1, 1.0),  // ended
                temp(10, -1.0),
                temp(30, -1.0), // 29 minutes after ended: not yet
                temp(31, -1.0), // exactly 30 minutes: allowed
            ],
        );
        assert_eq!(
            summary(&events),
            [
                (at(0), Transition::Started, 0.0),
                (at(1), Transition::Ended, 0.5),
                (at(31), Transition::Started, 0.0)
            ]
        );
    }

    #[test]
    fn debounce_keeps_accumulating_during_cooldown() {
        let spec = ThresholdSpec {
            debounce_secs: 300,
            cooldown_secs: 1800,
            ..frost()
        };
        let cold_from_20 = |warm_at: Option<i64>| {
            let mut observations = vec![
                temp(0, -1.0),
                temp(5, -1.0), // started
                temp(6, 1.0),
                temp(11, 1.0), // ended: cooldown until minute 41
            ];
            observations.extend((20..=50).map(|m| {
                if Some(m) == warm_at {
                    temp(m, 1.0)
                } else {
                    temp(m, -1.0)
                }
            }));
            observations
        };

        // Cold since minute 20: the debounce was already satisfied during the cooldown, so started
        // comes exactly at minute 41 and not 5 minutes after it.
        let mut e = engine(spec.clone());
        let events = run(&mut e, cold_from_20(None));
        assert_eq!(
            summary(&events),
            [
                (at(5), Transition::Started, 0.0),
                (at(11), Transition::Ended, 0.5),
                (at(41), Transition::Started, 0.0)
            ]
        );

        // A warm measurement at minute 38 resets the wait: 5 more minutes are needed from minute
        // 39.
        let mut e = engine(spec);
        let events = run(&mut e, cold_from_20(Some(38)));
        assert_eq!(events.last().map(|e| e.observed_at), Some(at(44)));
    }

    #[test]
    fn cooldown_does_not_delay_ending() {
        let mut e = engine(frost_with_cooldown(1800));
        let events = run(&mut e, vec![temp(0, -1.0), temp(1, 1.0)]);
        assert_eq!(events.len(), 2, "cooldown only limits restarts");
    }

    #[test]
    fn stale_and_repeated_measurements_are_ignored() {
        let mut e = engine(frost());
        let events = run(
            &mut e,
            vec![
                temp(5, 1.0),
                temp(3, -1.0), // older than the one checked
                temp(5, -1.0), // the same time
            ],
        );
        assert!(events.is_empty(), "{events:?}");
    }

    #[test]
    fn batch_is_evaluated_in_time_order() {
        let mut e = engine(frost());
        let events = e.evaluate(&batch(vec![temp(2, -1.0), temp(1, 1.0)]));
        assert_eq!(summary(&events), [(at(2), Transition::Started, 0.0)]);
        // Minute 1 was checked before minute 2, so it is the previous value.
        assert_eq!(trigger(&events[0]).previous_value, Some(1.0));
    }

    #[test]
    fn rule_applies_only_to_its_stations() {
        let mut e = engine(frost_only_at("a"));
        let cold = |station| Observation {
            station: StationId::new("msc", station),
            ..temp(0, -1.0)
        };
        assert!(e.evaluate(&batch(vec![cold("b")])).is_empty());
        assert_eq!(e.evaluate(&batch(vec![cold("a")])).len(), 1);
    }

    #[test]
    fn one_observation_can_trigger_several_rules_in_rule_order() {
        let mut e = RuleEngine::new(vec![
            rule("frost", frost()),
            rule(
                "strong_wind",
                threshold(Metric::WindSpeed, Direction::Above, 15.0, 2.0),
            ),
        ]);
        let events = e.evaluate(&batch(vec![obs_at(
            "a",
            0,
            Metrics {
                temperature: Some(-1.0),
                wind_speed: Some(20.0),
                ..Metrics::default()
            },
        )]));
        let rules: Vec<&str> = events.iter().map(|e| e.rule.as_str()).collect();
        assert_eq!(rules, ["frost", "strong_wind"]);
        assert!(events[0].id < events[1].id);
    }

    /// Temperature measurements of station `a` at these minutes.
    fn temps(values: impl IntoIterator<Item = (i64, f32)>) -> Vec<Observation> {
        values.into_iter().map(|(m, t)| temp(m, t)).collect()
    }

    /// Wind above 15 m/s, confirmation 2 minutes.
    fn strong_wind() -> ThresholdSpec {
        ThresholdSpec {
            debounce_secs: 120,
            ..threshold(Metric::WindSpeed, Direction::Above, 15.0, 2.0)
        }
    }

    #[test]
    fn two_measurements_around_a_gap_confirm_nothing() {
        let mut e = engine(strong_wind());
        // A one-minute station: a gust, three hours without wind data, a gust again.
        let mut observations: Vec<Observation> = (0..5).map(|m| wind(m, 5.0)).collect();
        observations.extend([wind(5, 16.0), wind(185, 16.0), wind(186, 16.0)]);
        assert!(run(&mut e, observations).is_empty());
        // The wait started over at minute 185.
        let events = run(&mut e, vec![wind(187, 16.0)]);
        assert_eq!(summary(&events), [(at(187), Transition::Started, 15.0)]);
    }

    #[test]
    fn a_gap_before_the_series_does_not_spend_its_reset() {
        // A one-minute station: calm, an hour without wind data, a gust, another hour without data,
        // a gust. The hole before the first gust has nothing to reset; the hole between the gusts
        // resets.
        let mut observations: Vec<Observation> = (0..5).map(|m| wind(m, 5.0)).collect();
        observations.extend([wind(60, 16.0), wind(120, 16.0)]);
        let mut e = engine(strong_wind());
        assert!(run(&mut e, observations).is_empty());
        let events = run(&mut e, vec![wind(121, 16.0), wind(122, 16.0)]);
        assert_eq!(summary(&events), [(at(122), Transition::Started, 15.0)]);
    }

    #[test]
    fn gap_boundary_is_ten_minutes_for_a_minute_station() {
        for (gap, starts) in [(10, true), (11, false)] {
            let mut e = engine(strong_wind());
            let mut observations: Vec<Observation> = (0..5).map(|m| wind(m, 5.0)).collect();
            observations.extend([wind(5, 16.0), wind(5 + gap, 16.0)]);
            let events = run(&mut e, observations);
            assert_eq!(events.len(), usize::from(starts), "gap of {gap} min");
        }
    }

    /// Reports at these minutes of every hour, `hours` hours in a row, with the same temperature.
    fn hourly_bursts(minutes: &[i64], hours: std::ops::Range<i64>, t: f32) -> Vec<Observation> {
        hours
            .flat_map(|h| minutes.iter().map(move |m| temp(h * 60 + m, t)))
            .collect()
    }

    #[test]
    fn bursts_of_reports_cannot_postpone_a_transition_forever() {
        // Reports in one batch an hour: the median gap is minutes, and every hour there is a "gap".
        for minutes in [&[57, 59, 60][..], &[0, 1, 2, 3, 4][..]] {
            let mut e = engine(frost_debounced(300));
            let mut observations = hourly_bursts(minutes, 0..5, 5.0);
            observations.extend(hourly_bursts(minutes, 5..10, -5.0));
            observations.extend(hourly_bursts(minutes, 10..15, 5.0));
            let events = run(&mut e, observations);
            let transitions: Vec<Transition> = events.iter().map(|e| e.transition).collect();
            assert_eq!(
                transitions,
                [Transition::Started, Transition::Ended],
                "reports at {minutes:?}"
            );
            // Cold from hour 5, warm from hour 10: the lag is slightly over two hours at most.
            assert!(events[0].observed_at <= at(5 * 60 + minutes[0] + 120));
            assert!(events[1].observed_at <= at(10 * 60 + minutes[0] + 120));
        }
    }

    #[test]
    fn hourly_station_does_not_wait_for_the_next_report() {
        let mut e = engine(frost_debounced(300));
        let events = run(
            &mut e,
            temps([
                (0, 3.0),
                (60, 2.0),
                (120, 1.0),
                (180, 0.5),
                // The interval is known: an hour. A confirmation would come only in an hour.
                (240, -1.0),
                (300, -2.0),
                (360, 1.0), // the end is immediate too
            ]),
        );
        assert_eq!(
            summary(&events),
            [
                (at(240), Transition::Started, 0.0),
                (at(360), Transition::Ended, 0.5)
            ]
        );
    }

    #[test]
    fn unknown_interval_needs_confirmation() {
        let mut e = engine(frost_debounced(300));
        // The first reports of a station: whether it is hourly or one-minute is unknown yet.
        let events = run(&mut e, temps([(0, -1.0), (60, -1.0)]));
        assert_eq!(summary(&events), [(at(60), Transition::Started, 0.0)]);
    }

    #[test]
    fn interval_equal_to_debounce_is_enough() {
        for (debounce_secs, starts) in [(300, true), (301, false)] {
            let mut e = engine(frost_debounced(debounce_secs));
            let events = run(
                &mut e,
                temps([(0, 1.0), (5, 1.0), (10, 1.0), (15, 1.0), (20, -1.0)]),
            );
            assert_eq!(
                events.len(),
                usize::from(starts),
                "debounce {debounce_secs} s"
            );
        }
    }

    fn transition(station: &str, rule: &str, transition: Transition, minute: i64) -> Event {
        Event {
            id: Uuid::now_v7(),
            rule: RuleId::new(rule).expect("valid rule id"),
            station: StationId::new("msc", station),
            transition,
            observed_at: at(minute),
            metric: Metric::Temperature,
            window: None,
            cause: Cause::Threshold(Trigger {
                value: -0.4,
                previous_value: None,
                threshold: 0.0,
                fetched_at: at(minute),
                source: Source::MscSwob,
            }),
        }
    }

    /// A temperature measurement at station `a` from the database.
    fn measured(minute: i64, value: f32) -> Measurement {
        Measurement {
            station: StationId::new("msc", "a"),
            metric: Metric::Temperature,
            observed_at: at(minute),
            fetched_at: at(minute),
            source: Source::MscSwob,
            value,
        }
    }

    fn set(rules: Vec<Rule>) -> RuleSet {
        RuleSet {
            rules,
            ..RuleSet::default()
        }
    }

    /// The definition of the rule in the database is broken.
    fn broken(id: &str) -> RuleSet {
        RuleSet {
            broken: vec![BrokenRule {
                id: RuleId::new(id).expect("valid rule id"),
                error: "typo".into(),
            }],
            ..RuleSet::default()
        }
    }

    /// Time of the service start (or of a rule edit) in the tests.
    const NOW: i64 = 100;

    /// A restart: stopped with the rules `before`, starting with `after`.
    fn restart(
        before: Vec<Rule>,
        after: RuleSet,
        last_transitions: &[Event],
        recent: &[Measurement],
    ) -> (RuleEngine, RuleChanges) {
        let mut engine = RuleEngine::restore(before, last_transitions, recent, Windows::default());
        let changes = engine.reload(after, at(NOW));
        (engine, changes)
    }

    /// A restart without rule edits.
    fn restart_unchanged(
        rules: Vec<Rule>,
        last_transitions: &[Event],
        recent: &[Measurement],
    ) -> (RuleEngine, RuleChanges) {
        restart(rules.clone(), set(rules), last_transitions, recent)
    }

    /// A restart before which the `frost` rule was changed from the usual one to `spec`.
    fn restart_changed(
        spec: ThresholdSpec,
        last_transitions: &[Event],
        recent: &[Measurement],
    ) -> (RuleEngine, RuleChanges) {
        let before = vec![rule("frost", frost())];
        restart(
            before,
            set(vec![rule("frost", spec)]),
            last_transitions,
            recent,
        )
    }

    #[test]
    fn active_state_is_restored_from_last_transition() {
        let started = transition("a", "frost", Transition::Started, 10);
        let (mut e, changes) = restart_unchanged(vec![rule("frost", frost())], &[started], &[]);
        assert!(changes.is_empty(), "{changes:?}");
        let events = run(
            &mut e,
            vec![
                temp(5, 5.0),   // before the transition: already counted, ignored
                temp(10, 5.0),  // the same time as the transition: also ignored
                temp(11, -1.0), // frost is already on: no second started
                temp(12, 1.0),  // ended
            ],
        );
        assert_eq!(summary(&events), [(at(12), Transition::Ended, 0.5)]);
        assert_eq!(trigger(&events[0]).previous_value, Some(-1.0));
    }

    #[test]
    fn restored_end_keeps_cooldown_but_not_previous_value() {
        let spec = frost_with_cooldown(1800);
        let ended = transition("a", "frost", Transition::Ended, 10);
        let last = [ended];
        let (mut e, _) = restart_unchanged(vec![rule("frost", spec)], &last, &[]);
        let events = run(&mut e, vec![temp(20, -1.0), temp(40, -1.0)]);
        assert_eq!(summary(&events), [(at(40), Transition::Started, 0.0)]);
        // The value of the transition may be many days old: the previous one is unknown.
        let (mut e, _) = restart_unchanged(vec![rule("frost", frost())], &last, &[]);
        let events = run(&mut e, vec![temp(11, -1.0)]);
        assert_eq!(trigger(&events[0]).previous_value, None);
    }

    #[test]
    fn interval_is_restored_from_recent_measurements() {
        let spec = frost_debounced(300);
        let recent: Vec<Measurement> = (0..4).map(|h| measured(h * 60 - 180, 2.0)).collect();
        let (mut e, _) = restart_unchanged(vec![rule("frost", spec)], &[], &recent);
        // An hourly station: the very first cold measurement after a restart gives started.
        let events = run(&mut e, vec![temp(60, -1.0)]);
        assert_eq!(summary(&events), [(at(60), Transition::Started, 0.0)]);
    }

    #[test]
    fn changed_rule_stays_active_if_last_measurement_fits() {
        let started = transition("a", "frost", Transition::Started, 10);
        // The hysteresis was changed during frost: the weather is the same, there must be no
        // events.
        let spec = ThresholdSpec {
            hysteresis: 1.0,
            ..frost()
        };
        let recent = [measured(9, 3.0), measured(50, -5.0)];
        let (mut e, changes) = restart_changed(spec, &[started], &recent);
        assert!(changes.is_empty(), "{changes:?}");
        // From here on the new condition applies: exit at 1 °C, not at 0.5.
        let events = run(&mut e, vec![temp(51, 0.7), temp(52, 1.0)]);
        assert_eq!(summary(&events), [(at(52), Transition::Ended, 1.0)]);
    }

    #[test]
    fn repeated_poll_window_does_not_overrule_the_recheck() {
        // Threshold 0 → −10; the last measurement is −11 °C, so the state stays. The first poll
        // brings the last 12 minutes again, including warmer ones: they no longer decide.
        let started = transition("a", "frost", Transition::Started, 10);
        let colder = ThresholdSpec {
            threshold: -10.0,
            ..frost()
        };
        let recent = [measured(50, -9.0), measured(60, -11.0)];
        let (mut e, changes) = restart_changed(colder, &[started], &recent);
        assert!(changes.closed.is_empty());
        let window = temps([(50, -9.0), (55, -9.0), (60, -11.0), (61, -11.0)]);
        assert!(run(&mut e, window).is_empty());
        // A new warm measurement does end the rule; the previous value is known.
        let events = run(&mut e, temps([(62, -9.0)]));
        assert_eq!(summary(&events), [(at(62), Transition::Ended, -9.5)]);
        assert_eq!(trigger(&events[0]).previous_value, Some(-11.0));
    }

    #[test]
    fn changed_rule_is_closed_if_last_measurement_does_not_fit() {
        let started = transition("a", "frost", Transition::Started, 10);
        let colder = ThresholdSpec {
            threshold: -10.0,
            cooldown_secs: 1800,
            ..frost()
        };
        let started = [started];
        let (mut e, changes) = restart_changed(colder.clone(), &started, &[measured(50, -5.0)]);
        assert!(changes.retired.is_empty(), "the pair still has a state");
        let [closed] = changes.closed.as_slice() else {
            panic!("one event expected: {:?}", changes.closed);
        };
        assert_eq!(closed.transition, Transition::Ended);
        assert_eq!(closed.cause.reason(), "rule_changed");
        assert_eq!(closed.observed_at, at(50));
        assert_eq!(trigger(closed).value, -5.0);
        assert_eq!(trigger(closed).threshold, -10.0);
        assert!(closed.id > started[0].id);

        // Counting from scratch: after such a closing there is no cooldown.
        let events = run(&mut e, vec![temp(51, -11.0)]);
        assert_eq!(summary(&events), [(at(51), Transition::Started, -10.0)]);

        // A restart after the closing: it is not closed twice, and there is still no cooldown.
        let last = std::slice::from_ref(closed);
        let (mut e, changes) = restart_unchanged(vec![rule("frost", colder)], last, &[]);
        assert!(changes.closed.is_empty());
        assert_eq!(run(&mut e, vec![temp(51, -11.0)]).len(), 1);
    }

    #[test]
    fn changed_rule_in_hysteresis_band_is_closed() {
        // 0.2 °C: the old rule is still active, the new one would not have started from scratch.
        let started = transition("a", "frost", Transition::Started, 10);
        let (last, recent) = ([started], [measured(50, 0.2)]);
        let wider = ThresholdSpec {
            hysteresis: 1.0,
            ..frost()
        };
        let (_, changes) = restart_changed(wider, &last, &recent);
        assert_eq!(changes.closed.len(), 1);
        // Without a change of the rule the same measurement closes nothing.
        let (_, changes) = restart_unchanged(vec![rule("frost", frost())], &last, &recent);
        assert!(changes.closed.is_empty());
        // The previous definition is unknown (the format has changed): checked as a changed one.
        let after = set(vec![rule("frost", frost())]);
        let (_, changes) = restart(Vec::new(), after, &last, &recent);
        assert_eq!(changes.closed.len(), 1);
    }

    #[test]
    fn changed_rule_without_recent_data_is_judged_by_its_own_transition() {
        // The station has been silent for long: the last one known is the measurement of started
        // itself (−0.4 °C).
        let last = [transition("a", "frost", Transition::Started, 10)];
        for (threshold, closed_at) in [(-0.2, None), (-1.0, Some(at(10)))] {
            let colder = ThresholdSpec {
                threshold,
                ..frost()
            };
            let (_, changes) = restart_changed(colder, &last, &[]);
            let closed = changes.closed.first().map(|e| e.observed_at);
            assert_eq!(closed, closed_at, "threshold {threshold}");
        }
    }

    #[test]
    fn disabled_rule_and_removed_station_are_closed_and_retired() {
        let only_a = frost_only_at("a");
        let last = [
            transition("a", "frost", Transition::Started, 10),
            transition("a", "gone", Transition::Started, 10), // the rule was disabled
            transition("b", "frost", Transition::Started, NOW + 5), // the station was removed
            transition("b", "gone", Transition::Ended, 10),   // already ended anyway
        ];
        // `gone` with a known previous definition and without one: closed in the same way.
        for before in [
            vec![rule("frost", frost()), rule("gone", frost())],
            vec![rule("frost", frost())],
        ] {
            let after = set(vec![rule("frost", only_a.clone())]);
            let (_, changes) = restart(before, after, &last, &[]);
            let closed: Vec<(&str, &str, DateTime<Utc>)> = changes
                .closed
                .iter()
                .map(|e| (e.station.as_str(), e.rule.as_str(), e.observed_at))
                .collect();
            // The closing time is the start time, but no earlier than started itself.
            assert_eq!(
                closed,
                [("msc-a", "gone", at(NOW)), ("msc-b", "frost", at(NOW + 5))]
            );
            assert!(changes.closed.iter().all(|e| {
                e.transition == Transition::Ended
                    && e.cause == Cause::RuleDisabled
                    && e.metric == Metric::Temperature
            }));
            assert_eq!(
                pairs(&changes.retired),
                [("msc-a", "gone"), ("msc-b", "gone"), ("msc-b", "frost")]
            );
        }
    }

    fn pairs(keys: &[(StationId, RuleId)]) -> Vec<(&str, &str)> {
        keys.iter().map(|(s, r)| (s.as_str(), r.as_str())).collect()
    }

    #[test]
    fn rule_enabled_again_starts_from_scratch() {
        let closed = Event {
            cause: Cause::RuleDisabled,
            ..transition("a", "frost", Transition::Ended, 10)
        };
        let spec = frost_with_cooldown(1800);
        let (mut e, changes) = restart_unchanged(vec![rule("frost", spec)], &[closed], &[]);
        assert!(changes.is_empty(), "{changes:?}");
        let events = run(&mut e, vec![temp(11, -1.0)]);
        assert_eq!(summary(&events), [(at(11), Transition::Started, 0.0)]);
    }

    #[test]
    fn broken_rule_keeps_its_state_until_it_is_fixed() {
        // The typo appeared while weatherd was not running: with the previous definition known and
        // unknown.
        for before in [vec![rule("frost", frost())], Vec::new()] {
            let last = [transition("a", "frost", Transition::Started, 10)];
            let recent = [measured(50, -5.0)];
            let (mut e, changes) = restart(before, broken("frost"), &last, &recent);
            assert!(changes.is_empty(), "{changes:?}");
            // While the definition is broken, the rule is not checked.
            assert!(run(&mut e, vec![temp(60, 5.0), temp(61, -5.0)]).is_empty());

            // Fixed on the fly: the frost is still on, there is no second started.
            let changes = e.reload(set(vec![rule("frost", frost())]), at(NOW));
            assert!(changes.is_empty(), "{changes:?}");
            let events = run(&mut e, vec![temp(62, -5.0), temp(63, 1.0)]);
            assert_eq!(summary(&events), [(at(63), Transition::Ended, 0.5)]);
        }
    }

    /// Measurements that came while the definition was broken are not judged after the fix either:
    /// a late one would give a transition that newer ones have already refuted.
    #[test]
    fn fixed_rule_is_not_judged_by_late_measurements() {
        let warmer = ThresholdSpec {
            threshold: 1.0,
            ..frost()
        };
        for fixed in [frost(), warmer] {
            // Inactive: it is warm at minute 10, and the cold of minute 5 comes late.
            let mut e = engine(frost());
            run(&mut e, temps([(0, 5.0)]));
            assert!(e.reload(broken("frost"), at(NOW)).is_empty());
            run(&mut e, temps([(10, 5.0)]));
            assert!(reload(&mut e, vec![rule("frost", fixed.clone())]).is_empty());
            assert!(run(&mut e, temps([(5, -5.0)])).is_empty());
            let events = run(&mut e, temps([(11, -5.0)]));
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].observed_at, at(11));

            // Active: the frost is on at minute 10, and the warmth of minute 5 comes late.
            let mut e = engine(frost());
            assert_eq!(run(&mut e, temps([(0, -5.0)])).len(), 1);
            assert!(e.reload(broken("frost"), at(NOW)).is_empty());
            run(&mut e, temps([(10, -5.0)]));
            assert!(reload(&mut e, vec![rule("frost", fixed)]).is_empty());
            assert!(run(&mut e, temps([(5, 5.0)])).is_empty());
            let events = run(&mut e, temps([(11, 5.0)]));
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].transition, Transition::Ended);
        }
    }

    #[test]
    fn rule_without_history_is_ignored_while_broken() {
        let mut e = RuleEngine::default();
        assert!(e.reload(broken("new"), at(0)).is_empty());
        assert!(run(&mut e, vec![temp(0, -1.0)]).is_empty());
        assert!(
            e.reload(set(vec![rule("new", frost())]), at(0)).is_empty(),
            "nothing to close or clear"
        );
        assert_eq!(run(&mut e, vec![temp(1, -1.0)]).len(), 1);
    }

    /// The engine after a rule edit on the fly that returned `changes`.
    fn reload(e: &mut RuleEngine, rules: Vec<Rule>) -> RuleChanges {
        e.reload(set(rules), at(NOW))
    }

    #[test]
    fn reload_with_the_same_rules_changes_nothing() {
        let spec = frost_debounced(300);
        let mut e = engine(spec.clone());
        run(&mut e, temps([(0, -1.0), (5, -1.0), (6, 1.0)]));
        for _ in 0..2 {
            let changes = reload(&mut e, vec![rule("frost", spec.clone())]);
            assert!(changes.is_empty(), "{changes:?}");
        }
        // The debounce wait since minute 6 was not reset.
        let events = run(&mut e, temps([(10, 1.0), (11, 1.0)]));
        assert_eq!(summary(&events), [(at(11), Transition::Ended, 0.5)]);
    }

    #[test]
    fn editing_other_rules_does_not_disturb_a_rule() {
        let spec = frost_debounced(300);
        let mut e = engine(spec.clone());
        run(&mut e, temps([(0, 1.0), (1, -1.0)]));
        // A new rule takes a slot before `frost`, and the indices shift; then it is deleted.
        let calm = threshold(Metric::WindSpeed, Direction::Below, 1.0, 1.0);
        let both = vec![rule("calm", calm), rule("frost", spec.clone())];
        assert!(reload(&mut e, both).is_empty());
        let events = run(&mut e, temps([(3, -1.0)]));
        assert!(events.is_empty());
        assert!(reload(&mut e, vec![rule("frost", spec)]).is_empty());
        let events = run(&mut e, temps([(6, -1.0)]));
        assert_eq!(summary(&events), [(at(6), Transition::Started, 0.0)]);
        assert_eq!(trigger(&events[0]).previous_value, Some(-1.0));
    }

    #[test]
    fn new_condition_restarts_debounce_but_new_debounce_does_not() {
        let spec = frost_debounced(600);
        let shorter = frost_debounced(300);
        let colder = ThresholdSpec {
            threshold: -0.5,
            ..shorter.clone()
        };
        for (edited, started_at) in [(shorter, 5), (colder, 9)] {
            let mut e = engine(spec.clone());
            run(&mut e, temps([(0, -1.0), (3, -1.0)]));
            assert!(reload(&mut e, vec![rule("frost", edited)]).is_empty());
            let events = run(&mut e, temps((4..=12).map(|m| (m, -1.0))));
            assert_eq!(events[0].observed_at, at(started_at));
        }
    }

    #[test]
    fn rule_changed_on_the_fly_is_judged_by_the_last_measurement() {
        let mut e = engine(frost());
        let colder = ThresholdSpec {
            threshold: -10.0,
            ..frost()
        };
        run(&mut e, temps([(0, -1.0), (1, -12.0)]));
        assert!(reload(&mut e, vec![rule("frost", colder)]).is_empty());

        let coldest = ThresholdSpec {
            threshold: -20.0,
            ..frost()
        };
        let changes = reload(&mut e, vec![rule("frost", coldest.clone())]);
        let [closed] = changes.closed.as_slice() else {
            panic!("one event expected: {:?}", changes.closed);
        };
        assert_eq!(closed.cause.reason(), "rule_changed");
        assert_eq!(
            (closed.observed_at, trigger(closed).value),
            (at(1), -12.0),
            "the measurement the decision is based on"
        );
        assert_eq!(trigger(closed).fetched_at, at(1) + TimeDelta::seconds(30));
        // A second pass with the same set closes nothing.
        let changes = reload(&mut e, vec![rule("frost", coldest)]);
        assert!(changes.is_empty(), "{changes:?}");
    }

    #[test]
    fn rule_removed_on_the_fly_is_closed_and_starts_from_scratch_when_returned() {
        let spec = frost_with_cooldown(1800);
        let mut e = engine(spec.clone());
        run(&mut e, temps([(0, -1.0)]));
        let changes = reload(&mut e, Vec::new());
        assert_eq!(changes.closed.len(), 1);
        assert_eq!(changes.closed[0].cause, Cause::RuleDisabled);
        assert_eq!(changes.closed[0].observed_at, at(NOW));
        assert_eq!(pairs(&changes.retired), [("msc-a", "frost")]);
        assert!(run(&mut e, temps([(1, -1.0)])).is_empty());

        assert!(reload(&mut e, vec![rule("frost", spec)]).is_empty());
        let events = run(&mut e, temps([(2, -1.0)]));
        assert_eq!(summary(&events), [(at(2), Transition::Started, 0.0)]);
    }

    #[test]
    fn rule_added_on_the_fly_already_knows_the_station() {
        // An hourly station: there have been no temperature rules yet.
        let mut e = RuleEngine::default();
        run(
            &mut e,
            temps([(0, 3.0), (60, 3.0), (120, 3.0), (180, -1.0)]),
        );
        let spec = frost_debounced(300);
        assert!(reload(&mut e, vec![rule("frost", spec)]).is_empty());
        // A late measurement from before the rule appeared: not checked.
        assert!(run(&mut e, temps([(150, -1.0)])).is_empty());
        let events = run(&mut e, temps([(240, -2.0)]));
        assert_eq!(summary(&events), [(at(240), Transition::Started, 0.0)]);
        assert_eq!(trigger(&events[0]).previous_value, Some(-1.0));
    }

    /// A value older than the window horizon is not the previous one: after such downtime there are
    /// measurements between it and the next one that catching up will bring later, in the
    /// background.
    #[test]
    fn new_rule_does_not_take_a_value_from_before_a_long_gap_as_previous() {
        let mut e = RuleEngine::default();
        run(&mut e, temps([(0, 3.0), (60, 3.0), (120, 3.0), (180, 3.0)]));
        let next = 180 + Windows::HORIZON.num_minutes() + 1;
        let changes = e.reload(set(vec![rule("frost", frost())]), at(next));
        assert!(changes.is_empty());
        let events = run(&mut e, temps([(next, -1.0)]));
        assert_eq!(summary(&events), [(at(next), Transition::Started, 0.0)]);
        assert_eq!(trigger(&events[0]).previous_value, None);
    }

    fn freshness(stale_since: Option<i64>) -> Freshness {
        Freshness {
            station: StationId::new("msc", "a"),
            rule: RuleId::new("frost").expect("valid rule id"),
            stale_since: stale_since.map(at),
        }
    }

    #[test]
    fn silent_station_is_reported_stale_once_and_fresh_once() {
        let mut e = engine(frost());
        run(&mut e, temps((0..=7).map(|m| (m, -1.0))));
        // A one-minute station: 20 minutes of silence are still normal.
        assert!(e.refresh(at(27)).is_empty());
        assert_eq!(e.refresh(at(28)), [freshness(Some(7))]);
        assert!(e.refresh(at(60)).is_empty(), "already reported");

        // Old reports were caught up: the data is still stale, but the last measurement is a
        // different one.
        assert!(run(&mut e, temps((30..=37).map(|m| (m, -1.0)))).is_empty());
        assert_eq!(e.refresh(at(60)), [freshness(Some(37))]);

        assert!(run(&mut e, temps([(61, -1.0)])).is_empty());
        assert_eq!(e.refresh(at(61)), [freshness(None)]);
        assert!(e.refresh(at(62)).is_empty());
    }

    /// Czechia measures every 10 minutes but publishes its files once an hour: by the next release
    /// the last measurement is 73 minutes old, 113 at the lagging stations, and that is not
    /// silence.
    #[test]
    fn hourly_publication_of_ten_minute_data_is_not_silence() {
        let stale_after = |source| {
            let mut e = engine(frost());
            let edition = temps((0..=11).map(|i| (i * 10, -1.0))).into_iter();
            let edition = edition.map(|o| Observation { source, ..o }).collect();
            run(&mut e, edition);
            let silence = (0..1000).find(|m| !e.refresh(at(110 + m)).is_empty());
            silence.expect("stale at last")
        };
        assert_eq!(stale_after(Source::Chmi), 126);
        assert_eq!(stale_after(Source::MscSwob), 36);
    }

    #[test]
    fn only_pairs_with_a_published_state_can_be_stale() {
        let mut e = engine(frost());
        // There were no transitions, so there is no `alerts/...` and nothing to mark.
        run(&mut e, temps([(0, 1.0), (1, 1.0), (2, 1.0), (3, 1.0)]));
        assert!(e.refresh(at(1000)).is_empty());
        // The rule has ended: "off" is no longer confirmed either.
        run(&mut e, temps([(1001, -1.0), (1002, 1.0)]));
        assert_eq!(e.refresh(at(1200)), [freshness(Some(1002))]);
        // Another metric of the same station does not add freshness.
        run(&mut e, vec![wind(1200, 5.0)]);
        assert!(e.refresh(at(1200)).is_empty());
    }

    #[test]
    fn transition_makes_the_state_fresh_without_a_separate_report() {
        let mut e = engine(frost());
        run(&mut e, temps([(0, 1.0), (1, -1.0)]));
        assert_eq!(e.refresh(at(200)).len(), 1);
        // On a transition the publisher clears the flag by itself.
        assert_eq!(run(&mut e, temps([(201, 1.0)])).len(), 1);
        assert!(e.refresh(at(202)).is_empty());
    }

    #[test]
    fn staleness_is_known_right_after_restart() {
        let last = [transition("a", "frost", Transition::Started, 10)];
        // An hourly station, the last measurement is 161 minutes before the start.
        let recent: Vec<Measurement> = (0..4)
            .map(|h| measured(NOW - 161 - 180 + h * 60, -1.0))
            .collect();
        let rules = vec![rule("frost", frost())];
        let earlier = [Event {
            observed_at: at(NOW - 400),
            ..last[0].clone()
        }];
        let (_, changes) = restart_unchanged(rules.clone(), &earlier, &recent);
        assert_eq!(changes.freshness, [freshness(Some(NOW - 161))]);
        // The measurements are gone from the database (older than the retention period): the last
        // one known is the transition itself.
        let mut e = RuleEngine::restore(rules.clone(), &last, &[], Windows::default());
        let changes = e.reload(set(rules), at(10_000));
        assert_eq!(changes.freshness, [freshness(Some(10))]);
    }

    #[test]
    fn station_added_to_the_scope_is_not_judged_by_late_measurements() {
        let mut e = engine(frost_only_at("b"));
        run(&mut e, temps([(0, 1.0), (4, 1.0)]));
        assert!(reload(&mut e, vec![rule("frost", frost_only_at("a"))]).is_empty());
        assert!(run(&mut e, temps([(2, -1.0)])).is_empty());
        let events = run(&mut e, temps([(5, -1.0)]));
        assert_eq!(summary(&events), [(at(5), Transition::Started, 0.0)]);
        assert_eq!(trigger(&events[0]).previous_value, Some(1.0));
    }

    #[test]
    fn station_returned_to_the_scope_while_stopped_forgets_its_old_state() {
        let without_a = frost_only_at("b");
        // The rule ended, then the station was removed: there was nothing to close, and an ordinary
        // `ended` remained the last one in the database.
        let last = [transition("a", "frost", Transition::Ended, 10)];
        let (mut e, changes) = restart(
            vec![rule("frost", without_a)],
            set(vec![rule("frost", frost())]),
            &last,
            &[measured(10, 0.6)],
        );
        assert!(changes.closed.is_empty());
        assert_eq!(pairs(&changes.retired), [("msc-a", "frost")]);
        assert!(changes.freshness.is_empty(), "no state, nothing to mark");
        let events = run(&mut e, temps([(11, -1.0)]));
        assert_eq!(summary(&events), [(at(11), Transition::Started, 0.0)]);
    }

    #[test]
    fn other_metric_under_the_same_id_is_another_rule() {
        let mut e = engine(frost());
        run(&mut e, temps([(0, -1.0)]));
        let calm = threshold(Metric::WindSpeed, Direction::Below, 1.0, 1.0);
        let changes = reload(&mut e, vec![rule("frost", calm)]);
        assert_eq!(changes.closed.len(), 1);
        assert_eq!(changes.closed[0].cause, Cause::RuleDisabled);
        assert_eq!(changes.closed[0].metric, Metric::Temperature);
        assert_eq!(pairs(&changes.retired), [("msc-a", "frost")]);
        assert_eq!(run(&mut e, vec![wind(1, 0.5)]).len(), 1);
    }

    #[test]
    fn other_direction_under_the_same_id_is_another_rule() {
        // The frost rule was flipped to "heat": the previous state does not belong to it.
        let mut e = engine(frost());
        run(&mut e, temps([(0, -1.0)]));
        let heat = threshold(Metric::Temperature, Direction::Above, 0.0, 0.5);
        let changes = reload(&mut e, vec![rule("frost", heat.clone())]);
        assert_eq!(changes.closed.len(), 1);
        assert_eq!(changes.closed[0].cause, Cause::RuleDisabled);
        assert_eq!(pairs(&changes.retired), [("msc-a", "frost")]);
        let events = run(&mut e, temps([(1, 2.0)]));
        assert_eq!(summary(&events), [(at(1), Transition::Started, 0.0)]);

        // Nor does the cooldown of the previous rule.
        let cooldown = |spec| ThresholdSpec {
            cooldown_secs: 1800,
            ..spec
        };
        let mut e = engine(cooldown(frost()));
        let events = run(&mut e, temps([(0, -1.0), (1, 1.0)]));
        assert_eq!(events.len(), 2, "started and ended");
        let changes = reload(&mut e, vec![rule("frost", cooldown(heat))]);
        assert!(changes.closed.is_empty(), "nothing active");
        assert_eq!(pairs(&changes.retired), [("msc-a", "frost")]);
        let events = run(&mut e, temps([(2, 2.0)]));
        assert_eq!(summary(&events), [(at(2), Transition::Started, 0.0)]);
    }

    #[test]
    fn broken_rule_among_others_keeps_every_state_in_place() {
        let calm = threshold(Metric::WindSpeed, Direction::Below, 1.0, 1.0);
        let rules = || vec![rule("calm", calm.clone()), rule("frost", frost())];
        let mut e = RuleEngine::new(rules());
        assert_eq!(run(&mut e, temps([(0, -1.0)])).len(), 1);
        // The first rule is broken: the second one takes its slot.
        let broken_calm = RuleSet {
            rules: vec![rule("frost", frost())],
            ..broken("calm")
        };
        assert!(e.reload(broken_calm, at(NOW)).is_empty());
        assert!(run(&mut e, vec![wind(1, 0.5)]).is_empty());
        let events = run(&mut e, temps([(2, 1.0)]));
        assert_eq!(summary(&events), [(at(2), Transition::Ended, 0.5)]);
        assert!(reload(&mut e, rules()).is_empty());
        assert_eq!(run(&mut e, vec![wind(3, 0.5)]).len(), 1);
    }

    #[test]
    fn without_rules_only_measurements_are_remembered() {
        let mut e = RuleEngine::default();
        assert!(e.evaluate(&batch(vec![temp(0, -1.0)])).is_empty());
        assert!(e.refresh(at(1000)).is_empty());
        assert_eq!(e.stations.len(), 1);
    }

    /// The rule `spec`, but on an aggregate over `hours` hours.
    fn windowed(aggregate: WindowAggregate, hours: u32, spec: ThresholdSpec) -> Rule {
        Rule {
            id: RuleId::new("frost").expect("valid rule id"),
            spec: RuleSpec::Window(WindowSpec {
                window: Window {
                    aggregate,
                    secs: hours * 3600,
                },
                condition: spec,
            }),
        }
    }

    /// Temperature dropped by more than 5 °C in three hours; ends at 2 °C and less.
    fn cooling() -> Rule {
        cooling_over(3)
    }

    fn cooling_over(hours: u32) -> Rule {
        let spec = threshold(Metric::Temperature, Direction::Above, 5.0, 3.0);
        windowed(WindowAggregate::Drop, hours, spec)
    }

    /// The three-hour mean is below 0 °C.
    fn cold_on_average() -> Rule {
        windowed(WindowAggregate::Avg, 3, frost())
    }

    /// Hourly measurements: (hour, temperature).
    fn hourly(points: impl IntoIterator<Item = (i64, f32)>) -> Vec<Observation> {
        temps(points.into_iter().map(|(hour, t)| (hour * 60, t)))
    }

    /// The windows as the next start will restore them from the database.
    fn saved(observations: &[Observation]) -> Windows {
        let mut windows = Windows::default();
        for obs in observations {
            windows.insert(&obs.station, obs.observed_at, &obs.metrics);
        }
        windows
    }

    #[test]
    fn window_rule_compares_the_aggregate() {
        let mut e = RuleEngine::new(vec![cooling()]);
        let events = run(
            &mut e,
            hourly([
                (0, 10.0),
                (1, 9.0),
                (2, 7.0),
                (3, 5.0), // 10 → 5: exactly 5, not "more" yet
                (4, 3.0), // 9 → 3
                (5, 3.0), // 7 → 3: hysteresis band
                (6, 3.0), // 5 → 3: ended although it did not get warmer
            ]),
        );
        assert_eq!(
            summary(&events),
            [
                (at(240), Transition::Started, 5.0),
                (at(360), Transition::Ended, 2.0)
            ]
        );
        let values = |e: &Event| (trigger(e).value, trigger(e).previous_value);
        assert_eq!(values(&events[0]), (6.0, Some(5.0)));
        assert_eq!(values(&events[1]), (2.0, Some(4.0)));
        for event in &events {
            assert_eq!(event.metric, Metric::Temperature);
            assert_eq!(event.window, cooling().spec.window());
        }
    }

    /// The past collected after live data: these rules have no checked measurements yet, so nothing
    /// else protects them from old ones.
    #[test]
    fn history_fills_windows_but_is_not_judged() {
        let rules = vec![rule("frost", frost()), cooling()];
        let mut e = RuleEngine::new(rules);
        assert!(run(&mut e, hourly([(6, 3.0)])).is_empty());
        let history = Batch {
            origin: ventus_core::Origin::History,
            ..batch(hourly([(3, -5.0), (4, 9.0), (5, 1.0)]))
        };
        assert!(e.evaluate(&history).is_empty());
        // The next live check sees a complete window: 9 → 2.
        let events = run(&mut e, hourly([(7, 2.0)]));
        assert_eq!(summary(&events), [(at(420), Transition::Started, 5.0)]);
        assert_eq!(trigger(&events[0]).value, 7.0);
    }

    #[test]
    fn gaps_in_the_window_do_not_invent_transitions() {
        // A mean of one measurement means nothing, while the drop is already proven.
        let cold = hourly([(0, 1.0), (1, -20.0)]);
        let mut e = RuleEngine::new(vec![cold_on_average()]);
        assert!(run(&mut e, cold.clone()).is_empty());
        let mut e = RuleEngine::new(vec![cooling()]);
        assert_eq!(run(&mut e, cold).len(), 1);

        // The station went silent and came back: the maximum of the past hours is unknown, so "no
        // longer dropping" does not follow until the window fills up again.
        let events = run(
            &mut e,
            hourly([(10, -20.0), (11, -20.0), (12, -20.0), (13, -20.0)]),
        );
        assert_eq!(summary(&events), [(at(780), Transition::Ended, 2.0)]);
    }

    #[test]
    fn state_that_the_window_cannot_confirm_is_stale() {
        let mut e = RuleEngine::new(vec![cooling()]);
        run(&mut e, hourly([(0, 1.0), (1, -20.0)]));
        assert!(e.refresh(at(60)).is_empty());
        // Measurements arrive but are inconclusive so far: the last check is hour 1.
        run(&mut e, hourly([(10, -20.0), (11, -20.0), (12, -20.0)]));
        assert_eq!(e.refresh(at(720)), [freshness(Some(60))]);
        // A drop again: confirmed again.
        assert!(run(&mut e, hourly([(13, -30.0)])).is_empty());
        assert_eq!(e.refresh(at(780)), [freshness(None)]);
    }

    /// The age is that of the last check, and the delivery margin is still that of the station's
    /// source.
    #[test]
    fn unconfirmed_state_waits_for_a_slow_source_longer() {
        let mut e = RuleEngine::new(vec![cooling()]);
        let hours = [(0, 1.0), (1, -20.0), (10, -20.0), (11, -20.0), (12, -20.0)];
        let slow = hourly(hours).into_iter().map(|o| Observation {
            source: Source::Chmi,
            ..o
        });
        run(&mut e, slow.collect());
        // The last check is at minute 60, then 150 minutes of silence and 100 for delivery.
        assert!(e.refresh(at(60 + 250)).is_empty());
        assert_eq!(e.refresh(at(60 + 251)), [freshness(Some(60))]);
    }

    #[test]
    fn late_measurement_counts_in_the_next_check() {
        let mut e = RuleEngine::new(vec![cooling()]);
        assert!(run(&mut e, hourly([(1, 4.0), (3, 3.0)])).is_empty());
        assert!(run(&mut e, hourly([(2, 9.0)])).is_empty(), "late itself");
        let events = run(&mut e, hourly([(4, 3.0)]));
        assert_eq!(summary(&events), [(at(240), Transition::Started, 5.0)]);
        assert_eq!(trigger(&events[0]).value, 6.0);
    }

    #[test]
    fn restart_does_not_change_what_a_window_rule_sees() {
        let history = hourly((0..10).map(|h| (h, if h < 4 { 10.0 } else { 1.0 })));
        let transitions = |events: &[Event]| -> Vec<_> {
            let parts = events.iter().map(|e| (e.observed_at, trigger(e).value));
            parts.collect()
        };
        let mut whole = RuleEngine::new(vec![cooling()]);
        let expected = transitions(&run(&mut whole, history.clone()));
        assert_eq!(expected, [(at(240), 9.0), (at(420), 0.0)]);

        for stop in 1..history.len() {
            let (before, after) = history.split_at(stop);
            let mut e = RuleEngine::new(vec![cooling()]);
            let mut events = run(&mut e, before.to_vec());
            let last = events.last().cloned();
            let recent: Vec<Measurement> = before
                .iter()
                .map(|o| Measurement {
                    observed_at: o.observed_at,
                    ..measured(0, o.metrics.temperature.expect("has temperature"))
                })
                .collect();
            let mut e =
                RuleEngine::restore(vec![cooling()], last.as_slice(), &recent, saved(before));
            let now = before.last().expect("not empty").observed_at;
            let changes = e.reload(set(vec![cooling()]), now);
            assert!(changes.is_empty(), "stopped after {stop}: {changes:?}");
            // The first poll brings some of the old measurements again.
            events.extend(run(&mut e, before.to_vec()));
            events.extend(run(&mut e, after.to_vec()));
            assert_eq!(transitions(&events), expected, "stopped after {stop}");
        }
    }

    #[test]
    fn long_active_window_rule_is_not_stale_after_restart() {
        // The mean has been below zero for 20 hours: the transition was long ago, but the window
        // still confirms it.
        let history = hourly((0..=20).map(|h| (h, -5.0)));
        let started = Event {
            window: cold_on_average().spec.window(),
            ..transition("a", "frost", Transition::Started, 180)
        };
        let recent = [measured(1200, -5.0)];
        let restart = |recent: &[Measurement], windows| {
            let rules = vec![cold_on_average()];
            let mut e = RuleEngine::restore(
                rules.clone(),
                std::slice::from_ref(&started),
                recent,
                windows,
            );
            e.reload(set(rules), at(1210))
        };
        assert!(restart(&recent, saved(&history)).is_empty());
        // The database has no window: there is nothing to confirm with.
        let changes = restart(&recent, saved(&history[20..]));
        assert_eq!(changes.freshness, [freshness(Some(180))]);
        // The station has been silent longer than the retention period: the database has no
        // measurements at all.
        let changes = restart(&[], Windows::default());
        assert_eq!(changes.freshness, [freshness(Some(180))]);
    }

    /// A one-minute station: `rate(m)` is how many mm fell during minute `m`, a report is a sum
    /// over an hour. From minute 480 to minute 600 the station was silent.
    fn rain_around_silence(rate: impl Fn(i64) -> f64) -> Vec<Observation> {
        let minutes = (0..=2400).filter(|m| !(480..600).contains(m));
        let last_hour = |m: i64| (m - 59..=m).map(&rate).sum::<f64>() as f32;
        let rain = |m| Metrics {
            precipitation_1h: Some(last_hour(m)),
            ..Metrics::default()
        };
        minutes.map(|m| obs_at("a", m, rain(m))).collect()
    }

    #[test]
    fn rain_during_silence_does_not_make_the_rule_flap() {
        let events = |hours, threshold_mm, rate: fn(i64) -> f64| {
            let spec = threshold(Metric::Precipitation1h, Direction::Above, threshold_mm, 3.0);
            let rule = windowed(WindowAggregate::Sum, hours, spec);
            let events = run(&mut RuleEngine::new(vec![rule]), rain_around_silence(rate));
            events.iter().map(|e| e.transition).collect::<Vec<_>>()
        };
        // 10 mm in the ten minutes before the station came back.
        let shower = |m| if (591..=600).contains(&m) { 1.0 } else { 0.0 };
        assert_eq!(events(24, 15.0, shower), []);
        assert_eq!(events(6, 15.0, shower), []);
        let once = [Transition::Started, Transition::Ended];
        assert_eq!(events(24, 8.0, shower), once);
        assert_eq!(events(6, 8.0, shower), once);
        // Steady rain, 10 mm/h: the silence cost an hour, 24 hours have not passed yet, hence 230
        // mm.
        let steady = |_| 10.0 / 60.0;
        assert_eq!(events(24, 225.0, steady), [Transition::Started]);
    }

    #[test]
    fn aggregate_of_an_event_is_not_taken_for_a_measurement() {
        // The event says "30 mm fell", the measurements are gone from the database. For a new rule
        // on the same metric the previous value is unknown.
        let sum = threshold(Metric::Precipitation1h, Direction::Above, 20.0, 5.0);
        let heavy_rain = windowed(WindowAggregate::Sum, 6, sum);
        let started = Event {
            metric: Metric::Precipitation1h,
            window: heavy_rain.spec.window(),
            ..transition("a", "frost", Transition::Started, 0)
        };
        let shower = threshold(Metric::Precipitation1h, Direction::Above, 5.0, 0.0);
        let mut e = RuleEngine::restore(
            vec![heavy_rain.clone()],
            &[started],
            &[],
            Windows::default(),
        );
        e.reload(set(vec![heavy_rain, rule("shower", shower)]), at(10));
        let rain = |minute, mm| {
            let precipitation_1h = Some(mm);
            obs_at(
                "a",
                minute,
                Metrics {
                    precipitation_1h,
                    ..Metrics::default()
                },
            )
        };
        let events = run(&mut e, vec![rain(60, 6.0)]);
        assert_eq!(summary(&events), [(at(60), Transition::Started, 5.0)]);
        assert_eq!(trigger(&events[0]).previous_value, None);
    }

    #[test]
    fn edited_window_is_judged_by_the_measurements_at_hand() {
        // The drop 10 → 1 happened three hours ago.
        let history = hourly([(0, 10.0), (1, 10.0), (2, 1.0), (3, 1.0), (4, 1.0)]);
        let active = || {
            let mut e = RuleEngine::new(vec![cooling()]);
            assert_eq!(run(&mut e, history.clone()).len(), 1);
            e
        };
        assert!(reload(&mut active(), vec![cooling_over(4)]).is_empty());

        // Over two hours there is no drop any more.
        let changes = reload(&mut active(), vec![cooling_over(2)]);
        assert_eq!(
            summary(&changes.closed),
            [(at(240), Transition::Ended, 5.0)]
        );
        let closed = &changes.closed[0];
        assert!(matches!(closed.cause, Cause::RuleChanged(_)));
        assert_eq!(trigger(closed).value, 0.0);
        assert_eq!(closed.window, cooling_over(2).spec.window());

        // The threshold is higher and the window is incomplete: the drop could be larger than the
        // known one, so we wait.
        let mut e = RuleEngine::new(vec![cooling()]);
        assert_eq!(run(&mut e, hourly([(0, 7.0), (1, 1.0)])).len(), 1);
        let mut higher = cooling();
        if let RuleSpec::Window(w) = &mut higher.spec {
            w.condition.threshold = 8.0;
        }
        assert!(reload(&mut e, vec![higher.clone()]).is_empty());
        // The first conclusive check does the same as the check at the moment of the edit: a drop
        // of 6 is less than the new threshold of 8, the rule would not have started from scratch.
        let events = run(&mut e, hourly([(2, 1.0), (3, 1.0)]));
        assert_eq!(summary(&events), [(at(180), Transition::Ended, 8.0)]);
        assert!(matches!(events[0].cause, Cause::RuleChanged(_)));
        assert_eq!(trigger(&events[0]).value, 6.0);
        // The previous check is `started`, over the same window.
        assert_eq!(trigger(&events[0]).previous_value, Some(6.0));
        assert!(run(&mut e, hourly([(4, 1.0)])).is_empty(), "closed once");

        // The check stays pending even if the definition was broken and fixed in the meantime.
        let mut e = RuleEngine::new(vec![cooling()]);
        assert_eq!(run(&mut e, hourly([(0, 7.0), (1, 1.0)])).len(), 1);
        assert!(reload(&mut e, vec![higher.clone()]).is_empty());
        assert!(e.reload(broken("frost"), at(NOW)).is_empty());
        assert!(reload(&mut e, vec![higher.clone()]).is_empty());
        let events = run(&mut e, hourly([(2, 1.0), (3, 1.0)]));
        assert_eq!(summary(&events), [(at(180), Transition::Ended, 8.0)]);
        assert!(matches!(events[0].cause, Cause::RuleChanged(_)));

        // It matches the new condition: the check is dropped, the rule goes on without events.
        let mut e = RuleEngine::new(vec![cooling()]);
        assert_eq!(run(&mut e, hourly([(0, 10.0), (1, 1.0)])).len(), 1);
        assert!(reload(&mut e, vec![higher]).is_empty());
        assert!(run(&mut e, hourly([(2, 1.0), (3, 1.0)])).is_empty());
        // It ends because of the weather: the three-hour drop has left the window.
        let events = run(&mut e, hourly([(4, 1.0), (5, 1.0)]));
        assert_eq!(summary(&events), [(at(240), Transition::Ended, 5.0)]);
        assert!(matches!(events[0].cause, Cause::Threshold(_)));
    }

    #[test]
    fn previous_value_does_not_survive_another_window() {
        // The drop over a day is 4 °C, over an hour nothing: the daily one must not get into the
        // "over an hour" event.
        let mut e = RuleEngine::new(vec![cooling_over(24)]);
        let history = hourly((0..=24).map(|h| (h, if h < 12 { 4.0 } else { 0.0 })));
        assert!(run(&mut e, history).is_empty());
        assert!(reload(&mut e, vec![cooling_over(1)]).is_empty());
        let events = run(&mut e, hourly([(25, -9.0)]));
        assert_eq!(events.len(), 1);
        let t = trigger(&events[0]);
        assert_eq!((t.value, t.previous_value), (9.0, None));
    }

    #[test]
    fn window_rule_waits_for_debounce_and_cooldown() {
        let with = |debounce_secs, cooldown_secs| {
            let mut rule = cooling();
            if let RuleSpec::Window(w) = &mut rule.spec {
                w.condition.debounce_secs = debounce_secs;
                w.condition.cooldown_secs = cooldown_secs;
            }
            RuleEngine::new(vec![rule])
        };
        // At minute 5 the known drop is 2, but it could have been warmer before the recording
        // started: such a check is neither for nor against, and the wait since minute 1 goes on.
        let mut e = with(600, 0);
        let events = run(&mut e, temps([(0, 10.0), (1, 1.0), (5, 8.0), (11, 1.0)]));
        assert_eq!(summary(&events), [(at(11), Transition::Started, 5.0)]);

        // It ended at 6 h, it gets colder again from 7 h, but it cannot start before 10 h.
        let mut e = with(0, 4 * 3600);
        let falling = (7..=10).map(|h| (h, -10.0 * (h - 6) as f32));
        let steps = [10.0, 9.0, 7.0, 5.0, 3.0, 3.0, 3.0].into_iter().zip(0..);
        let events = run(&mut e, hourly(steps.map(|(t, h)| (h, t)).chain(falling)));
        let times: Vec<_> = events.iter().map(|e| e.observed_at).collect();
        assert_eq!(times, [at(240), at(360), at(600)]);
    }

    #[test]
    fn minimum_below_is_proven_by_one_measurement_but_not_the_opposite() {
        // "Below zero at least once in three hours".
        let mut e = RuleEngine::new(vec![windowed(WindowAggregate::Min, 3, frost())]);
        let events = run(&mut e, hourly([(0, -1.0)]));
        assert_eq!(summary(&events), [(at(0), Transition::Started, 0.0)]);
        // The station was silent: what happened before it came back is unknown until the window
        // fills up.
        let events = run(&mut e, hourly((10..15).map(|h| (h, 5.0))));
        assert_eq!(summary(&events), [(at(780), Transition::Ended, 0.5)]);
    }

    #[test]
    fn waiting_transition_is_not_stale_after_restart() {
        // At the shutdown the window already called for ending the rule, but the debounce was not
        // over. The data is fresh, so the state is not stale.
        let mut rule = cold_on_average();
        if let RuleSpec::Window(w) = &mut rule.spec {
            w.condition.debounce_secs = 2 * 3600;
        }
        let history = hourly((0..=20).map(|h| (h, if h < 18 { -5.0 } else { 20.0 })));
        let started = Event {
            window: rule.spec.window(),
            ..transition("a", "frost", Transition::Started, 180)
        };
        let recent = [measured(1140, 20.0), measured(1200, 20.0)];
        let rules = vec![rule];
        let mut e = RuleEngine::restore(rules.clone(), &[started], &recent, saved(&history));
        assert!(e.reload(set(rules), at(1210)).is_empty());
        // A repeat of the last measurement by the first poll is checked: it starts the wait.
        assert!(run(&mut e, hourly([(20, 20.0), (21, 20.0)])).is_empty());
        let events = run(&mut e, hourly([(22, 20.0)]));
        assert_eq!(summary(&events), [(at(1320), Transition::Ended, 0.5)]);
    }

    #[test]
    fn another_aggregate_is_another_rule() {
        for other in [cold_on_average(), rule("frost", frost())] {
            let mut e = RuleEngine::new(vec![cooling()]);
            assert_eq!(run(&mut e, hourly([(0, 10.0), (1, 1.0)])).len(), 1);
            let changes = reload(&mut e, vec![other]);
            assert_eq!(pairs(&changes.retired), [("msc-a", "frost")]);
            assert_eq!(changes.closed.len(), 1);
            assert_eq!(changes.closed[0].cause, Cause::RuleDisabled);
            assert_eq!(changes.closed[0].window, cooling().spec.window());
        }
    }

    #[test]
    fn window_rule_added_on_the_fly_has_its_window_at_once() {
        let mut e = RuleEngine::default();
        run(&mut e, hourly([(0, -1.0), (1, -2.0), (2, -3.0)]));
        assert!(reload(&mut e, vec![cold_on_average()]).is_empty());
        let events = run(&mut e, hourly([(3, -4.0)]));
        assert_eq!(summary(&events), [(at(180), Transition::Started, 0.0)]);
        let t = trigger(&events[0]);
        assert_eq!((t.value, t.previous_value), (-3.0, None));
    }
}
