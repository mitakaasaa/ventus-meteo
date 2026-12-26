//! Measurements of one metric at a station over the last 25 hours, by minute.
//!
//! The kind of buffer depends on how many measurements it holds:
//! - **ring** ([`Ring`]): an `f32` slot for every minute, 6 KB at any rate, but writing and reading
//!   need no search. For one-minute stations;
//! - **list**: (minute, value) pairs by ascending minute, 8 bytes per measurement. An hourly
//!   station has 25 of them, and a ring would be 99 % empty slots.
//!
//! The kind changes by itself, by the number of measurements in the buffer rather than by an
//! estimate of the station's rate: if a station starts sending more or less often, the buffer
//! changes its kind without losses. From the outside the kinds are indistinguishable: the same
//! measurements give the same answer (test `both_kinds_answer_like_a_plain_map`).

use std::collections::VecDeque;

/// The longest window (24 h) and a margin: the measurement being checked may not be the newest.
pub(crate) const CAPACITY: usize = 25 * 60;
/// This many measurements take as much space in a list as in a ring: beyond that the ring wins.
const RING_FROM: usize = CAPACITY / 2;
const _: () = assert!(RING_FROM * size_of::<(i32, f32)>() == size_of::<[f32; CAPACITY]>());
/// Back to a list. Less than [`RING_FROM`], so that a station on the boundary does not change the
/// kind of its buffer every few minutes.
const LIST_UP_TO: usize = CAPACITY * 2 / 5;

#[derive(Debug, Clone)]
pub(crate) struct Minutes(Kind);

#[derive(Debug, Clone)]
enum Kind {
    /// Minutes since the Unix epoch: `i32` is enough until the year 6053.
    List(VecDeque<(i32, f32)>),
    Ring(Ring),
}

/// An empty buffer takes no memory: many metrics are never sent by a station.
impl Default for Minutes {
    fn default() -> Self {
        Self(Kind::List(VecDeque::new()))
    }
}

/// Buffers are equal if they hold the same measurements, whatever their kind.
impl PartialEq for Minutes {
    fn eq(&self, other: &Self) -> bool {
        let all = |minutes: &Self| {
            let newest = minutes.newest()?;
            let values = minutes.back_from(newest, CAPACITY);
            Some((
                newest,
                values
                    .map(|(age, v)| (age, v.to_bits()))
                    .collect::<Vec<_>>(),
            ))
        };
        all(self) == all(other)
    }
}

impl Minutes {
    /// The latest minute with a measurement.
    pub fn newest(&self) -> Option<i64> {
        match &self.0 {
            Kind::List(list) => list.back().map(|&(minute, _)| minute.into()),
            Kind::Ring(ring) => Some(ring.newest),
        }
    }

    /// Writes a measurement (a finite number); a value for the same minute is replaced. One older
    /// than the buffer is ignored, and whatever became too old because of the new one is forgotten.
    pub fn insert(&mut self, minute: i64, value: f32) {
        debug_assert!(value.is_finite());
        match &mut self.0 {
            Kind::List(list) => {
                insert_into_list(list, minute, value);
                if list.len() >= RING_FROM {
                    self.0 = Kind::Ring(Ring::from_list(list));
                }
            }
            Kind::Ring(ring) => {
                ring.insert(minute, value);
                if ring.count <= LIST_UP_TO {
                    self.0 = Kind::List(ring.to_list());
                }
            }
        }
    }

    /// Measurements going back from minute `to`, at most `len` minutes: (how many minutes ago,
    /// value). If `to` is newer than the last measurement, nothing.
    pub fn back_from(&self, to: i64, len: usize) -> impl Iterator<Item = (usize, f32)> {
        match &self.0 {
            Kind::List(list) => {
                let known = list.back().is_some_and(|&(newest, _)| to <= newest.into());
                let len = if known { len } else { 0 };
                let until = |last: i64| list.partition_point(|&(m, _)| i64::from(m) <= last);
                let window = list.range(until(to - len as i64)..until(to));
                Back::List(window.rev().map(move |&(minute, value)| {
                    // Minutes of the window are not newer than `to`: the difference is not
                    // negative.
                    ((to - i64::from(minute)) as usize, value)
                }))
            }
            Kind::Ring(ring) => Back::Ring(ring.back_from(to, len)),
        }
    }
}

/// Writes a measurement into the list. Usually it is the newest one and is appended to the end; a
/// late one shifts its neighbours, no more than 3 KB.
fn insert_into_list(list: &mut VecDeque<(i32, f32)>, minute: i64, value: f32) {
    let Ok(minute) = i32::try_from(minute) else {
        return;
    };
    let newest = list.back().map_or(minute, |&(last, _)| last.max(minute));
    let oldest = newest.saturating_sub(CAPACITY as i32 - 1);
    if minute < oldest {
        return;
    }
    // Forget the old first: that frees space, and the list does not grow.
    while list.front().is_some_and(|&(first, _)| first < oldest) {
        list.pop_front();
    }
    let at = list.partition_point(|&(m, _)| m < minute);
    match list.get_mut(at) {
        Some((same, old)) if *same == minute => *old = value,
        _ => {
            fit(list);
            list.insert(at, (minute, value));
        }
    }
}

/// Space for one more measurement: with a margin of a quarter rather than double, as `VecDeque`
/// grows by itself. The list exists to save memory, and it is never larger than a ring. If the
/// station starts sending less often, the excess is given back.
fn fit(list: &mut VecDeque<(i32, f32)>) {
    // The list holds fewer than RING_FROM measurements, otherwise it would already be a ring.
    let spare = (list.len() / 4).max(4).min(RING_FROM - list.len());
    if list.len() == list.capacity() {
        list.reserve_exact(spare);
    } else if list.capacity() > 2 * (list.len() + spare) {
        list.shrink_to(list.len() + spare);
    }
}

/// Ring of minute slots; NaN: no measurement.
#[derive(Debug, Clone)]
struct Ring {
    newest: i64,
    /// Number of occupied slots.
    count: usize,
    /// Minute `m` is in slot `m % CAPACITY`. Only the slots are on the heap: `newest` and `count`
    /// are needed on every write, and next to them no second memory access is required.
    slots: Box<[f32; CAPACITY]>,
}

impl Ring {
    fn from_list(list: &VecDeque<(i32, f32)>) -> Self {
        let mut ring = Self {
            newest: list.back().map_or(0, |&(minute, _)| minute.into()),
            count: list.len(),
            slots: Box::new([f32::NAN; CAPACITY]),
        };
        for &(minute, value) in list {
            ring.slots[Self::slot(minute.into())] = value;
        }
        ring
    }

    fn to_list(&self) -> VecDeque<(i32, f32)> {
        // No margin: there are fewer and fewer measurements, a new one takes the place of a
        // forgotten one.
        let mut list = VecDeque::with_capacity(self.count);
        for (age, value) in self.back_from(self.newest, CAPACITY) {
            // The minutes of a ring came from a list or are newer than those by years at most: they
            // fit into `i32`.
            if let Ok(minute) = i32::try_from(self.newest - age as i64) {
                list.push_front((minute, value));
            }
        }
        list
    }

    fn slot(minute: i64) -> usize {
        // The remainder is less than CAPACITY: the conversion is exact.
        minute.rem_euclid(CAPACITY as i64) as usize
    }

    fn insert(&mut self, minute: i64, value: f32) {
        // The minutes that the ring has passed since the last measurement hold values of the
        // previous turn.
        let passed = (minute - self.newest).clamp(0, CAPACITY as i64);
        for skipped in 0..passed {
            let slot = &mut self.slots[Self::slot(minute - skipped)];
            self.count -= usize::from(!slot.is_nan());
            *slot = f32::NAN;
        }
        self.newest = self.newest.max(minute);
        if self.newest - minute < CAPACITY as i64 {
            let slot = &mut self.slots[Self::slot(minute)];
            self.count += usize::from(slot.is_nan());
            *slot = value;
        }
    }

    fn back_from(&self, to: i64, len: usize) -> impl Iterator<Item = (usize, f32)> {
        // The oldest minute the ring still remembers: beyond it there are already new values.
        let oldest = self.newest - CAPACITY as i64 + 1;
        let known = usize::try_from(to - oldest + 1).unwrap_or(0);
        let len = if to > self.newest { 0 } else { len.min(known) };
        // A window in a ring is one or two contiguous pieces.
        let end = Self::slot(to) + 1;
        let (newer, older) = if len <= end {
            (&self.slots[end - len..end], &self.slots[..0])
        } else {
            (&self.slots[..end], &self.slots[CAPACITY - (len - end)..])
        };
        let values = newer.iter().rev().chain(older.iter().rev());
        values
            .enumerate()
            .filter(|(_, value)| !value.is_nan())
            .map(|(age, &value)| (age, value))
    }
}

/// Iteration over a buffer of any kind. To go through a whole window use `for_each` (`fold`): the
/// kind is checked once, not at every measurement as in `next`.
enum Back<L, R> {
    List(L),
    Ring(R),
}

impl<T, L: Iterator<Item = T>, R: Iterator<Item = T>> Iterator for Back<L, R> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        match self {
            Self::List(list) => list.next(),
            Self::Ring(ring) => ring.next(),
        }
    }

    fn fold<B, F: FnMut(B, T) -> B>(self, init: B, f: F) -> B {
        match self {
            Self::List(list) => list.fold(init, f),
            Self::Ring(ring) => ring.fold(init, f),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// Minute 0 is not at the boundary of a turn: otherwise crossing the edge of the ring would not
    /// be tested.
    const START: i64 = 20_000 * CAPACITY as i64 + 700;

    fn is_ring(minutes: &Minutes) -> bool {
        matches!(minutes.0, Kind::Ring(_))
    }

    /// Number of bytes on the heap.
    fn heap(minutes: &Minutes) -> usize {
        match &minutes.0 {
            Kind::List(list) => list.capacity() * size_of::<(i32, f32)>(),
            Kind::Ring(_) => size_of::<[f32; CAPACITY]>(),
        }
    }

    /// Number of measurements in the buffer: the kind is chosen by it.
    fn known(minutes: &Minutes) -> usize {
        match &minutes.0 {
            Kind::List(list) => list.len(),
            Kind::Ring(ring) => ring.count,
        }
    }

    /// The station sends a measurement every `step` minutes for `hours` hours.
    fn send(minutes: &mut Minutes, newest: &mut i64, step: i64, hours: i64) {
        for _ in 0..hours * 60 / step {
            *newest += step;
            minutes.insert(*newest, (*newest % 97) as f32);
        }
    }

    /// A simple and slow store: both kinds are compared with it.
    #[derive(Default)]
    struct Model(BTreeMap<i64, f32>);

    impl Model {
        fn insert(&mut self, minute: i64, value: f32) {
            self.0.insert(minute, value);
            let newest = *self.0.keys().next_back().expect("not empty");
            self.0.retain(|&m, _| newest - m < CAPACITY as i64);
        }

        fn back_from(&self, to: i64, len: usize) -> Vec<(usize, f32)> {
            if self.0.keys().next_back().is_none_or(|&newest| to > newest) {
                return Vec::new();
            }
            let window = self.0.range(to - len as i64 + 1..to + 1).rev();
            window.map(|(&m, &v)| ((to - m) as usize, v)).collect()
        }
    }

    /// Random rate, gaps, late, corrected and too old measurements.
    #[test]
    fn both_kinds_answer_like_a_plain_map() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        // xorshift: the sequence is always the same.
        let mut random = move |below: i64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % below as u64) as i64
        };
        let mut minutes = Minutes::default();
        let mut model = Model::default();
        let mut newest = START;
        let (mut to_ring, mut to_list) = (0, 0);
        for phase in 0..100 {
            // Dense periods are longer: it takes 750 measurements to reach a ring.
            let (step, count) = [(1, 1800), (60, 40), (2, 900), (10, 200), (1, 700), (900, 3)]
                [usize::try_from(random(6)).expect("small")];
            for i in 0..count {
                let minute = match random(10) {
                    // A late or a corrected one; sometimes older than the buffer.
                    0 => newest - random(CAPACITY as i64 + 200),
                    _ => {
                        newest += step + i64::from(random(400) == 0) * random(300);
                        newest
                    }
                };
                let value = random(1000) as f32 * 0.1;
                let was_ring = is_ring(&minutes);
                minutes.insert(minute, value);
                model.insert(minute, value);
                assert_eq!(known(&minutes), model.0.len());
                assert!(heap(&minutes) <= size_of::<[f32; CAPACITY]>());
                if !was_ring && is_ring(&minutes) {
                    assert_eq!(known(&minutes), RING_FROM);
                }
                to_ring += u32::from(!was_ring && is_ring(&minutes));
                to_list += u32::from(was_ring && !is_ring(&minutes));
                if i % 41 != 0 && was_ring == is_ring(&minutes) {
                    continue;
                }
                for to in [newest, newest + 1, newest - random(2000)] {
                    for len in [0, 1, 60, 90, 1441, CAPACITY, CAPACITY + 100] {
                        let window = minutes.back_from(to, len);
                        assert_eq!(
                            window.collect::<Vec<_>>(),
                            model.back_from(to, len),
                            "phase {phase}, step {step}, i {i}, to newest-{}, len {len}",
                            newest - to
                        );
                        // The way `Scan::of` reads a window: `for_each` takes a different path than
                        // `next`.
                        let mut window = minutes.back_from(to, len);
                        let mut folded: Vec<_> = window.next().into_iter().collect();
                        window.for_each(|m| folded.push(m));
                        assert_eq!(folded, model.back_from(to, len));
                    }
                }
            }
        }
        assert!(to_ring > 5 && to_list > 5, "{to_ring} and {to_list}");
    }

    #[test]
    fn kind_and_memory_follow_the_station() {
        assert_eq!(size_of::<Minutes>(), 32);
        let mut minutes = Minutes::default();
        assert_eq!(heap(&minutes), 0);
        let mut newest = START;
        send(&mut minutes, &mut newest, 60, 100);
        assert!(!is_ring(&minutes));
        assert!(heap(&minutes) <= 300, "hourly: {}", heap(&minutes));
        // The station started sending more often…
        send(&mut minutes, &mut newest, 10, 50);
        assert!(!is_ring(&minutes));
        assert!(heap(&minutes) <= 1600, "10-minute: {}", heap(&minutes));
        send(&mut minutes, &mut newest, 1, 13);
        assert!(is_ring(&minutes), "750 of 1500 minutes are known");
        send(&mut minutes, &mut newest, 1, 50);
        // …and then less often: the ring stays while there are more than 600 measurements.
        send(&mut minutes, &mut newest, 10, 15);
        assert!(is_ring(&minutes));
        send(&mut minutes, &mut newest, 10, 2);
        assert!(!is_ring(&minutes));
        send(&mut minutes, &mut newest, 60, 50);
        assert!(heap(&minutes) <= 600, "hourly again: {}", heap(&minutes));
    }

    /// A station whose number of measurements is between the thresholds does not change the kind of
    /// its buffer.
    #[test]
    fn station_between_the_thresholds_keeps_its_kind() {
        // 675 measurements over 25 h: 9 minutes out of 20.
        let mut minutes = Minutes::default();
        let mut newest = START;
        let mut run = |minutes: &mut Minutes, hours: i64| {
            let mut kinds = Vec::new();
            for _ in 0..hours * 60 {
                newest += 1;
                if newest % 20 < 9 {
                    minutes.insert(newest, 1.0);
                    kinds.push(is_ring(minutes));
                }
            }
            kinds
        };
        assert!(run(&mut minutes, 100).iter().all(|ring| !ring));
        minutes.0 = match &minutes.0 {
            Kind::List(list) => Kind::Ring(Ring::from_list(list)),
            Kind::Ring(_) => unreachable!("checked above"),
        };
        assert!(run(&mut minutes, 100).iter().all(|&ring| ring));
    }

    #[test]
    fn equality_does_not_depend_on_the_kind() {
        let mut list = Minutes::default();
        for i in 0..700 {
            list.insert(START + i * 2, i as f32);
        }
        assert!(!is_ring(&list));
        let Kind::List(points) = &list.0 else {
            unreachable!("checked above")
        };
        let mut ring = Minutes(Kind::Ring(Ring::from_list(points)));
        assert_eq!(list, ring);
        assert_ne!(list, Minutes::default());
        ring.insert(START, 5.0);
        assert_ne!(list, ring);
        list.insert(START, 5.0);
        assert_eq!(list, ring);

        // The same values a minute later are different measurements.
        let mut one = Minutes::default();
        one.insert(START, 1.0);
        let mut later = Minutes::default();
        later.insert(START + 1, 1.0);
        assert_ne!(one, later);
    }
}
