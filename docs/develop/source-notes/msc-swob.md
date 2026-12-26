# MSC SWOB (Canada)

Environment Canada, OGC API: `https://api.weather.gc.ca/collections/swob-realtime/items`. No key, no published
limit. Code: `crates/collector/src/msc_swob/`.

About 380 stations report every minute, the others once an hour. The delay of one-minute reports is about 30 s
for half of them and 4–5 min for 99 %.

## Requests

- The filter `datetime` works on the time of measurement. So the poll asks for a window that overlaps the
  previous one (12 minutes) and drops reports it has already seen, by `id`. Without the overlap late reports
  would be lost.
- `limit` is at most 10,000. The last page has no link `next`, and this is the only reliable sign of the end.
- The archive is the same request with `datetime=from/to`, both ends included, for 29 days. 20 minutes of the
  network are 7,500–9,500 reports and take 3–5 s.
- Records are parsed one by one. A single broken record must not cost the data of the whole network while it
  is in the window.

## Late hourly reports

A quarter of the reports for the full hour come later than the poll window: 351 of about 1,450 stations always
do, usually by 14–48 minutes, and at night some come 3–11 hours late.

So every 5 minutes a second request asks for the last day up to the beginning of the window, newest processed
first (`sortby=-processed_date_tm`), until it meets a report processed before the previous request. It is
usually one page.

- The API has no filter by processing time. The parameter `filter` is ignored silently and returns an empty
  answer.
- A window of an hour would cost five times more traffic and would still miss the night.
- The place reached (`Late::since`) moves only after success. After a long failure it catches up in pieces of
  15 minutes. More than a day behind is given up with a warning.
- The place is not saved in the database: what was not caught up before a stop is lost.

Check for one full hour: 1,274 stations of 1,274 arrived, 244 of them late.

## Values

- **Units** are in the field `<element>-uom`. Convert by it. An unknown unit means that the value is dropped.
- **Quality** is in `<element>-qa`: 100 passed, 20 inconsistent, 15 warning, 10 doubtful, 0 error, −1 missing,
  −10 suppressed. Only 100 is accepted, and so is a missing flag: in one-minute reports the computed elements
  (dew point, wind, precipitation) never have one, because their inputs were checked already.
- **`<element>-data_flag`** is not requested. It would add 5 % to the answer for each element, and only code 4
  (incomplete) matters, for precipitation. It was tried: a station that lost one minute carries the flag for a
  whole hour, and dropping its values left it without precipitation for that hour. The accepted sums are a
  little too low.
- **Precipitation `pcpn_amt_pst1hr`** means two things. In one-minute reports (`-minute-` in the `id`) it is a
  sliding sum for an hour. Elsewhere it is the sum since the full hour, so it is right only at HH:00, and in
  an extra report just after it is 0. Such values are dropped (`ValueDrop::PartialHour`).
- Pressure at sea level comes only in hourly reports.
- Some records are dated in the future. A station whose clock is more than 5 minutes fast is accepted late and
  with its wrong time.
