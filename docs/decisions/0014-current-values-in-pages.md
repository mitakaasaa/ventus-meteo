# 0014: Current values of the whole network come in pages

- Status: accepted
- Date: 2026-12-20

## Context

`/v1/current` without parameters returned all stations at once: 11.5 MB for 30,000 stations. The processor
puts the answer together, and for up to 140 ms it could do nothing else. Other requests waited.

## Decision

A page has 100 stations by default and at most 1,000. The next one starts after `next_after`. Whoever needs
everything all the time subscribes to `weather/#`.

## Alternatives

- A copy of all values for the API: more memory, and always a little old.
- Smaller pages: every request has a fixed price, and the whole network would need thousands of them.

## Consequences

- 99 % of the requests for one station take 4 ms instead of 59, while others read the whole network.
- Reading the whole network takes a client longer: 236 ms instead of 151.
- Stations are sorted by the bytes of their ids: `msc-10` comes before `msc-9`.
