# 0010: API keys, and private rules that look as if they did not exist

- Status: accepted
- Date: 2026-12-13

## Context

Measurements are open to everybody. Rules of a user are private: they can tell where somebody lives or works.

## Decision

- Measurements, stations and events of built-in rules need no key.
- A user has keys of 256 random bits, valid for up to 366 days. The administrator creates them with a command.
  Only a hash is stored.
- **A rule of somebody else is answered like one that does not exist**: 404, never 403. The owner is part of
  every query.
- Messages for a user are in `users/{name}/...`, and the broker lets only that user read them.
- Rules are checked only while their owner has a valid key, and 30 minutes longer.

## Alternatives

- A slow hash, as for passwords: it protects weak secrets, and a random key is not weak.
- Creating keys over HTTP: one more way in for an attacker, and rarely needed.
- 403 for rules of others: it would confirm that the rule exists.

## Consequences

- The password of MQTT is separate from the key. To take access away, the administrator has to act in two
  places.
- A user who forgets to renew the key gets no more events. This is intended: otherwise rules of people who
  have left would be checked forever.
