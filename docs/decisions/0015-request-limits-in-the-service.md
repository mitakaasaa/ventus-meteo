# 0015: The service itself limits requests

- Status: accepted
- Date: 2026-12-26

## Context

Anybody may read measurements without a key. The service has 5 connections to the database, and one client
that asks for history without a pause could take them all.

## Decision

- Without a key an address may send 60 requests a minute, with a key a user may send 600. History counts as 5.
  60 is enough to read the whole network, about 20 pages, once a minute.
- The whole allowance may be used at once and refills evenly.
- Every request with a key looks the key up. A wrong key is a 401 everywhere, also where no key is needed.
- Wrong keys have an allowance of their own for each address. When it is used up, the database is not asked.
- If the database does not answer, a request with a key counts as one without: current values must not depend on
  the database.
- `X-Forwarded-For` is believed only from proxies named in the settings.
- One task owns the counters, in memory. `/healthz` and `/openapi.json` have no limit.
- `/v1/logout` takes nothing from the allowance of the user: whoever uses it up with a stolen key must not keep
  the owner from revoking the key.

## Alternatives

- A limit in the proxy: Caddy needs a plugin for it, and a proxy does not know users, only keys.
- Counters in the database: a write for every request, to protect the database.
- Remembering valid keys: fewer queries, but a revoked key would work for some time longer.

## Consequences

- After a restart everybody has a full allowance.
- Behind a proxy that is not named in the settings, all clients share one limit. The log warns about it
  if the proxy is on the same host or in a private network.
- A valid key is refused while its address has used up the allowance for wrong keys.
- At most 100,000 clients are counted at once. In an attack from more addresses, the rest are not limited;
  only something in front of the service can help there.
