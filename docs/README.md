# ventus-meteo documentation

ventus-meteo collects current measurements of weather stations from open sources, converts them to
the same units, and serves them over REST and MQTT. It also watches the values and tells you when
something starts or ends: frost, fog, strong wind, or a rule of your own.

## Guides

| I want to | Page |
|---|---|
| run the service on my computer and get the first value | [Get your first measurement](guide/quick-start.md) |
| know the weather now | [Read current values](guide/read-current-values.md) |
| know what the weather was | [Read history](guide/read-history.md) |
| receive values without polling | [Subscribe to live data](guide/subscribe-to-live-data.md) |
| know when frost, fog or strong wind starts | [React to weather events](guide/react-to-events.md) |
| set my own condition | [Create your own rule](guide/create-a-rule.md) |
| find out whether a station can be trusted | [Check a station](guide/check-a-station.md) |
| show the data to other people | [Credit the data sources](guide/credit-the-sources.md) |
| understand an error | [Troubleshooting](guide/troubleshooting.md) |

## Run your own server

| I want to | Page |
|---|---|
| install the service on a server | [Install on a server](operate/install.md) |
| install new versions with a button on GitHub | [Deploy from GitHub](operate/deploy-from-github.md) |
| let people create rules | [Give people access](operate/manage-users.md) |
| change frost, fog and strong wind, or add a rule for everybody | [Change the rules for everybody](operate/change-system-rules.md) |
| not lose data, install a new version | [Back up and upgrade](operate/back-up-and-upgrade.md) |
| know whether it works, fix it when it does not | [Watch the service and fix problems](operate/troubleshooting.md) |

## Work on the code

| I want to | Page |
|---|---|
| build, run and test the project | [Set up for development](develop/set-up.md) |
| understand how it is built | [Architecture](develop/architecture.md) |
| connect another weather network | [Add a data source](develop/add-a-source.md) |
| know how much it can take | [Test under load](develop/load-testing.md), [Performance](develop/internals/performance.md) |
| know the exact behaviour of rules, catching up, storage, MQTT or the monitor | [How the difficult parts work](develop/internals/README.md) |
| change the adapter of a source | [Notes on the sources](develop/source-notes/README.md) |
| report a problem or send a change | [Contributing](../CONTRIBUTING.md) |
| know why it is built this way | [Decisions](decisions/README.md) |

## Reference

- [MQTT topics and messages](reference/mqtt.md)
- [Roadmap](roadmap.md): what is missing and planned
- [Data sources](reference/sources.md): countries, how often data comes, licences
- [Settings](reference/settings.md): all environment variables of the service
- REST API: every running service describes itself in `GET /openapi.json`. Open that file in any
  OpenAPI viewer to see all parameters, fields and units.

## Words used here

- **Station**: a place where measurements are made. Every station has an id such as `msc-1096453`.
- **Source**: the organisation or network that the measurements come from, such as `msc-swob`.
- **Metric**: one measured quantity, such as `temperature`.
- **Rule**: a condition that the service checks, such as "temperature below 0 °C".
- **Event**: a message that a rule has started or ended at a station.
