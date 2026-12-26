# WIS 2.0 (Austria and Serbia)

The exchange system of the WMO: MQTT with TLS at `globalbroker.meteo.fr:8883`. The login `everyone` is the
same for all. Code: `crates/collector/src/wis2.rs`.

By default: Austria (`at-geosphere`, 138 stations, a second way besides
[geosphere](national-networks.md#geosphere-austria)) and Serbia (`rs-rhmz`, 27). Any European centre can be
added in `WEATHERD_WIS2_CENTRES`. Reports of stations outside Europe are dropped and counted as `foreign` in
`poll done`. Reports come once an hour.

- **This is a subscription, not polling.** A task of its own holds the connection and puts messages into a
  channel (10,000, the rest is dropped with a warning). `poll` only takes what has collected there, so the
  rest of the collector does not notice the difference. Without a connection `poll` first returns what has
  arrived and then reports `Disconnected`.
- An empty poll between the hours is normal. `NoData` is reported when the subscription has lasted longer than
  the window (2 hours) without a report.
- **There is no archive.** What comes while the service or the connection is down is lost. The hours of Serbia
  are also in `dwd-synop`, and those of Austria in `geosphere`.
- A report is BUFR inside the message, and the decoder is that of [SYNOP](dwd-synop.md). About 6 copies come
  from different caches of the WMO.
- A message without content is **not** downloaded from the address inside it: the address comes from somebody
  else's server. These centres always send the content.
- Only the section `core` is used, the open data of the WMO.
- The data set of Austria is called `synop-at-test` and may be renamed. That is why the subscription is for
  the whole centre.
- Each connection is a new client. After a break `rumqttc` still has events of the old connection, and an old
  answer to the subscription was once taken for the new one.
- Certificates are checked with `rustls-platform-verifier`, as in `reqwest`. The setup inside `rumqttc` panics
  if the system certificates cannot be read.

Serbia also has a web page with data every 10 minutes. No terms of use were found, so it is not used.
