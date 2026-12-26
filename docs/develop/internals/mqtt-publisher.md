# How messages reach the broker

Code: `crates/events/src/outbox.rs` (what to send and in which order) and `publisher.rs` (the connection). The
comments at the top of both files are the full description. The format of the messages is in
[MQTT topics and messages](../../reference/mqtt.md) and `message.rs`.

## The queue

- **States** (`weather/...`, `alerts/...`) are replaced by newer ones while they wait. The memory is limited
  by the number of stations, however long the broker is down.
- **Events** are not replaced, except those of a [catch-up](catching-up.md#mqtt-during-a-catch-up). While the
  broker is down, 10,000 of them are kept, and the oldest are dropped first. While it works there is no limit.
- The order is status, events, states of rules, values, mark.

## After a connection breaks

What was sent just before may not have arrived, and a restarted broker may have lost what it kept. Sending
everything again after every short break would bring every client hundreds of thousands of repeats. So once a
minute the publisher puts a **mark** into `status/{client_id}/sync`: everything sent before it has arrived,
since the broker works through a connection in order. After connecting it reads the mark:

| Mark at the broker | What is sent again |
|---|---|
| ours | what was sent after it |
| an older one: the broker came up from an old copy on disk | what was sent after that one |
| of another run, no answer in 5 s, or the session was lost | everything |
| none | everything, and also stations known only from the database |

The mark is read over a second, short connection (`{client id}-sync`). A subscription on the main one would
take a packet id among the unconfirmed messages, and events would be sent again in the wrong order.

One case is not covered: the broker was down, and the service was restarted meanwhile. Values that arrived
more than 10 minutes before the stop are sent only with the next report of the station.

If you delete retained messages at the broker by hand, delete the mark too. Otherwise they do not come back.

## Events until they are confirmed

An event is ours until the broker has confirmed it (PUBACK). `rumqttc` sends unconfirmed messages again, but
there are two traps, and `drive` in `publisher.rs` deals with them:

- if the broker has lost the session, `rumqttc` throws its unconfirmed messages away. They are taken out
  before and sent again with the same `id`;
- after a break `rumqttc` sends everything from its queue past the limit of unconfirmed messages, and events
  overwrite each other without a word. So everything that was not sent yet is taken back.

Not covered: a crash of the service with events in memory, and a crash of the broker after it has confirmed
them.

## Stop

The publisher sends what it has (at most 3 s), then `offline`, then DISCONNECT, and **reads the connection
until the broker closes it**. Closing at once with unread confirmations makes Linux reset the connection, and
the broker then throws away the last messages. If the service dies, the broker publishes `offline` itself
(Last Will).

## Client id

The connection uses the name and a hash of login and password. The broker disconnects the old client when a
new one has the same id, no matter who it is, and Mosquitto cannot forbid that without also closing anonymous
reading. A hash and not a random number, so that a restart replaces the old connection. Otherwise its late
Last Will would say `offline`.

## Settings of the broker

`max_queued_messages` in `deploy/mosquitto.conf` has to hold all retained messages: at a subscription they go
through the same queue. With the default of 1,000 a client got 1,040 of 7,209, without an error. When the
queue is full Mosquitto drops **new** messages, not old ones.
