#!/usr/bin/env python3
"""Prints rule events of ventus-meteo and catches up after a break.

MQTT delivers events at once, REST delivers all of them. So the script listens to MQTT and also
reads /v1/events once a minute. Only REST moves the cursor, and the cursor is kept in a file, so
the script continues where it stopped even after a restart.

If a newer event of the same station and rule has already been handled, an older one is skipped:
the state is right, but the log may lack a transition. If you need every transition, remember the
ids you have handled instead of the last id.

    pip install paho-mqtt
    python rule_events.py
"""

import json
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

API = os.environ.get("VENTUS_API", "http://localhost:8080")
MQTT_HOST = os.environ.get("VENTUS_MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("VENTUS_MQTT_PORT", "1883"))
# Both are needed only for your own rules.
KEY = os.environ.get("VENTUS_KEY")
USER, PASSWORD = os.environ.get("VENTUS_USER"), os.environ.get("VENTUS_MQTT_PASSWORD")
CURSOR_FILE = os.environ.get("VENTUS_CURSOR", "cursor.txt")
POLL_SECS = 60

lock = threading.Lock()
last_ids = {}  # (station, rule) -> id of the last event handled


def handle(event_id, station, rule, transition, observed_at, value):
    """Called for every event, from both channels."""
    with lock:
        # An id that is not newer is a repeat, or an old event that came late.
        if event_id <= last_ids.get((station, rule), ""):
            return
        last_ids[(station, rule)] = event_id
        # Your code goes here. Look at the time: after a break the event may be hours old.
        print(observed_at, station, rule, transition, value, flush=True)


def on_connect(client, _userdata, _flags, reason, _properties):
    print("MQTT:", reason, flush=True)
    client.subscribe("events/#", qos=1)
    if USER:
        client.subscribe(f"users/{USER}/events/#", qos=1)


def on_message(_client, _userdata, message):
    event = json.loads(message.payload)
    data = event["data"]
    transition = event["type"].rsplit(".", 1)[1]
    handle(event["id"], event["subject"], data["rule"], transition, event["time"], data["value"])


def read_new_events(params):
    """Reads everything after the cursor and returns the parameters of the next call."""
    while True:
        url = f"{API}/v1/events?" + urllib.parse.urlencode({**params, "limit": 1000})
        request = urllib.request.Request(url)
        if KEY:
            request.add_header("Authorization", f"Bearer {KEY}")
        with urllib.request.urlopen(request, timeout=30) as response:
            page = json.load(response)
        if page["expired"]:
            print("some events were deleted: read the current state from alerts/...", flush=True)
        for e in page["data"]:
            handle(e["id"], e["station"], e["rule"], e["transition"], e["observed_at"], e["value"])
        if page["next_after"]:
            params = {"after": page["next_after"]}
            with open(CURSOR_FILE, "w") as f:
                f.write(page["next_after"])
        if not page["has_more"]:
            return params


def start_params():
    try:
        with open(CURSOR_FILE) as f:
            return {"after": f.read().strip()}
    except FileNotFoundError:
        # The first run: only what happens from now on.
        return {"from": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
if USER:
    client.username_pw_set(USER, PASSWORD)
client.on_connect = on_connect
client.on_message = on_message
client.connect_async(MQTT_HOST, MQTT_PORT)
client.loop_start()  # reconnects by itself

params = start_params()
while True:
    try:
        params = read_new_events(params)
    except OSError as error:
        print("REST:", error, flush=True)
    time.sleep(POLL_SECS)
