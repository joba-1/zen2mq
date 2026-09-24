#!/usr/bin/python3
"""
Listen for zendure mdns services and poll them once every second
Publish results to a mqtt broker and to an influxdb
"""

from zeroconf import Zeroconf, ServiceBrowser
import threading
import time
import requests
import json
import paho.mqtt.client as mqtt
import os
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

# NOTE on log flooding: with SYNCHRONOUS writes the influxdb_client library emits
# nothing at the default WARNING level when a write fails (its only message is a
# logging.debug in exceptions.py, suppressed unless root logging is set to DEBUG).
# So the only per-outage output is our own prints below, which are throttled to
# state transitions (first failure / recovery / giving-up-and-exiting).


# Service aliases, never host names or IPs; the environment overrides them.
mqtt_info = (os.environ.get("ZEN2MQ_MQTT_HOST", "mqtt"), int(os.environ.get("ZEN2MQ_MQTT_PORT", "1883")))
INFLUX_URL = os.environ.get("ZEN2MQ_INFLUX_URL", "http://influx:8086")
# Exit (so systemd restarts us with a fresh client) after this many
# consecutive failed InfluxDB writes. At ~1 write/s per device this tolerates a
# brief influxd restart but recovers from a persistently wedged client/server.
INFLUX_MAX_CONSEC_FAILURES = 60
# Log a failing poll on the first failure and then only every Nth, so a device
# that is off or refusing connections cannot flood the journal at 1 line/s.
POLL_LOG_EVERY = 300


class ServicePoller:
    def __init__(self):
        self.services = {}
        self.running = False
        self.thread = None
        self.mqtt_client = None
        self.mqtt_topic_prefix = os.path.splitext(os.path.basename(__file__))[0]
        self.influx_client = InfluxDBClient(
            url=INFLUX_URL,
            org=self.mqtt_topic_prefix,
            database=self.mqtt_topic_prefix,
            timeout=3000  # ms; keep a hung influxd from stalling the poll/MQTT loop
        )
        # Synchronous writes so failures raise here (and are caught in
        # poll_services) instead of being swallowed by a background batch thread
        # that can wedge on a dead connection and never recover.
        self.write_api = self.influx_client.write_api(write_options=SYNCHRONOUS)
        self.influx_fail_count = 0
        self.poll_fail_counts = {}

    def set_mqtt_client(self, client):
        self.mqtt_client = client

    def add_service(self, name, address, port):
        self.services[name] = (address, port)

    def remove_service(self, name):
        if name in self.services:
            del self.services[name]

    def start(self):
        if not self.running:
            self.running = True
            self.thread = threading.Thread(target=self.poll_services, daemon=True)
            self.thread.start()

    def stop(self):
        self.running = False
        if self.thread:
            self.thread.join()
        self.influx_client.close()

    def handle_mqtt(self, topics, data):
        if self.mqtt_client:
            topic = f"{self.mqtt_topic_prefix}/{'/'.join(topics)}"
            self.mqtt_client.publish(topic, json.dumps(data))

    def handle_influxdb(self, product, sn, data):
        points = []
        product = data.get("product", product)
        sn = data.get("sn", sn)
        # If data contains "meterType", store each key as a field
        if "meterType" in data:
            point = Point(product).tag("product", sn)
            for k, v in data.items():
                if isinstance(v, (int, float, str)):
                    point.field(k, v)
            points.append(point)
        # If data contains "properties", store each key of properties as a field
        if "properties" in data:
            point = Point(product).tag("product", sn)
            for k, v in data["properties"].items():
                if k != "ts" and isinstance(v, (int, float, str)):
                    point.field(k, v)
            points.append(point)
        # If data contains "packData", store each list entry in measurement "packs"
        if "packData" in data and isinstance(data["packData"], list):
            for pack in data["packData"]:
                if isinstance(pack, dict):
                    pack_point = Point("Packs") \
                        .tag("product", product) \
                        .tag("product_sn", sn) \
                        .tag("pack_sn", pack["sn"])
                    for k, v in pack.items():
                        if k != "sn" and isinstance(v, (int, float, str)):
                            pack_point.field(k, v)
                    points.append(pack_point)
        # Write all points
        if points:
            self.write_api.write(self.mqtt_topic_prefix, record=points)

    def poll_services(self):
        while self.running:
            for name, (address, port) in self.services.items():
                url = f"http://{address}:{port}/properties/report"
                try:
                    response = requests.get(url, timeout=2)
                    # Report recovery once, then reset.
                    if self.poll_fail_counts.get(url):
                        print(f"Polling {url} recovered after "
                              f"{self.poll_fail_counts[url]} failures", flush=True)
                        self.poll_fail_counts[url] = 0
                    if response.status_code == 200:
                        try:
                            data = response.json()

                            zendure_index = name.find("._zendure")
                            if zendure_index != -1:
                                name = name[:zendure_index]

                            topics = name.split('-')

                            try:
                                self.handle_mqtt(topics, data)
                            except Exception as e:
                                print(f"Error publishing to MQTT for {url}: {e}")

                            try:
                                self.handle_influxdb(topics[1], topics[2], data)
                                # Report recovery once, then reset.
                                if self.influx_fail_count:
                                    print(f"InfluxDB writes recovered after "
                                          f"{self.influx_fail_count} failures", flush=True)
                                    self.influx_fail_count = 0
                            except Exception as e:
                                self.influx_fail_count += 1
                                # Log only on transitions, not every failed write,
                                # so an outage doesn't flood the journal.
                                if self.influx_fail_count == 1:
                                    print(f"Error writing to InfluxDB for {url}: {e}",
                                          flush=True)
                                if self.influx_fail_count >= INFLUX_MAX_CONSEC_FAILURES:
                                    print(f"InfluxDB writes failing persistently "
                                          f"({self.influx_fail_count}x); exiting for "
                                          f"systemd restart", flush=True)
                                    os._exit(1)

                        except Exception as e:
                            print(f"Error decoding JSON from {url}: {e}")
                except Exception as e:
                    count = self.poll_fail_counts.get(url, 0) + 1
                    self.poll_fail_counts[url] = count
                    # Log only on transitions and then rarely, so an offline
                    # device does not flood the journal once per second.
                    if count == 1 or count % POLL_LOG_EVERY == 0:
                        print(f"Error polling {name} at {url} ({count}x): {e}",
                              flush=True)
            time.sleep(1)


class ServiceListener:
    def __init__(self, zeroconf):
        self.zeroconf = zeroconf
        self.browsers = {}

    def add_service(self, zeroconf, type, name):
        # Only start browser for service types containing '_zendure'
        if "_zendure" in name:
            print(f"Discovered service type: {name}")
            if name not in self.browsers:
                self.browsers[name] = ServiceBrowser(zeroconf, name, InstanceListener())

    def remove_service(self, zeroconf, type, name):
        if "_zendure" in name:
            print(f"Service {name} removed")

    def update_service(self, zeroconf, type, name):
        if "_zendure" in name:
            print(f"Service {name} updated")


class InstanceListener:
    def add_service(self, zeroconf, type, name):
        info = zeroconf.get_service_info(type, name)
        if info:
            print(f"Instance {name} added of type {type}")
            print(f"  Address: {info.parsed_addresses()}")
            print(f"  Port: {info.port}")
            print(f"  Properties: {info.properties}")
            addresses = info.parsed_addresses()
            if addresses:
                print(f"add service {addresses[0]}") 
                poller.add_service(name, addresses[0], info.port)
        else:
            print(f"Instance {name} added, but no info available yet.")

    def remove_service(self, zeroconf, type, name):
        print(f"Instance {name} removed")

    def update_service(self, zeroconf, type, name):
        info = zeroconf.get_service_info(type, name)
        if info:
            print(f"Instance {name} updated of type {type}")
            print(f"  Address: {info.parsed_addresses()}")
            print(f"  Port: {info.port}")
            print(f"  Properties: {info.properties}")
            addresses = info.parsed_addresses()
            if addresses:
                poller.add_service(name, addresses[0], info.port)
        else:
            print(f"Instance {name} updated, but no info available yet.")


mqtt_host, mqtt_port = mqtt_info
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
mqtt_client.connect(mqtt_host, mqtt_port)
mqtt_client.loop_start()

poller = ServicePoller()
poller.set_mqtt_client(mqtt_client)
poller.start()
print("Started Zendure service poller for MQTT publishing on topic prefix:", poller.mqtt_topic_prefix)

# hack, while sf800pro zeroconf doesn't work
poller.add_service('Zendure-solarFlow800Pro-EOA1NHN3N233827._zendure._tcp.local.', 'zendure', 80)

zeroconf = Zeroconf()
listener = ServiceListener(zeroconf)
browser = ServiceBrowser(zeroconf, "_services._dns-sd._udp.local.", listener)

try:
    while True:
        time.sleep(0.1)
except KeyboardInterrupt:
    print("Shutting down...")
finally:
    poller.stop()
    mqtt_client.loop_stop()
    mqtt_client.disconnect()
    zeroconf.close()
