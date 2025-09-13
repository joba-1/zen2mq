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
from influxdb_client import InfluxDBClient, Point, WriteOptions


mqtt_info = ('localhost', 1883)
INFLUX_URL = "http://localhost:8086"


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
            database=self.mqtt_topic_prefix
        )
        self.write_api = self.influx_client.write_api(write_options=WriteOptions(batch_size=1))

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
                            except Exception as e:
                                print(f"Error writing to InfluxDB for {url}: {e}")

                        except Exception as e:
                            print(f"Error decoding JSON from {url}: {e}")
                except Exception as e:
                    print(f"Error polling {name} at {url}: {e}")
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