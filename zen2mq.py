#!/usr/bin/python3
"""
listen for zendure mdns services and publish them to a mqtt broker
"""

from zeroconf import Zeroconf, ServiceBrowser
import threading
import time
import requests
import json


class ServicePoller:
    def __init__(self):
        self.services = {}
        self.running = False
        self.thread = None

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

    def poll_services(self):
        while self.running:
            for name, (address, port) in self.services.items():
                url = f"http://{address}:{port}/properties/report"
                try:
                    response = requests.get(url, timeout=2)
                    print(f"Polled {name} at {url}: {response.status_code}")
                    if response.status_code == 200:
                        try:
                            data = response.json()
                            print(json.dumps(data, indent=2))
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
            # Add to poller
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


poller = ServicePoller()
poller.start()
zeroconf = Zeroconf()
listener = ServiceListener(zeroconf)
browser = ServiceBrowser(zeroconf, "_services._dns-sd._udp.local.", listener)

try:
    input("Press enter to exit...\n")
finally:
    poller.stop()
    zeroconf.close()