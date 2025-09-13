# Zen2Mq - Send Zendure Device Info To Mqtt and InfluxDB

Discovers Zendure devices in the local network via mDNS / zeroconf protocol.
Polls each device once every second and writes the data to an mqtt broker and an influxdb database.

My Zendure inverter already can be configured to publish to an mqtt broker out of the box. Two reasons why I wrote this anyways:
* The D0 power meter data is not included (or I don't know how to configure it).
* The publish interval is a bit long - couldn't figure out why some values seen in the app take a long time to show up

It currently works for the JSON I get from my SolarFlow 800 Pro with battery packs and my D0 power meter.
Shouldn't be hard to adapt to other devices.

## Preparation

* install and start influxdb and mqtt broker
* install python with modules for zeroconf, requests, paho_mqtt, influxdb_client
* adapt the service file to use your user or a system user

```
influx -execute 'create database zen2mq'
cp zen2mq.py ~/bin/
sudo cp -av zen2mq.service /etc/systemd/system
sudo systemctl daemon-reload
sudo systemctl enable --now zen2mq
```

## Subscribe

see messages coming in in real time

```
mosquitto_sub -v -t 'zen2mq/#'
```

## Queries

query historic data from influxdb

```
influx -database zen2mq -execute 'show measurements'
influx -precision rfc3339 -database zen2mq -execute 'select * from solarFlow800Pro order by time desc limit 3'
influx -precision rfc3339 -database zen2mq -execute 'select * from Packs order by time desc limit 3'
influx -precision rfc3339 -database zen2mq -execute 'select * from MeterReader order by time desc limit 3'
```

## Ideas

* use authentication for mqtt and influxdb so they can run on other hosts
* configure mqtt, influxdb and poll interval via environment variables
* put that data in a grafana dashboard... :)