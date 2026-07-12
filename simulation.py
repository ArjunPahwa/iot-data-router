
import os
import json
import time
import random
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))

TOPIC_TEMPERATURE = "iot/temperature"
TOPIC_HUMIDITY = "iot/humidity"
TOPIC_AIR_QUALITY = "iot/air_quality"
TOPIC_NETWORK_STATUS = "iot/network/status"


DEVICES = [
    {"device_id": "sensor-01", "gateway_id": "gateway-A"},
    {"device_id": "sensor-02", "gateway_id": "gateway-A"},
    {"device_id": "sensor-03", "gateway_id": "gateway-B"},
    {"device_id": "sensor-04", "gateway_id": "gateway-B"},
]

client = mqtt.Client()


def generate_sensor_data():
    return {
        "temperature": round(random.uniform(20.0, 30.0), 2),
        "humidity": round(random.uniform(30.0, 70.0), 2),
        "air_quality": round(random.uniform(10.0, 100.0), 2),
    }


def generate_network_status(device):
    return {
        "device_id": device["device_id"],
        "gateway_id": device["gateway_id"],
        "rssi": random.randint(-90, -40),  
        "status": random.choices(["online", "degraded"], weights=[9, 1])[0],
        "timestamp": time.time(),
    }


def try_connect():
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, 60)
            print(f"Connected to MQTT broker at {MQTT_HOST}:{MQTT_PORT}")
            return
        except Exception as e:
            print(f"Connection failed: {e}, retrying in 5s...")
            time.sleep(5)


def main():
    try_connect()
    client.loop_start()

    try:
        while True:

            data = generate_sensor_data()

            client.publish(TOPIC_TEMPERATURE, str(data["temperature"]))
            print(f"Published: {TOPIC_TEMPERATURE} = {data['temperature']}")

            client.publish(TOPIC_HUMIDITY, str(data["humidity"]))
            print(f"Published: {TOPIC_HUMIDITY} = {data['humidity']}")

            client.publish(TOPIC_AIR_QUALITY, str(data["air_quality"]))
            print(f"Published: {TOPIC_AIR_QUALITY} = {data['air_quality']}")


            for device in DEVICES:
                status = generate_network_status(device)
                client.publish(TOPIC_NETWORK_STATUS, json.dumps(status))
                print(f"Published: {TOPIC_NETWORK_STATUS} = {status}")

            time.sleep(5)
    except KeyboardInterrupt:
        print("Simulation stopped")
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
