import json
import random
import time
from datetime import datetime
import threading
import paho.mqtt.client as mqtt


#set endpoint and port
BROKER_HOST = "13.229.98.58"
BROKER_PORT = 8883

#set credentials, password has been congifured in Broker
USERNAME = "ubuntu"
PASSWORD = "130802"

#set Topic and publish interval
TOPIC = "CKRG123"
COMMAND_TOPIC = "CKRG123/commands"
PUBLISH_INTERVAL = 0.2  # seconds

class ScaleSimulator:
    def __init__(self):
        self.base_weight = random.uniform(0.0, 5.0)
        self.current_weight = 0.0
        self.running = True
        self.paused = True  # start paused (no periodic publishing)

    def sample_weight(self):
        if self.base_weight == 0:
            return 0.0
        jitter = random.uniform(-0.02, 0.02)
        return max(0.0, self.base_weight + jitter)

    def tare(self):
        self.base_weight = 0.0

    def set_weight(self, value: float):
        self.base_weight = max(0.0, value)

def on_connect(client, userdata, flags, rc):
    print(f"Connected with result code {rc}")
    client.subscribe(COMMAND_TOPIC)

def publish_reading(client, weight):
    payload = {"ts": datetime.utcnow().isoformat() + "Z", "weight": round(weight, 3)}
    client.publish(TOPIC, json.dumps(payload))

def publish_serialNumeber(client):
    payload = {"ts": datetime.utcnow().isoformat() + "Z", "serialNumber": "CKRG123"}
    client.publish(TOPIC, json.dumps(payload))

def on_message(client, userdata, msg):
    payload = msg.payload.decode().strip()
    sim: ScaleSimulator = userdata

    # Numeric command sets weight and starts streaming
    try:
        value = float(payload)
        sim.set_weight(value)
        sim.paused = False
        w = sim.sample_weight()
        publish_reading(client, w)
        print(f"Set weight -> {value}, publish & start streaming")
        return
    except ValueError:
        pass

    cmd = payload.upper()
    if cmd == "SI":
        # If the scale was tared (base_weight == 0), pick a new random base
        if sim.base_weight == 0:
            sim.set_weight(random.uniform(0.0, 5.0))
        w = sim.sample_weight()
        sim.current_weight = w
        sim.paused = False  # start streaming
        publish_serialNumeber(client)
        publish_reading(client, w)
        print(f"Command SI -> publish serial and start streaming {w}")
    elif cmd == "Z":
        sim.tare()
        sim.paused = False  # keep streaming zeros
        publish_reading(client, 0.0)
        print("Command Z -> tare to zero, publish 0, start streaming zeros")
    elif cmd == "STOP":
        sim.paused = True
        print("Command STOP -> pause periodic publishing")
    elif cmd == "START":
        sim.paused = False
        print("Command START -> resume periodic publishing")
    else:
        print(f"Ignored command: {payload}")

def publisher(client: mqtt.Client, sim: ScaleSimulator):
    while sim.running:
        if not sim.paused:
            w = sim.sample_weight()
            sim.current_weight = w
            publish_reading(client, w)
        time.sleep(PUBLISH_INTERVAL)

def main():
    sim = ScaleSimulator()
    client = mqtt.Client(userdata=sim)
    client.username_pw_set(USERNAME, PASSWORD)
    client.on_connect = on_connect
    client.on_message = on_message

    client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)

    pub_thread = threading.Thread(target=publisher, args=(client, sim), daemon=True)
    pub_thread.start()

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        sim.running = False
        client.disconnect()

if __name__ == "__main__":
    main()