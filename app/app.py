import os
import json
import time

from flask import Flask, jsonify, render_template
import paho.mqtt.client as mqtt
import pymongo
import pymysql
from neo4j import GraphDatabase

app = Flask(__name__)


MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017/")
MONGO_DB_NAME = os.getenv("MONGO_DB", "iot_bigdata")

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_USER = os.getenv("MYSQL_USER", "iot_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "iot_pass")
MYSQL_DB = os.getenv("MYSQL_DB", "iot_bigdata")

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "iot_neo4j_pass")

TOPIC_TEMPERATURE = "iot/temperature"
TOPIC_HUMIDITY = "iot/humidity"
TOPIC_AIR_QUALITY = "iot/air_quality"
TOPIC_NETWORK_STATUS = "iot/network/status"




mongo_client = pymongo.MongoClient(MONGO_URI)
mongo_db = mongo_client[MONGO_DB_NAME]
air_quality_collection = mongo_db["air_quality_readings"]


mysql_conn = None
for attempt in range(10):
    try:
        mysql_conn = pymysql.connect(
            host=MYSQL_HOST,
            user=MYSQL_USER,
            password=MYSQL_PASSWORD,
            database=MYSQL_DB,
            autocommit=True,
        )
        print("Connected to MySQL")
        break
    except Exception as e:
        print(f"MySQL attempt {attempt + 1} failed: {e}")
        time.sleep(3)

if mysql_conn:
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_readings (
                id INT AUTO_INCREMENT PRIMARY KEY,
                temperature FLOAT,
                humidity FLOAT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )


neo4j_driver = None
for attempt in range(10):
    try:
        neo4j_driver = GraphDatabase.driver(
            NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD)
        )
        neo4j_driver.verify_connectivity()
        print("Connected to Neo4j")
        break
    except Exception as e:
        print(f"Neo4j attempt {attempt + 1} failed: {e}")
        neo4j_driver = None
        time.sleep(5)


def get_neo4j_driver():
    """Lazily (re)connect to Neo4j on demand.

    Neo4j's first-run initialization can take longer than the app's other
    dependencies, so if the startup loop above gave up too early (or the
    connection later drops), this retries on the next message/request
    instead of leaving neo4j_driver stuck at None forever.
    """
    global neo4j_driver
    if neo4j_driver is not None:
        return neo4j_driver
    try:
        driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
        driver.verify_connectivity()
        neo4j_driver = driver
        print("Connected to Neo4j (lazy reconnect)")
    except Exception as e:
        print(f"Neo4j still unavailable: {e}")
        neo4j_driver = None
    return neo4j_driver


def upsert_network_status(record):
    driver = get_neo4j_driver()
    if not driver:
        return
    query = """
    MERGE (d:Device {id: $device_id})
    MERGE (g:Gateway {id: $gateway_id})
    MERGE (d)-[r:CONNECTED_TO]->(g)
    SET d.rssi = $rssi,
        d.status = $status,
        d.last_seen = timestamp()
    """
    with driver.session() as session:
        session.run(
            query,
            device_id=record["device_id"],
            gateway_id=record["gateway_id"],
            rssi=record["rssi"],
            status=record["status"],
        )



latest_data = {
    "temperature": 0.0,
    "humidity": 0.0,
    "air_quality": 0.0,
}




def on_connect(client, userdata, flags, rc):
    print("MQTT connected")
    client.subscribe("iot/#")


def on_message(client, userdata, msg):
    global latest_data
    try:
        topic = msg.topic

        if topic == TOPIC_TEMPERATURE:
            value = float(msg.payload.decode())
            latest_data["temperature"] = value
            _write_to_mysql()

        elif topic == TOPIC_HUMIDITY:
            value = float(msg.payload.decode())
            latest_data["humidity"] = value
            _write_to_mysql()

        elif topic == TOPIC_AIR_QUALITY:
            value = float(msg.payload.decode())
            latest_data["air_quality"] = value
            air_quality_collection.insert_one(
                {"air_quality": value, "recorded_at": time.time()}
            )

        elif topic == TOPIC_NETWORK_STATUS:
            record = json.loads(msg.payload.decode())
            upsert_network_status(record)

        print(f"Handled {topic} -> {latest_data}")

    except Exception as e:
        print(f"Error in on_message: {e}")


def _write_to_mysql():
    if not mysql_conn:
        return
    with mysql_conn.cursor() as cursor:
        cursor.execute(
            "INSERT INTO sensor_readings (temperature, humidity) VALUES (%s, %s)",
            (latest_data["temperature"], latest_data["humidity"]),
        )


mqtt_client = mqtt.Client()
mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message

for attempt in range(10):
    try:
        mqtt_client.connect(MQTT_HOST, MQTT_PORT, 60)
        break
    except Exception as e:
        print(f"MQTT connect attempt {attempt + 1} failed: {e}")
        time.sleep(2)

mqtt_client.loop_start() 





@app.route("/health")
def health():
    """Reports live connection status for each backing store — useful for
    checking why a panel on the dashboard might be empty."""
    mysql_ok = False
    if mysql_conn:
        try:
            mysql_conn.ping(reconnect=False)
            mysql_ok = True
        except Exception:
            mysql_ok = False

    mongo_ok = False
    try:
        mongo_client.admin.command("ping")
        mongo_ok = True
    except Exception:
        mongo_ok = False

    neo4j_ok = get_neo4j_driver() is not None

    return jsonify({"mysql": mysql_ok, "mongodb": mongo_ok, "neo4j": neo4j_ok})


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/data")
def data():
    return jsonify(latest_data)


@app.route("/network")
def network():
    """Returns the device/gateway topology graph from Neo4j."""
    driver = get_neo4j_driver()
    if not driver:
        return jsonify({"nodes": [], "edges": []})

    nodes = {}
    edges = []
    query = """
    MATCH (d:Device)-[r:CONNECTED_TO]->(g:Gateway)
    RETURN d.id AS device_id, d.rssi AS rssi, d.status AS status,
           g.id AS gateway_id
    """
    with driver.session() as session:
        result = session.run(query)
        for row in result:
            nodes[row["device_id"]] = {
                "id": row["device_id"],
                "label": row["device_id"],
                "group": "device",
                "rssi": row["rssi"],
                "status": row["status"],
            }
            nodes[row["gateway_id"]] = {
                "id": row["gateway_id"],
                "label": row["gateway_id"],
                "group": "gateway",
            }
            edges.append({"from": row["device_id"], "to": row["gateway_id"]})

    return jsonify({"nodes": list(nodes.values()), "edges": edges})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
