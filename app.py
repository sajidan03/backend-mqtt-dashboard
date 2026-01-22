from flask import Flask, jsonify, request
from flask_cors import CORS
import paho.mqtt.client as mqtt
import json
import threading
import time
from datetime import datetime
import ssl

app = Flask(__name__)
CORS(app)

# Konfigurasi HiveMQ Cloud (SSL/TLS)
MQTT_BROKER = "d76c79eda9fe4d37971d86d00d00c2a9.s1.eu.hivemq.cloud"
MQTT_PORT = 8883
MQTT_USERNAME = "sajidan"
MQTT_PASSWORD = "Sajidan3528"

# Topik MQTT (tanpa slash di depan)
TOPIC_CONTROL_RELAY = "control/relay"
TOPIC_MONITOR_SUHU = "monitor/suhu"
TOPIC_MONITOR_MAGNET = "monitor/magnet"

latest_sensor_data = {
    "temperature": 0,
    "humidity": 0,
    "magnet_status": 0,
    "timestamp": None
}

relay_status = {
    "relay1": False,
    "relay2": False,
    "timestamp": None
}

# MQTT Callbacks
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✓ MQTT Connected to HiveMQ Cloud")
        print(f"  Broker: {MQTT_BROKER}:{MQTT_PORT}")
        # Subscribe ke semua topik yang diperlukan
        client.subscribe(TOPIC_MONITOR_SUHU)
        client.subscribe(TOPIC_MONITOR_MAGNET)
        client.subscribe(TOPIC_CONTROL_RELAY)
        print(f"  Subscribed to topics:")
        print(f"    - {TOPIC_MONITOR_SUHU}")
        print(f"    - {TOPIC_MONITOR_MAGNET}")
        print(f"    - {TOPIC_CONTROL_RELAY}")
    else:
        print(f"✗ MQTT Connection failed: {mqtt.connack_string(rc)}")

def on_disconnect(client, userdata, rc):
    if rc != 0:
        print(f"✗ MQTT Unexpected disconnection. Trying to reconnect...")

def on_message(client, userdata, msg):
    try:
        topic = msg.topic
        payload = msg.payload.decode()
        
        print(f"📨 Message received on topic: {topic}")
        print(f"   Payload: {payload}")
        
        if topic == TOPIC_MONITOR_SUHU:
            try:
                data = json.loads(payload)
                latest_sensor_data['temperature'] = data.get('temperature', latest_sensor_data['temperature'])
                latest_sensor_data['humidity'] = data.get('humidity', latest_sensor_data['humidity'])
                latest_sensor_data['timestamp'] = datetime.now().isoformat()
                print(f"   Suhu/Kelembaban updated: Temp={data.get('temperature')}°C, Hum={data.get('humidity')}%")
            except json.JSONDecodeError:
                print(f"   Invalid JSON on topic {topic}: {payload}")
        
        elif topic == TOPIC_MONITOR_MAGNET:
            try:
                data = json.loads(payload)
                latest_sensor_data['magnet_status'] = data.get('magnet', latest_sensor_data['magnet_status'])
                latest_sensor_data['timestamp'] = datetime.now().isoformat()
                print(f"   Magnet status updated: {data.get('magnet')}")
            except json.JSONDecodeError:
                print(f"   Invalid JSON on topic {topic}: {payload}")
        
        elif topic == TOPIC_CONTROL_RELAY:
            try:
                data = json.loads(payload)
                relay1_state = data.get('relay1', 0)
                relay2_state = data.get('relay2', 0)
                
                relay_status['relay1'] = bool(relay1_state)
                relay_status['relay2'] = bool(relay2_state)
                relay_status['timestamp'] = datetime.now().isoformat()
                print(f"   Relay status updated from device: Relay1={relay_status['relay1']}, Relay2={relay_status['relay2']}")
            except json.JSONDecodeError:
                print(f"   Invalid JSON on topic {topic}: {payload}")
                
    except Exception as e:
        print(f"✗ Error processing MQTT message: {e}")

# Inisialisasi MQTT Client
mqtt_client = mqtt.Client()
mqtt_client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

# Enable SSL/TLS for HiveMQ Cloud
mqtt_client.tls_set(tls_version=ssl.PROTOCOL_TLS)

# Set callback functions
mqtt_client.on_connect = on_connect
mqtt_client.on_disconnect = on_disconnect
mqtt_client.on_message = on_message

# Set reconnection parameters
mqtt_client.reconnect_delay_set(min_delay=1, max_delay=120)

# Fungsi untuk publish data ke HiveMQ
def publish_to_topic(topic, data):
    if not mqtt_client or not mqtt_client.is_connected():
        print("✗ MQTT client not connected")
        return False
    
    try:
        payload = json.dumps(data)
        result = mqtt_client.publish(topic, payload, qos=1)
        
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            print(f"✓ Data published to {topic}: {payload}")
            return True
        else:
            print(f"✗ Failed to publish to {topic}: {mqtt.error_string(result.rc)}")
            return False
            
    except Exception as e:
        print(f"✗ Error publishing to topic {topic}: {e}")
        return False

# Fungsi kontrol relay
def send_control_data(relay1_state, relay2_state):
    data = {
        "relay1": 1 if relay1_state else 0,
        "relay2": 1 if relay2_state else 0,
        "timestamp": datetime.now().isoformat()
    }
    
    if publish_to_topic(TOPIC_CONTROL_RELAY, data):
        relay_status['relay1'] = relay1_state
        relay_status['relay2'] = relay2_state
        relay_status['timestamp'] = data['timestamp']
        return True
    return False

# API Endpoints
@app.route('/api/sensor', methods=['GET'])
def get_sensor_data():
    return jsonify({
        "status": "success",
        "data": latest_sensor_data,
        "mqtt_connected": mqtt_client.is_connected() if mqtt_client else False
    })

@app.route('/api/relay', methods=['GET'])
def get_relay_status():
    return jsonify({
        "status": "success",
        "data": relay_status,
        "mqtt_connected": mqtt_client.is_connected() if mqtt_client else False
    })

@app.route('/api/relay', methods=['POST'])
def control_relay():
    try:
        data = request.get_json()
        relay1 = bool(data.get('relay1', relay_status['relay1']))
        relay2 = bool(data.get('relay2', relay_status['relay2']))
        
        if not mqtt_client or not mqtt_client.is_connected():
            return jsonify({
                "status": "error",
                "message": "MQTT tidak terkoneksi"
            }), 503
        
        if send_control_data(relay1, relay2):
            return jsonify({
                "status": "success",
                "message": "Relay berhasil dikontrol",
                "data": relay_status
            })
        else:
            return jsonify({
                "status": "error",
                "message": "Gagal mengirim perintah ke device"
            }), 500
            
    except Exception as e:
        return jsonify({
            "status": "error",
            "message": str(e)
        }), 400

@app.route('/api/status', methods=['GET'])
def get_status():
    return jsonify({
        "status": "success",
        "mqtt_connected": mqtt_client.is_connected() if mqtt_client else False,
        "broker": MQTT_BROKER,
        "port": MQTT_PORT,
        "server_time": datetime.now().isoformat(),
        "topics": {
            "control": TOPIC_CONTROL_RELAY,
            "temperature": TOPIC_MONITOR_SUHU,
            "magnet": TOPIC_MONITOR_MAGNET
        }
    })

# Endpoint untuk publish data sensor (untuk testing)
@app.route('/api/publish/sensor', methods=['POST'])
def publish_sensor_test():
    try:
        data = request.get_json()
        temp = data.get('temperature', 25.0)
        hum = data.get('humidity', 60.0)
        
        sensor_data = {
            "temperature": temp,
            "humidity": hum,
            "timestamp": datetime.now().isoformat()
        }
        
        if publish_to_topic(TOPIC_MONITOR_SUHU, sensor_data):
            return jsonify({"status": "success", "message": "Sensor data published"})
        else:
            return jsonify({"status": "error", "message": "Failed to publish"}), 500
            
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 400

@app.route('/api/publish/magnet', methods=['POST'])
def publish_magnet_test():
    try:
        data = request.get_json()
        magnet_status = data.get('magnet', 0)
        
        magnet_data = {
            "magnet": magnet_status,
            "timestamp": datetime.now().isoformat()
        }
        
        if publish_to_topic(TOPIC_MONITOR_MAGNET, magnet_data):
            return jsonify({"status": "success", "message": "Magnet data published"})
        else:
            return jsonify({"status": "error", "message": "Failed to publish"}), 500
            
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 400

# Fungsi untuk menjalankan MQTT
def start_mqtt():
    max_retries = 5
    retry_count = 0
    
    while retry_count < max_retries:
        try:
            print(f"\n🔄 Connecting to HiveMQ Cloud... (Attempt {retry_count + 1}/{max_retries})")
            print(f"   Broker: {MQTT_BROKER}:{MQTT_PORT}")
            print(f"   Username: {MQTT_USERNAME}")
            
            mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
            mqtt_client.loop_start()
            
            # Tunggu koneksi terbentuk (5 detik)
            for i in range(5):
                if mqtt_client.is_connected():
                    return
                time.sleep(1)
                
            if not mqtt_client.is_connected():
                print(f"✗ Connection attempt {retry_count + 1} failed")
                retry_count += 1
                mqtt_client.loop_stop()
                time.sleep(2)
                
        except Exception as e:
            print(f"✗ MQTT Error: {e}")
            retry_count += 1
            time.sleep(2)
    
    print("✗ Failed to connect to HiveMQ Cloud after multiple attempts")

if __name__ == '__main__':
    # Jalankan MQTT di background
    mqtt_thread = threading.Thread(target=start_mqtt, daemon=True)
    mqtt_thread.start()
    
    print("\n" + "="*50)
    print("🏠 Smart Home Backend Starting...")
    print("="*50)
    print(f"🌐 Server: http://localhost:5000")
    print(f"🔌 HiveMQ Cloud: {MQTT_BROKER}:{MQTT_PORT} (SSL/TLS)")
    print(f"📡 Topics:")
    print(f"   • Control Relay: {TOPIC_CONTROL_RELAY}")
    print(f"   • Monitor Suhu: {TOPIC_MONITOR_SUHU}")
    print(f"   • Monitor Magnet: {TOPIC_MONITOR_MAGNET}")
    print("="*50)
    
    app.run(debug=True, host='0.0.0.0', port=5000, use_reloader=False)