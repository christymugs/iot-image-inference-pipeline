# Derived from sample code consumer.py by Aniruddha Gokhale
# TO RUN:
#           python inference_consumer.py <IP Address of 1 Bootstrap Server> <IP Address of ML Server>

import os 
import sys
import time
import requests
from kafka import KafkaConsumer
import json

def run_consumer():
    # Connect to Kafka
    print("Connecting to Kafka...")
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_host_and_port, 
        auto_offset_reset='latest', 
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    
    consumer.subscribe(topics=["iot_images"])
    print("Connected to Kafka")
    
    try:
        for msg in consumer:
            print("Received message:", msg.value)  # Debugging
            req = requests.post(mlsURL, json=msg.value, headers={'Content-type': 'application/json'})
            print("Response from ML server:", req.text)
            
    except requests.exceptions.RequestException as e:
        print("Request to ML server failed:", e)
    except Exception as e:
        print("An error occurred:", e)
    finally:
        consumer.close()

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python inference_consumer.py <Bootstrap Server IP> <ML Server IP>")
        sys.exit(1)

    bootstrap_host_and_port = sys.argv[1] + ":9092"
    mlsURL = f"http://{sys.argv[2]}:5000/predict"  # Include 'http://'
    
    run_consumer()
