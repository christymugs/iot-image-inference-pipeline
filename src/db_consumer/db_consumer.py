from multiprocessing import Process
import os 
import sys
import time
import logging
from kafka import KafkaConsumer
from pymongo import MongoClient
import json

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def consume_raw(mongo_host_and_port):
    try:
        # Connect to MongoDB inside the process
        uri = f"mongodb://{mongo_host_and_port}"
        user = "team1"
        pw = "team1"
        client = MongoClient(uri, connectTimeoutMS=60000, tls=False, directConnection=True, username=user, password=pw)
        logger.info("Connected to MongoDB")
        
        database = client["admin"]
        collection = database["iot_data"]

        # Raw data from IoT
        raw_consumer = KafkaConsumer(
            bootstrap_servers=boostrap_host_and_port,
            auto_offset_reset='latest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        raw_consumer.subscribe(topics=["iot_images"])
        
        logger.info("Subscribed to iot_images topic")
        
        for msg in raw_consumer:
            message_id = msg.value.get("ID")
            if message_id:
                logger.info(f"consume_raw(): {message_id}")  # Debugging
                collection.insert_one({
                    "id": message_id,
                    "ground_truth": msg.value.get("GroundTruth"),
                    "data": msg.value.get("Data"),
                    "inference": ""
                })
                logger.info(f"Inserted message with ID: {message_id} into MongoDB")

    except Exception as e:
        logger.error("The following error occurred in consume_raw(): %s", e)
    finally:
        raw_consumer.close()
        client.close()
        logger.info("Closed MongoDB connection and Kafka consumer")

def consume_inference(mongo_host_and_port):
    try:
        # Connect to MongoDB inside the process
        uri = f"mongodb://{mongo_host_and_port}"
        user = "team1"
        pw = "team1"
        client = MongoClient(uri, connectTimeoutMS=60000, tls=False, directConnection=True, username=user, password=pw)
        logger.info("Connected to MongoDB")
        
        database = client["admin"]
        collection = database["iot_data"]

        # Inference response
        inf_consumer = KafkaConsumer(
            bootstrap_servers=boostrap_host_and_port,
            auto_offset_reset='latest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        inf_consumer.subscribe(topics=["inference_result"])
        
        logger.info("Subscribed to inference_result topic")

        for msg in inf_consumer:
            message_id = msg.value.get("ID")
            logger.info(f"consume_inference(): {message_id}")  # Debugging
            myquery = {"id": message_id}
            newvalues = {"$set": {"inference": msg.value.get("inferred_value")}}
            collection.update_one(myquery, newvalues)
            logger.info(f"Updated message with ID: {message_id} in MongoDB")

    except Exception as e:
        logger.error("The following error occurred in consume_inference(): %s", e)
    finally:
        inf_consumer.close()
        client.close()
        logger.info("Closed MongoDB connection and Kafka consumer")

if __name__ == "__main__":
    boostrap_host_and_port = sys.argv[1] + ":9092"
    mongo_host_and_port = sys.argv[2] + ":27017/"
    
    # Start processes with MongoDB connection details passed as arguments
    p1 = Process(target=consume_raw, args=(mongo_host_and_port,))
    p1.start()
    p2 = Process(target=consume_inference, args=(mongo_host_and_port,))
    p2.start()
    p1.join()
    p2.join()
