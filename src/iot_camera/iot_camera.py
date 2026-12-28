import sys
from kafka import KafkaProducer, KafkaConsumer
import json
import base64
import uuid
from io import BytesIO
from tensorflow.keras.datasets import cifar10
from PIL import Image, ImageFilter
import random
import time
import datetime
import csv
from multiprocessing import Process, Manager

# Load the CIFAR-10 dataset
(x_train, y_train), (_, _) = cifar10.load_data()
classes = ['airplane', 'automobile', 'bird', 'cat', 'deer', 'dog', 'frog', 'horse', 'ship', 'truck']
print("Finished loading the dataset")

# Specify the number of images to send
num_images_to_send = 250

# Function to add Gaussian noise to an image
def add_noise_to_image(image_array):
    image = Image.fromarray(image_array)
    noise_level = random.uniform(0.5, 2.0)
    noisy_image = image.filter(ImageFilter.GaussianBlur(radius=noise_level))
    return noisy_image

# Function to send an image and its label to Kafka
def send_image_to_kafka(producer, image, label, time_map):
    buffered = BytesIO()
    image.save(buffered, format="JPEG")
    image_bytes = base64.b64encode(buffered.getvalue()).decode('utf-8')

    unique_id = str(uuid.uuid4())
    # Create a message dictionary with a unique ID, label, and image data
    message = {
        'ID': unique_id,
        'GroundTruth': label,
        'Data': image_bytes
    }
    
    # Store the send time in the time_map
    time_map[unique_id] = [datetime.datetime.now()]  # Initialize with send time
    producer.send('iot_images', message)
    producer.flush()  # Ensure message is sent

def producer_process(bootstrap_host_and_port, time_map):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_host_and_port,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    # Loop through the training images and send them to Kafka
    for i in range(min(len(x_train), num_images_to_send)):
        label = classes[y_train[i][0]]
        noisy_image = add_noise_to_image(x_train[i])
        send_image_to_kafka(producer, noisy_image, label, time_map)
        time.sleep(0.2)  # Wait for 0.2 seconds before sending the next image
    print("done sending messages on the producer")
    producer.close()

# Updated Consumer Process function using a counter
def consumer_process(bootstrap_host_and_port, time_map):
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_host_and_port,
        auto_offset_reset='earliest',  # Start reading from the beginning of the topic
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    consumer.subscribe(topics=["inference_result"])  # Subscribe to the correct topic

    message_count = 0
    try:
        for msg in consumer:
            message_id = msg.value["ID"]
            received_time = datetime.datetime.now()

            if message_id in time_map:
                times = time_map[message_id]  # Retrieve the current list
                times.append(received_time)   # Append the new time
                time_map[message_id] = times  # Re-assign the # Append the received time
                print(f"Consumed: {message_id} at {received_time} count: {message_count+1}")
                message_count += 1

            # Exit the loop once the consumer has processed the same amount of messages as sent by the producer
            if message_count >= num_images_to_send:
                break
    except Exception as e:
        print("Error while consuming in iot: ", e)
    finally:
        consumer.close()

# Main process logic with a counter in the consumer
def main(bootstrap_host_and_port):
    manager = Manager()
    time_map = manager.dict()  # Use a Manager dict to share data between processes

    # Create and start the producer process
    producer = Process(target=producer_process, args=(bootstrap_host_and_port, time_map))
    producer.start()

    # Create and start the consumer process
    consumer = Process(target=consumer_process, args=(bootstrap_host_and_port, time_map))
    consumer.start()

    producer.join()  # Wait for the producer to finish
    consumer.join()  # Wait for the consumer to finish after processing all messages

    print("Writing results to CSV after processing...")

    # Write results to CSV after both processes have finished
    with open("results.csv", "w", newline='') as outfile:
        writerfile = csv.writer(outfile)
        writerfile.writerow(["message_id", "sent_time", "received_time", "delta"])

        for message_id, times in time_map.items():
            print(f"Processing message_id: {message_id}, times: {times}")  # Debug output
            if len(times) == 2:  # Ensure both sent and received times are available
                delta = times[1] - times[0]
                writerfile.writerow([message_id, times[0], times[1], delta])
                print(f"Wrote to CSV: {message_id}, {times[0]}, {times[1]}, {delta}")  # Debug output
            else:
                print(f"Skipping message_id {message_id} due to insufficient times")  # Debug output

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python iot_camera.py <IP Address of 1 Bootstrap Server>")
        sys.exit(1)

    bootstrap_host_and_port = f"{sys.argv[1]}:9092"
    main(bootstrap_host_and_port)
