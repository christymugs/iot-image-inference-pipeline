# TO RUN:
#           python ml_server.py <IP Address of 1 Bootstrap Server>

import sys
import torch
import torchvision.models as models
import torchvision.transforms as transforms
from PIL import Image
import io
from flask import Flask, request, jsonify
from confluent_kafka import Producer
import json
import base64

# Load a pretrained ResNet model
model = models.resnet18(pretrained=True)
model.eval()

# Define image transformations to match ResNet input requirements
transform = transforms.Compose([
    transforms.Resize(256),
    transforms.CenterCrop(224),
    transforms.ToTensor(),
    transforms.Normalize(mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225]),
])

# Flask app for inference
app = Flask(__name__)

def send_inference_to_kafka(record):
    print(record)
    message = {
        'ID': str(record['id']),
        'inferred_value': record['inferred_value']
    }

    # Send the message to the 'inference_result' topic
    try:
        producer.produce('inference_result', json.dumps(message).encode('utf-8'))
        producer.flush()
    except Exception as e:
        print(f"Failed to send message to Kafka: {e}")

def process_image(image_bytes):
    image = Image.open(io.BytesIO(image_bytes)).convert("RGB")  # Ensure image is in RGB format
    image = transform(image).unsqueeze(0)  # Add batch dimension
    return image

@app.route('/predict', methods=['POST'])
def predict():
    # print(request.json)
    json_data = request.json  # Access the JSON directly
    image_data = json_data.get("Data")
    
    # Decode the base64 image
    try:
        image_bytes = base64.b64decode(image_data)
    except Exception as e:
        return jsonify({'error': 'Invalid image data'}), 400

    image_tensor = process_image(image_bytes)

    with torch.no_grad():
        outputs = model(image_tensor)
        _, predicted_class = outputs.max(1)

    # Prepare inference result
    result = {
        'id': json_data['ID'],  # DB entry ID
        'inferred_value': predicted_class.item()
    }

    # Send result to Kafka for DB consumer
    send_inference_to_kafka(result)

    return jsonify({'predicted_class': predicted_class.item()})

if __name__ == '__main__':
    bootstrap_host_and_port = sys.argv[1] + ":9092"
    # Kafka producer configuration
    producer_config = {
        'bootstrap.servers': bootstrap_host_and_port  # Adjust this to your Kafka broker
    }
    producer = Producer(producer_config)
    app.run(host='0.0.0.0', port=5000)
