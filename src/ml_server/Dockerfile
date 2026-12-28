# Use an official Python runtime as a parent image
FROM python:3.9-slim

# Set the working directory in the container
WORKDIR /src

# Kafka IP address
ARG KAFKA_IP

# Set environment variable for runtime
ENV KAFKA_IP=${KAFKA_IP}

# Install necessary system libraries
RUN apt-get update && \
    apt-get install --no-install-recommends -y \
    build-essential \
    libjpeg-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
RUN pip install --no-cache-dir \
    torch torchvision \
    Flask \
    confluent-kafka \
    Pillow \
    pymongo

# Copy the current directory contents into the container at /src
COPY . /src

# Expose port for Flask application
EXPOSE 9092
EXPOSE 5000

# Set the default command to run the script with arguments passed in
CMD python ml_server.py "$KAFKA_IP"

