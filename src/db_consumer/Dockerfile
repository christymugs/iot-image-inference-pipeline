# Use an official Python runtime as a parent image
FROM python:3.9-slim

# Set the working directory in the container
WORKDIR /src

# Kafka broker IP and MongoDB IP address
ARG KAFKA_IP
ARG DB_IP

# Set environment variables for runtime
ENV KAFKA_IP=${KAFKA_IP}
ENV DB_IP=${DB_IP}

# Install necessary system packages and libraries
RUN apt-get update && \
    apt-get install --no-install-recommends -y \
    build-essential \
    libjpeg-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
RUN pip install --no-cache-dir \
    kafka-python \
    pymongo

# Copy the current directory contents into the container at /src
COPY . /src
EXPOSE 9092
EXPOSE 27017

# Set the default command to run the script with arguments passed in
CMD python db_consumer.py "$KAFKA_IP" "$DB_IP"

