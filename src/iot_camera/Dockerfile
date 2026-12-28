# Use an official Python runtime as a parent image
FROM python:3.9-slim

# Set the working directory in the container
WORKDIR /src

# kafka ip
ARG KAFKA_IP

# Install necessary system packages and libraries
RUN apt-get update && \
    apt-get install --no-install-recommends -y \
    build-essential \
    libjpeg-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
RUN pip install --no-cache-dir \
    kafka-python \
    Pillow \
    tensorflow \
    numpy

# Copy the current directory contents into the container at /src
COPY . /src

EXPOSE 9092

# Set the default command to run the script
CMD python iot_camera.py $KAFKA_IP
