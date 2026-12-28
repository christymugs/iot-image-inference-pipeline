# Use an official Python runtime as a parent image
FROM python:3.9-slim

# Set the working directory in the container
WORKDIR /src

#kafka ip address
#ml server ip address
ARG KAFKA_IP
ARG ML_IP

# Install necessary system packages and libraries
RUN apt-get update && \
    apt-get install --no-install-recommends -y \
    build-essential \
    libjpeg-dev \
    && rm -rf /var/lib/apt/lists/*

# Install necessary Python dependencies
RUN pip install --no-cache-dir \
    kafka-python \
    requests
# Copy the current directory contents into the container at /app
COPY . /src
EXPOSE 9092
EXPOSE 5000 
# python inference_consumer.py <IP Address of 1 Bootstrap Server> <IP Address of ML Server>

# Set the default command to run the script with arguments passed in
CMD python inference_consumer.py "$KAFKA_IP" "$ML_IP"
