#!/usr/bin/env bash
# Create a kind cluster, load the locally built images and deploy the pipeline.
set -euo pipefail
cd "$(dirname "$0")/.."
cluster=iot-pipeline
context=kind-$cluster

docker compose --profile load build
kind get clusters 2>/dev/null | grep -qx "$cluster" || kind create cluster --name "$cluster" --wait 120s
kind load docker-image --name "$cluster" \
  iot-pipeline/{ml-server,inference-consumer,db-consumer,iot-camera}:local
kubectl --context "$context" apply -k k8s/overlays/local
kubectl --context "$context" -n iot-pipeline rollout status statefulset,deployment --timeout=300s
