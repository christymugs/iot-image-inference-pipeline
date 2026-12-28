# IoT Image Inference Pipeline

[![CI](https://github.com/christymugs/iot-image-inference-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/christymugs/iot-image-inference-pipeline/actions/workflows/ci.yml)

Simulated IoT cameras stream images through Kafka to a pool of inference workers. A PyTorch model
classifies each image, and MongoDB stores one document per image. The pipeline runs on Docker
Compose or Kubernetes, keeps its data across restarts, and does not lose images when a worker dies.

```mermaid
flowchart LR
    camera[IoT cameras] -->|iot_images| kafka[(Kafka)]
    kafka --> worker[Inference workers]
    worker <-->|HTTP| ml[ML server<br/>Flask + PyTorch]
    worker -->|inference_result| kafka
    worker -->|iot_images_dlq| kafka
    kafka -->|images + results| db[DB consumer]
    db --> mongo[(MongoDB)]
    kafka -->|results| camera
    prom[Prometheus + Grafana] -.-> worker & ml & db
```

## Results

Measured with `make benchmark` on one Mac running every component (Darwin arm64, 12 cores; Docker limited to
12 CPUs and 7.7 GiB), with a single ML server. The raw data is in
[benchmarks/results.json](benchmarks/results.json).

**Throughput** (median of 3 runs of 1,000 images, sent as fast as possible)

| Inference workers | Images per second | Speedup |
|---|---|---|
| 1 | 139 | 1.0x |
| 2 | 223 | 1.6x |
| 4 | 311 | 2.2x |
| 8 | 265 | 1.9x |

Throughput peaks at 4 workers. Extra workers probably compete for the same ML server and CPUs.

**End-to-end latency** at a steady 50 images per second with 4 workers

| Scenario | Images processed | p50 | p95 | p99 |
|---|---|---|---|---|
| Normal operation | 1,000 of 1,000 | 15 ms | 16 ms | 362 ms |
| One worker killed with SIGKILL | 1,250 of 1,250 | 15 ms | 5,440 ms | 9,020 ms |

No image was lost in either scenario. The higher tail latency after the crash is mostly the 10 seconds
Kafka waits before it gives a dead worker's partitions to the others.

## Quick start

You need Docker with Compose, about 4 GB of free memory, and `make`.

```bash
make up                                        # build and start; creates .env with random passwords
make load NUM_IMAGES=500 IMAGES_PER_SECOND=20  # send images and print a summary
make up-monitoring                             # Grafana on :3000, Prometheus on :9090
make down                                      # stop, keeping the data
```

The first build downloads CIFAR-10 (170 MB). The Grafana user is `admin`, and its password is in `.env`.

To run the same pipeline on a local Kubernetes cluster, install
[kind](https://kind.sigs.k8s.io/) and kubectl:

```bash
make kind-up
kubectl apply -k k8s/load-test
kubectl -n iot-pipeline logs -f job/camera
```

## How it handles failure

| Situation | Behavior |
|---|---|
| Worker crashes mid-image | Offsets are committed only after the result is acknowledged, so Kafka redelivers the image. |
| Message delivered twice | MongoDB writes are upserts keyed on the image ID, so the document does not change. |
| Prediction stored before its image | Each message sets only its own fields, so either order gives the same document. |
| ML server slow or down | Calls time out and are retried with exponential backoff and jitter. |
| Retries exhausted, or invalid image | The original bytes go to `iot_images_dlq` with the error and source offset. |
| MongoDB down | Writes are retried. Offsets stay uncommitted, so nothing is skipped. |

Delivery is **at least once**: a crash at the wrong moment can publish a result twice, but it is
stored once. To inspect the dead-letter topic, or replay it after fixing the cause:

```bash
docker compose run --rm inference-consumer python -m common.replay_dlq [--execute]
```

## The model

A ResNet-20 variant with doubled width (1.1M parameters), trained from scratch on CIFAR-10. It is
trained on both clean images and images passed through the cameras' blur and JPEG steps.

| 10,000 CIFAR-10 test images | Accuracy |
|---|---|
| Clean | 89.1% |
| As sent by the cameras (blurred, JPEG) | 82.8% |

To retrain it:

```bash
pip install -r requirements-dev.txt
python ml/prepare_data.py data/ && python ml/train.py --data data/
```

## Configuration

Services are configured with environment variables. The most useful ones are:

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:29092` | all except the ML server |
| `ML_SERVER_URL` | `http://localhost:5000` | inference consumer |
| `ML_TIMEOUT_SECONDS`, `ML_MAX_ATTEMPTS`, `ML_BACKOFF_SECONDS` | `5`, `5`, `0.5` | inference consumer |
| `MONGO_URI`, `MONGO_DATABASE` | required, `iot` | DB consumer |
| `NUM_IMAGES`, `IMAGES_PER_SECOND` (`0` = no limit) | `250`, `5` | camera |
| `BLUR_MIN`, `BLUR_MAX` | `0.5`, `2.0` | camera |

## Tests and benchmark

```bash
pip install -r requirements-dev.txt
make lint test
make up integration   # against the running stack
make benchmark        # overwrites benchmarks/results.json
```

CI runs linting, unit tests, integration tests on Compose, a deployment to a kind cluster,
Terraform, Ansible and manifest validation, a secret scan and a container vulnerability scan.
Pushing a `v*` tag publishes the images to GHCR.

## Deploying to a cloud

Terraform creates the machines on an OpenStack cloud such as Chameleon and writes the Ansible
inventory. Ansible installs k3s and deploys the manifests in `k8s/overlays/cloud`.

> The Terraform and Ansible code passes validation and linting in CI, but this version has not yet
> been run against a live cloud. The Kubernetes manifests are tested on kind.

1. Push a `v1.0.0` tag to publish the images. Make the GHCR packages public, or add an image pull
   secret. In a fork, change the registry in `k8s/overlays/cloud/kustomization.yaml`.
2. Create the secrets and the machines:

   ```bash
   ./scripts/generate-secrets.sh k8s/secrets.env.example k8s/overlays/cloud/secrets.env
   cp terraform/terraform.tfvars.example terraform/terraform.tfvars   # then edit it
   terraform -chdir=terraform init
   terraform -chdir=terraform apply
   ```

3. Deploy with `cd ansible && ansible-playbook site.yml`.

To use machines you already have, skip Terraform and copy `ansible/inventory.example.ini` to
`ansible/inventory.ini`.

## Security

- Passwords are generated locally and never committed. CI scans the full git history.
- Workloads get no Kubernetes API token. The `pipeline-operator` role is limited to one namespace
  and cannot read secrets.
- Containers run as non-root with all capabilities dropped, under the `restricted` pod security level.
- The application uses a MongoDB user with access to one database, and a network policy lets only
  the DB consumer connect.

Kafka traffic is not encrypted or authenticated, so keep the cluster network private.

## Limitations

- Kafka and MongoDB run as single instances. Data survives a restart but not the loss of a node.
- If the ML server is down for longer than the retry budget, images move to the dead-letter topic
  and have to be replayed.

## Repository layout

```
src/          services and their shared library
ml/           dataset preparation and training
k8s/          Kustomize base, overlays and load-test job
monitoring/   Prometheus rules and Grafana dashboard
terraform/    OpenStack machines
ansible/      k3s installation and deployment
tests/        unit and integration tests
benchmarks/   benchmark runner and results
```

## Origin

This began as a team project for CS 4287/5287, Principles of Cloud Computing, at Vanderbilt
University, using starter code by Aniruddha Gokhale. The original version ran on Chameleon Cloud.
