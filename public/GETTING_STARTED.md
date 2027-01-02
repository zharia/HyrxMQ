# Getting Started

HyrxMQ is an AMQP 0-9-1 broker. The quickest supported deployment is Docker
Compose. The container runs the dedicated TCP listener with persistence disabled by default.

## Run with Docker Compose

Requirements: Docker Engine and the Docker Compose plugin.

From the repository root:

```sh
docker compose up -d --build
docker compose ps
docker compose logs -f hyrxmq
```

The broker listens on `localhost:5673`. Queues, exchanges, messages and delivery state exist only in process memory. Stopping, restarting or replacing the container loses all broker state.

To stop the broker:

```sh
docker compose down
```


## Connect with a Python AMQP client

Install the independent Python client:

```sh
python -m pip install pika
```

Publish and consume a transient message:

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5673)
)
channel = connection.channel()
channel.queue_declare(queue="mvp-demo")
channel.basic_publish(
    exchange="",
    routing_key="mvp-demo",
    body=b"HyrxMQ is running",
)
method, properties, body = channel.basic_get("mvp-demo", auto_ack=False)
if method:
    print(body.decode())
    channel.basic_ack(method.delivery_tag)
connection.close()
```

The example uses the AMQP default exchange to route directly to the queue.
This example demonstrates live delivery only. A broker restart loses the queue and message; clients must recreate topology and republish work as appropriate.

## Configure ports and credentials

Change the host-side published port with an environment variable:

```sh
HYRXMQ_PORT=5678 docker compose up -d
```

The broker's internal listener remains on port 5673.

Set `HYRXMQ_USERS` before starting the service to replace the development
credential table. Its syntax is a comma-separated list of
`username:password[:vhost[:configure,write,read]]` entries. For example:

```sh
export HYRXMQ_USERS='app:replace-this-secret:/:configure,write,read'
docker compose up -d --build
```

Use a strong secret and a secret-management facility appropriate to your
deployment. Do not expose an unauthenticated or development-credential broker
to an untrusted network. TLS can be enabled with `HYRXMQ_TLS_ENABLED=true`
and certificate/key paths; see [Configuration](../docs/CONFIGURATION.md).

## Build and run without Docker

On Linux, install Pixi and use the repository's pinned project environment:

```sh
pixi install
pixi run hyrxmq-listen
```

The listener defaults to `127.0.0.1:5673` and persistence is explicitly disabled by default. Docker Compose mounts a named data volume at `/var/lib/hyrxmq`; to enable native file persistence, set `HYRXMQ_STORAGE_MODE=file`. For Rust WAL, select `rust-wal` and set `HYRXMQ_STORAGE_PATH=/var/lib/hyrxmq/wal`. See [Persistence](../docs/PERSISTENCE.md).

## Current product boundary

The Docker image is the broker deployment, not the web dashboard. The web
dashboard executable is a separate development surface and is not included
in this broker-only image. The broker currently serves one primary listener
per process; TCP, UDS, or WSS is selected at startup. Concurrent multi-listener
operation and the separate admin HTTP listener are not yet available.

For the implemented AMQP surface and known deviations, see
[AMQP compatibility](../docs/RABBITMQ_COMPATIBILITY.md). For environment
settings, see [Configuration](../docs/CONFIGURATION.md).
