# Stream Processing Mini-Lab

A tiny, hands-on sandbox for learning the core ideas of stream processing.
Two independent demos live in one `docker-compose` stack:

| Demo | Stack | Concept |
| --- | --- | --- |
| **A. Event pipeline** | FastAPI -> RabbitMQ -> Celery | Producer/consumer, async processing, broker-buffered backpressure |
| **B. Windowed analytics** | Generator -> Flink (PyFlink) | Stateful streaming, keyed aggregations, time windows |

The project is intentionally minimal: a handful of files, no databases,
no UI - just enough code to make the moving parts visible.

---

## Architecture

```
                                 Demo A
   curl / Swagger UI                                 docker logs -f worker
          |                                                ^
          v                                                |
  +---------------+    AMQP    +-----------+   AMQP   +--------+
  | producer      |  -------> | rabbitmq  |  -----> | worker |
  | (FastAPI :8000)|           | (mgmt UI  |          | (Celery)|
  +---------------+           |  :15672)  |          +--------+
                              +-----------+

                                 Demo B
   docker compose exec flink-jobmanager flink run -py ...
                              |
                              v
  +-----------+  TCP :9999  +------------------+   submit   +---------------+
  | generator | ----------> | flink-jobmanager | <--------> | flink-task-   |
  | (sockets) |             |   (UI :8081)     |            |   manager     |
  +-----------+             +------------------+            +---------------+
```

---

## Prerequisites

- Docker Desktop, or Docker Engine + Docker Compose v2
- ~2 GB free RAM (Flink is the heaviest piece)

No local Python install is needed - every service runs inside a
container, with dependencies installed into a `uv`-managed virtual
environment at build time.

---

## Quick start

From this directory:

```bash
# Build and start every service in the background.
docker compose up -d --build

# Watch the logs of any service.
docker compose logs -f worker
docker compose logs -f producer
docker compose logs -f flink-taskmanager
```

Useful URLs once the stack is up:

| URL | What it is |
| --- | --- |
| http://localhost:8000/docs | FastAPI Swagger UI (producer) |
| http://localhost:15672 | RabbitMQ management UI (`admin` / `admin`) |
| http://localhost:8081 | Flink Web Dashboard |

Stop everything when you're done:

```bash
docker compose down
```

---

## Demo A - FastAPI -> RabbitMQ -> Celery

**Goal:** see how an HTTP request becomes an asynchronous task that a
worker picks up from a broker.

1. **Open the Swagger UI** at http://localhost:8000/docs and try the
   `POST /event` endpoint, or use curl:

   ```bash
   curl -X POST http://localhost:8000/event \
        -H "Content-Type: application/json" \
        -d '{"type":"click","user_id":"alice","payload":{"button":"buy"}}'
   ```

2. **Watch the worker process the message:**

   ```bash
   docker compose logs -f worker
   ```

   You should see lines like:

   ```
   [worker] processed     click for user=alice | running totals: {'click': 1}
   ```

3. **Inspect the broker** at http://localhost:15672 - look at the
   `Queues` tab to see message rates climb when you fire requests.

4. **Scale workers horizontally** to see load distribution:

   ```bash
   docker compose up -d --scale worker=3
   ```

   Now publish many events in a loop:

   ```bash
   for i in $(seq 1 50); do
     curl -s -X POST http://localhost:8000/event \
       -H "Content-Type: application/json" \
       -d "{\"type\":\"click\",\"user_id\":\"u$i\"}" >/dev/null
   done
   docker compose logs --tail=50 worker
   ```

   Different worker replicas will each show a slice of the events,
   illustrating how a queue-based stream parallelises naturally.

5. **Demonstrate buffering / backpressure** - stop the worker, send
   events, then start it again:

   ```bash
   docker compose stop worker
   curl -X POST http://localhost:8000/event \
        -H "Content-Type: application/json" \
        -d '{"type":"purchase","user_id":"bob"}'
   # The producer still returns 200 - RabbitMQ holds the message.
   docker compose start worker
   # Watch logs: the queued messages are processed on startup.
   ```

---

## Demo B - Windowed analytics with Flink

**Goal:** see how a stream operator maintains state and emits
aggregated results over time windows.

The `generator` service emits a line of three random words on a TCP
socket every second. Two PyFlink jobs read that socket and aggregate.

### B.1 Stateless running word count

```bash
docker compose exec flink-jobmanager \
    flink run -py /opt/flink/jobs/word_count.py
```

The command stays attached and prints a fresh `(word, total)` line
every time a record arrives. Press `Ctrl-C` to detach (the job keeps
running on the cluster - cancel it from the Flink UI at
http://localhost:8081 when you are done).

Alternatively, view the output via the TaskManager log:

```bash
docker compose logs -f flink-taskmanager
```

### B.2 Tumbling 5-second window

```bash
docker compose exec flink-jobmanager \
    flink run -py /opt/flink/jobs/tumbling_window.py
```

This job emits one line per word per *5-second* window - so the
output arrives in bursts every five seconds rather than continuously.
Compare side-by-side with the running count to feel the difference
between **continuous state** and **windowed state**.

### Cancel a running Flink job

From the Flink dashboard at http://localhost:8081 -> *Running Jobs*
-> select the job -> *Cancel Job*, or from the CLI:

```bash
docker compose exec flink-jobmanager flink list                # find the JobID
docker compose exec flink-jobmanager flink cancel <JobID>
```

---

## Project layout

```
streams/
├── docker-compose.yml         # one stack, both demos
├── README.md                  # this file
├── producer/                  # FastAPI HTTP edge (Demo A)
│   ├── Dockerfile             # python:3.11-slim + uv venv
│   ├── requirements.txt
│   └── app.py
├── worker/                    # Celery worker (Demo A)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── tasks.py
├── flink/                     # Apache Flink + PyFlink (Demo B)
│   ├── Dockerfile             # flink:1.18 + uv venv with apache-flink
│   └── jobs/
│       ├── word_count.py      # stateless running count
│       └── tumbling_window.py # 5-second tumbling window
└── generator/                 # TCP source for Flink (Demo B)
    ├── Dockerfile
    └── socket_generator.py
```

All Python services use `uv` to provision a virtual environment
inside the container (`/opt/venv` for app services, `/opt/pyflink-venv`
for the Flink image). This keeps installs fast and reproducible and
mirrors the pattern students would use on their own machines.

---

## Concepts cheat sheet

| Concept | Where to look |
| --- | --- |
| Producer/consumer | `producer/app.py` + `worker/tasks.py` |
| Message broker as a buffer | RabbitMQ UI Queues tab during Demo A.5 |
| At-least-once delivery | Stop a worker mid-task, restart it - message is redelivered |
| Horizontal scaling | `docker compose up --scale worker=3` |
| Source -> transform -> sink | `flink/jobs/word_count.py` |
| Keyed state aggregation | `key_by(...).sum(1)` |
| Tumbling time window | `flink/jobs/tumbling_window.py` |
| Continuous vs windowed output | Compare logs of B.1 vs B.2 |

---

## Troubleshooting

- **`producer` returns 5xx on first request:** the broker takes a few
  seconds to be healthy on first boot. The compose `depends_on`
  health check usually handles this; retry once.
- **Flink job exits immediately:** make sure the `generator` container
  is up (`docker compose ps generator`). The job opens a TCP client
  to it on `generator:9999` and fails fast if it cannot connect.
- **`flink run` says `No module named pyflink`:** rebuild the Flink
  image with `docker compose build flink-jobmanager flink-taskmanager`
  - this populates the `uv`-managed venv at `/opt/pyflink-venv`.
- **Windows / Docker Desktop:** if a build is slow because of the
  `G:\My Drive` mount, try moving the project to a local path under
  your user directory.

---

## Cleanup

```bash
docker compose down -v          # remove containers + named volumes
docker image prune -f           # optional: drop dangling images
```
