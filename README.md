# Stream Processing Mini-Lab

One FastAPI producer, four endpoints — each demonstrates a different
streaming pattern across two broker styles (queue vs log) and four
consumers.

| Endpoint | Broker | Consumer | Pattern |
| --- | --- | --- | --- |
| `POST /rabbitmq/direct` | RabbitMQ direct queue | Celery worker | 1-of-N (load balancing) |
| `POST /rabbitmq/fanout` | RabbitMQ fanout exchange | Celery worker | broadcast (every replica gets a copy) |
| `POST /kafka/flink` | Kafka topic `clicks-flink` | Flink job | sliding 1-min window count |
| `POST /kafka/spark` | Kafka topic `clicks-spark` | Spark Structured Streaming | sliding 1-min window count |

```
                              FastAPI producer (:8000)
       +-------------------------------+-------------------------------+
       v                       v                       v               v
   /rabbitmq/direct      /rabbitmq/fanout       /kafka/flink      /kafka/spark
       |                       |                       |               |
   RabbitMQ              RabbitMQ                Kafka topic       Kafka topic
   default queue         fanout exchange         clicks-flink      clicks-spark
       |                  |     |     |                |               |
   Celery worker     worker worker worker          Flink job      Spark job
   (1-of-N)          (each gets a copy)         (1-min window) (1-min window)
```

---

## Quick start

```bash
docker compose up -d --build
```

| URL | What |
| --- | --- |
| http://localhost:8000/docs | FastAPI Swagger UI |
| http://localhost:15672 | RabbitMQ UI (`admin` / `admin`) |
| http://localhost:8081 | Flink dashboard |
| http://localhost:8082 | Spark master UI |

Stop: `docker compose down`.

---

## 1. RabbitMQ direct — load balancing

Each message goes to *one* worker (round-robin).

```bash
docker compose up -d --scale worker=2
docker compose logs -f worker

curl -X POST http://localhost:8000/rabbitmq/direct \
     -H "Content-Type: application/json" -d '{"user_id":"alice"}'
```

Fire several requests; the per-worker counter advances on a different
replica each time.

## 2. RabbitMQ fanout — broadcast

A single publish reaches *every* connected worker.

```bash
curl -X POST http://localhost:8000/rabbitmq/fanout \
     -H "Content-Type: application/json" -d '{"user_id":"alice"}'
```

The same click appears in BOTH workers' logs.

## 3. Kafka + Flink — 1-minute sliding window

```bash
docker compose exec flink-jobmanager \
    flink run -py /opt/flink/jobs/click_count.py
```

In another terminal, send clicks to `/kafka/flink`. Every 10 s the
job emits the count over the trailing minute (visible in the
attached terminal or `docker compose logs -f flink-taskmanager`).

Cancel from http://localhost:8081 or `flink cancel <JobID>`.

## 4. Kafka + Spark — 1-minute window

```bash
docker compose exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    /opt/spark-jobs/click_count.py
```

First run downloads the Kafka connector (~50 MB, cached in the
`spark-ivy` volume). Send clicks to `/kafka/spark`; Spark prints a
fresh window table every 10 s.

**Spark vs Flink for this job?** Both are typical choices. Spark
Structured Streaming is the natural pick when you already use Spark
for batch ETL; Flink wins when you need sub-second latency or true
event-at-a-time processing.

---

## Standalone pika scripts

`pika_demo/` is the simplest possible RabbitMQ producer/consumer —
no Celery, no FastAPI. Talks to the dockerized broker on
`localhost:5672`.

```bash
cd pika_demo
pip install -r requirements.txt

python consumer.py                       # one terminal
python producer.py "first message"       # another terminal
```

Run several `consumer.py` instances at once to see round-robin
delivery between them.

---

## Project layout

```
streams/
├── docker-compose.yml
├── producer/        # FastAPI, 4 endpoints
├── worker/          # Celery worker (direct + fanout)
├── flink/           # PyFlink job + Dockerfile (bakes in Kafka connector)
├── spark/           # Spark Structured Streaming job
└── pika_demo/       # standalone pika scripts (run on host)
```

---

## Troubleshooting

- **First `/kafka/*` request errors:** Kafka is still starting; wait
  ~10 s or `docker compose restart producer`.
- **`flink run -py ...` fails with `NoSuchFileException`:** the Google
  Drive bind mount confuses PyFlink's staging step. Workaround:
  `docker compose exec flink-jobmanager bash -c "cp /opt/flink/jobs/click_count.py /tmp/job.py && flink run -py /tmp/job.py"`.
- **`spark-submit` slow on first run:** downloading the Kafka
  connector. Subsequent runs hit the cached volume.

---

## Cleanup

```bash
docker compose down -v
```
