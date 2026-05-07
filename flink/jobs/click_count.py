"""
Flink job: count clicks from Kafka in 1-minute sliding windows.

Pipeline:

    Kafka topic 'clicks-flink'
        |
        v
    map  -> 1
        |
        v
    windowAll(SlidingProcessingTime(1 min, slide 10 sec))
        |
        v
    reduce(sum)
        |
        v
    print()  -> shows up in flink-taskmanager logs

Concepts illustrated:
  * Kafka source: replayable, log-based stream
  * Sliding window: every 10s emit a new "count over the last 1 min"
  * Processing time (no watermarks) - fine for a demo where we just
    want to count what we just published. Real systems would use
    event-time + watermarks for correctness against late data.

Run with:
    docker compose exec flink-jobmanager \
        flink run -py /opt/flink/jobs/click_count.py
"""

from pyflink.common import Time, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaSource,
)
from pyflink.datastream.window import SlidingProcessingTimeWindows


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # SOURCE: Kafka topic 'clicks-flink'. Each record is a JSON click
    # event - we don't even need to parse it, since we only count.
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:9092")
        .set_topics("clicks-flink")
        .set_group_id("flink-clicks-counter")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    stream = env.from_source(
        source, WatermarkStrategy.no_watermarks(), "kafka-clicks"
    )

    # PIPELINE: each record contributes 1 to a global (non-keyed)
    # sliding window. Every 10s, Flink closes a window covering the
    # last 60s and emits the sum.
    counts = (
        stream
        .map(lambda _: 1, output_type=Types.INT())
        .window_all(
            SlidingProcessingTimeWindows.of(Time.minutes(1), Time.seconds(10))
        )
        .reduce(lambda a, b: a + b)
    )

    # SINK: print to stdout. View via:
    #   docker compose logs -f flink-taskmanager
    counts.print()

    env.execute("click-count-1min")


if __name__ == "__main__":
    main()
