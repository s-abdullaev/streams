"""
Stateless streaming word count.

Reads lines of text from a TCP socket and continuously emits running
counts per word. This is the canonical "hello world" of stream
processing - it shows the three building blocks every Flink job has:

    SOURCE  ->  TRANSFORMATIONS  ->  SINK

Concepts illustrated:
  * Source operator: socket_text_stream(host, port)
  * Stateless transformation: flat_map (split a line into words)
  * Stateful keyed aggregation: key_by + sum
  * Sink: print() - results show up in the TaskManager log

Run with:
    docker compose exec flink-jobmanager \
        flink run -py /opt/flink/jobs/word_count.py
"""

from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment


def main() -> None:
    # The execution environment is the entry point. set_parallelism(1)
    # keeps the demo output readable; in production this would be
    # higher and Flink would shard the work across slots.
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # SOURCE: read newline-delimited text from the generator container
    # listening on port 9999 inside the Docker network.
    lines = env.socket_text_stream("generator", 9999)

    # PIPELINE:
    #   1. Split each line into individual words.
    #   2. Map each word to a (word, 1) tuple - the classic count pair.
    #   3. key_by groups the stream by word, so that operators that
    #      follow see one logical sub-stream per key (per word).
    #   4. sum(1) maintains a *keyed state* counter: for each word it
    #      adds up the second tuple field, emitting a new total every
    #      time a record arrives.
    counts = (
        lines
        .flat_map(lambda line: line.split(), output_type=Types.STRING())
        .map(lambda w: (w, 1),
             output_type=Types.TUPLE([Types.STRING(), Types.INT()]))
        .key_by(lambda kv: kv[0])
        .sum(1)
    )

    # SINK: print to stdout. In a real system this would be Kafka,
    # a database, an HTTP webhook, etc.
    counts.print()

    # execute() is what actually submits the job graph to the cluster
    # and starts streaming data through it.
    env.execute("word-count")


if __name__ == "__main__":
    main()
