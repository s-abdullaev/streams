"""
Tumbling-window word count.

Like word_count.py, but instead of a running total, results are
emitted once per fixed 5-second window. This is how analytics over
unbounded streams is usually expressed: "how many X happened in the
last 5 seconds / minute / hour?"

Concepts illustrated:
  * Time windows on a keyed stream
  * Tumbling vs sliding windows: tumbling windows do NOT overlap, so
    every record falls into exactly one window.
  * Processing-time vs event-time: this job uses *processing time*
    (the wall clock on the worker). Real systems usually prefer
    event-time + watermarks so that late or out-of-order data is
    handled correctly. We skip watermarks here for simplicity.

Run with:
    docker compose exec flink-jobmanager \
        flink run -py /opt/flink/jobs/tumbling_window.py
"""

from pyflink.common import Time
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.window import TumblingProcessingTimeWindows


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    lines = env.socket_text_stream("generator", 9999)

    # Same first three steps as word_count.py: split, pair, key.
    pairs = (
        lines
        .flat_map(lambda line: line.split(), output_type=Types.STRING())
        .map(lambda w: (w, 1),
             output_type=Types.TUPLE([Types.STRING(), Types.INT()]))
        .key_by(lambda kv: kv[0])
    )

    # Define a 5-second tumbling window over processing time.
    # Each window is a *separate* aggregation: when it closes, Flink
    # emits one (word, count) per key and resets the state.
    windowed_counts = (
        pairs
        .window(TumblingProcessingTimeWindows.of(Time.seconds(5)))
        .sum(1)
    )

    # Compare this output with word_count.py:
    #  - word_count prints a new total whenever ANY record arrives.
    #  - this job prints once every 5 seconds per word: a snapshot.
    windowed_counts.print()

    env.execute("tumbling-window-word-count")


if __name__ == "__main__":
    main()
