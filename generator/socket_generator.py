"""
Generator: opens a TCP socket on port 9999 and emits one line of
random words every second.

Used as the source for Flink's `socket_text_stream(...)`.

Why a socket? It is the simplest possible "unbounded stream" - perfect
for teaching: there is no broker, no schema, no offsets - just bytes
flowing forever. Once students grasp the operators, they can swap
the source for Kafka, Pulsar, Kinesis, files, etc.
"""

import random
import socket
import time

# A small vocabulary keeps demos readable. With ~7 words the
# windowed-count output stays interesting but still fits on screen.
WORDS = ["apple", "banana", "cherry", "date", "elderberry", "fig", "grape"]

HOST = "0.0.0.0"   # listen on all interfaces inside the container
PORT = 9999
WORDS_PER_LINE = 3
EMIT_INTERVAL_SEC = 1.0


def serve_forever() -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(1)
    print(f"[generator] listening on {HOST}:{PORT}", flush=True)

    # Outer loop: when one Flink job disconnects, accept the next one.
    while True:
        conn, addr = server.accept()
        print(f"[generator] client connected from {addr}", flush=True)
        try:
            while True:
                # One sentence per line - newline is what Flink's
                # socket_text_stream treats as the record delimiter.
                line = " ".join(random.choices(WORDS, k=WORDS_PER_LINE)) + "\n"
                conn.sendall(line.encode("utf-8"))
                time.sleep(EMIT_INTERVAL_SEC)
        except (BrokenPipeError, ConnectionResetError):
            print("[generator] client disconnected", flush=True)
        finally:
            conn.close()


if __name__ == "__main__":
    serve_forever()
