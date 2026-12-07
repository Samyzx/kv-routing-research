"""Forward llm-d KV event batches, optionally withholding one topic/sequence."""
import argparse
import json

import zmq


def relay_one(source, sink, drop):
    frames = source.recv_multipart()
    if len(frames) != 3 or len(frames[1]) != 8:
        raise ValueError("Expected topic, uint64 sequence and payload")
    topic, raw_sequence, payload = frames
    sequence = int.from_bytes(raw_sequence, "big")
    dropped = (topic, sequence) == drop
    if not dropped:
        sink.send_multipart(frames)
    return dict(topic=topic.decode(), sequence=sequence, dropped=dropped,
                payload_bytes=len(payload))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="Worker PUB endpoint to connect to")
    parser.add_argument("--sink", required=True, help="Relay PUB endpoint to bind")
    parser.add_argument("--drop-topic")
    parser.add_argument("--drop-sequence", type=int)
    args = parser.parse_args()
    if (args.drop_topic is None) != (args.drop_sequence is None):
        parser.error("Supply both drop arguments together")
    drop = (args.drop_topic.encode(), args.drop_sequence) if args.drop_topic else None
    with zmq.Context() as ctx, ctx.socket(zmq.SUB) as source, ctx.socket(zmq.PUB) as sink:
        source.subscribe(b"")
        source.connect(args.source)
        sink.bind(args.sink)
        while True:
            print(json.dumps(relay_one(source, sink, drop)), flush=True)
