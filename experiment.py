"""Matched transport fixture. Real multipart transport, synthetic worker events."""
import json

import zmq

from relay import relay_one


def batch(topic, seq):
    # MessagePack [0.0, [["BlockRemoved", [42], "GPU"]], 0]
    payload = bytes.fromhex("93 cb0000000000000000 91 93 ac") + b"BlockRemoved" + bytes.fromhex("91 2a a3") + b"GPU" + bytes([0])
    return [topic.encode(), seq.to_bytes(8, "big"), payload]


def run(ctx, fault, later_event):
    received = []
    log = []
    with (ctx.socket(zmq.PAIR) as worker, ctx.socket(zmq.PAIR) as source,
          ctx.socket(zmq.PAIR) as sink, ctx.socket(zmq.PAIR) as observer):
        worker.bind("inproc://worker")
        source.connect("inproc://worker")
        sink.bind("inproc://relay")
        observer.connect("inproc://relay")
        trace = [("A", 10), ("B", 10), ("A", 11), ("B", 11)]
        if later_event:
            trace.append(("A", 12))
        for topic, seq in trace:
            frames = batch(topic, seq)
            worker.send_multipart(frames)
            log.append(relay_one(source, sink, ("A".encode(), 11) if fault else None))
            if observer.poll(50):
                assert observer.recv_multipart() == frames
                received.append((topic, seq))
    expected = [event for event in trace if not (fault and event == ("A", 11))]
    assert received == expected
    seqs = [seq for topic, seq in received if topic == "A"]
    return dict(fault=fault, later_event=later_event, relay=log, received=received,
                observed_gap=any(b != a + 1 for a, b in zip(seqs, seqs[1:])))


if __name__ == "__main__":
    with zmq.Context() as ctx:
        print(json.dumps([run(ctx, fault, later) for later in (False, True)
                          for fault in (False, True)], indent=2))
