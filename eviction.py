"""Capture a live eviction and replay the same frames with one batch withheld."""
import json
import platform
import subprocess
from contextlib import ExitStack
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen

import msgpack
import zmq

from relay import relay_one

IMAGE = "kv-sim:3801fb578cdd7d3319f531ab01aa668a59ff937b"
FLAGS = ["--model", "demo", "--seed", "42", "--hash-seed", "42",
         "--enable-kvcache", "--kv-cache-size", "2", "--block-size", "16",
         "--zmq-endpoint", "tcp://*:5557", "--event-batch-size", "1",
         "--use-vllm-map-event-format"]


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def save(path, obj):
    with path.open("x") as out:
        json.dump(obj, out, indent=2)
        out.write("\n")


def capture(run, ctx, worker):
    url = "http://" + docker("port", worker, "8000/tcp")
    frames = []
    with ctx.socket(zmq.SUB) as sub:
        sub.subscribe(b"")
        sub.connect("tcp://" + docker("port", worker, "5557/tcp"))
        with urlopen(url + "/v1/models", timeout=5) as response:
            response.read()
        time.sleep(1)
        for phase, word in [("cold", "red"), ("warm", "red"), ("pressure", "blue"),
                            ("revisit", "red")]:
            body = dict(model="demo", prompt=(word + " ") * 32, max_tokens=1)
            request = Request(url + "/v1/completions", json.dumps(body).encode(),
                              {"Content-Type": "application/json"})
            with urlopen(request, timeout=10) as response:
                result = json.load(response)
            save(run / f"{phase}.json", dict(request=body, response=result))
            with urlopen(url + "/metrics", timeout=5) as response:
                (run / f"{phase}.metrics").write_bytes(response.read())
            while sub.poll(500):
                parts = sub.recv_multipart()
                frames.append((phase, parts))
                with (run / "frames.jsonl").open("a") as out:
                    print(json.dumps(dict(phase=phase, frames=[p.hex() for p in parts])),
                          file=out)
    return frames


def compare(frames, run):
    def events(parts):
        batch = msgpack.unpackb(parts[2])
        return batch["events"] if isinstance(batch, dict) else batch[1]

    initial = {h for phase, parts in frames if phase == "cold"
               for event in events(parts) if event["type"] == "BlockStored"
               for h in event["block_hashes"]}
    assert len(initial) == 2, initial
    target = next(parts for phase, parts in frames if phase == "pressure"
                  and any(e["type"] == "BlockRemoved" and initial.intersection(e["block_hashes"])
                          for e in events(parts)))
    topic, seq = target[:2]
    report = {}
    for name in ("healthy", "omitted"):
        drop = (topic, int.from_bytes(seq, "big")) if name == "omitted" else None
        placement = set()
        history = []
        with ExitStack() as stack:
            ctx = stack.enter_context(zmq.Context())
            tx, rx, sink, obs = [stack.enter_context(ctx.socket(zmq.PAIR)) for _ in range(4)]
            tx.bind("inproc://source")
            rx.connect("inproc://source")
            sink.bind("inproc://observer")
            obs.connect("inproc://observer")
            for phase, parts in frames:
                tx.send_multipart(parts)
                action = relay_one(rx, sink, drop)
                if not action["dropped"]:
                    assert obs.poll(1000)
                    delivered = obs.recv_multipart()
                    assert delivered == parts
                    for event in events(delivered):
                        hashes = event.get("block_hashes", [])
                        if event["type"] == "BlockStored":
                            placement.update(hashes)
                        elif event["type"] == "BlockRemoved":
                            placement.difference_update(hashes)
                        else:
                            raise ValueError(event)
                history.append(dict(phase=phase, **action, original_blocks=len(initial & placement)))
        report[name] = history
    save(run / "comparison.json", report)
    for name, history in report.items():
        print(name, [r for r in history if r["phase"] == "pressure"][-1])


if __name__ == "__main__":
    run = Path(tempfile.mkdtemp(prefix="eviction.", dir=Path(__file__).parent / "results"))
    print(run, flush=True)
    save(run / "environment.json", dict(image=IMAGE, image_id=docker("image", "inspect", "-f", "{{.Id}}", IMAGE),
         flags=FLAGS, python=platform.python_version(), pyzmq=zmq.__version__, libzmq=zmq.zmq_version(),
         msgpack=msgpack.__version__, cpu=subprocess.check_output(["lscpu"], text=True),
         docker=docker("info", "-f", "{{.ServerVersion}} {{.NCPU}} CPUs {{.MemTotal}} bytes")))
    worker = docker("run", "--rm", "-d", "-p", "127.0.0.1::8000", "-p", "127.0.0.1::5557",
                    "-e", "POD_IP=127.0.0.1", IMAGE, *FLAGS)
    try:
        with zmq.Context() as ctx:
            frames = capture(run, ctx, worker)
        compare(frames, run)
    finally:
        with (run / "worker.log").open("x") as log:
            subprocess.run(["docker", "logs", worker], stdout=log, stderr=subprocess.STDOUT)
        docker("stop", worker)
