# Reliable KV-cache routing

Can a router detect an omitted eviction before it chooses a worker using stale prefix information? This first fixture isolates one prerequisite for answering that question. It records which events a subscriber can see when one batch goes missing.

## Run locally

Use Python 3.10+ and pyzmq (tested with Python 3.14.7 and pyzmq 27.3.0).

    python experiment.py

The four runs cross delivery versus omission of worker A's sequence 11 with presence versus absence of a later A event. B sends sequence 11 in every run. The fixture uses real ZeroMQ in-process PAIR sockets to check multipart forwarding without PUB/SUB startup loss. Payloads are synthetic MessagePack removal batches. The experiment verifies frame equality and the complete received sequence. See [recorded runs](results/transport.json).

With A12 present, the subscriber observes A10 followed by A12 under the fault. With A11 as the final A event, the subscriber sees only A10 under the fault. B's sequence numbers cannot establish a gap for A. These observations cover transport visibility only. The experiments below extend this fixture to worker cache state, router recovery, and endpoint selection.

## Single-worker integration

On a networked Docker host with Bash, curl, Git and Python, run:

    ./smoke.sh

The script builds the [simulator source](https://github.com/llm-d/llm-d-inference-sim/tree/3801fb578cdd7d3319f531ab01aa668a59ff937b), starts a fresh CPU worker, submits an identical prompt twice, and saves response JSON, logs, commit ID and three Prometheus snapshots under results/smoke.*. Compare the cold and warm increments in vllm:prefix_cache_hits_total alongside vllm:prefix_cache_queries_total. The first attempt uses the built-in tokenizer. The pinned README describes a simulated tokenizer while the KV guide also lists a render sidecar as a prerequisite. A response and increasing warm hit count are separate checks.

For subsequent integration, run the relay between a reachable worker PUB endpoint and a router SUB endpoint, wait for subscriptions, and verify a delivered warmup batch before injecting loss. Use one worker stream per relay in the initial experiment. Record a healthy trace to identify the removal batch before selecting its topic and sequence. The relay omits the entire selected batch, including any other events bundled with it. Keep replay traffic separate so the router can exercise its normal recovery.

    python relay.py --source tcp://127.0.0.1:5557 --sink tcp://127.0.0.1:5558
    python relay.py --source tcp://127.0.0.1:5557 --sink tcp://127.0.0.1:5558 --drop-topic WORKER_TOPIC --drop-sequence 11

Run these commands in separate trials. The live relay is prepared for integration. Only its shared forwarding function was exercised locally. The [router revision inspected](https://github.com/llm-d/llm-d-router/commit/df4ecfe138b24bca6b8baa18af2789c9bd2cb067) already includes a full-replay recovery fix. The subscriber experiment below exercises replay at that revision.

## Live eviction capture and matched replay

Run `python eviction.py` from this directory with Docker, pyzmq, msgpack and the pinned image built by smoke.sh. The recorded runs used pyzmq 27.3.0 and msgpack 1.1.2. On this Studio we installed msgpack with `python -m pip install --target /tmp/kv-events-deps msgpack==1.1.2` and ran `PYTHONPATH=/tmp/kv-events-deps python eviction.py`. The worker runs on CPU with loopback-only published ports. Each invocation creates a fresh evidence directory.

The cache holds two 16-token blocks. Request a 32-token prefix twice, fill both blocks with a different prompt, then revisit the first prefix. Record the HTTP responses, counters and three-frame ZeroMQ batches. Replay those captured frames through the relay twice, withholding the first pressure-phase eviction in one replay. The observer tracks a set of block hashes and applies delivered events in order. The observation window ends 500 ms after the last frame per request.

In [the repeated run](results/eviction.r9mby591/), worker cache hits per request were 0, 32, 0 and 0 tokens. The cumulative hit counter ended at 32 for 128 queried tokens. After pressure, the healthy observer retained zero original blocks. Omitting sequence 1 left one stale entry. Sequences 2 and 3 arrived before the revisit, giving a sequence-aware subscriber evidence of the gap. The [first run](results/eviction.59h72kod/) produced the same counts. Use the repeated run for worker stderr. The worker logged a PUB peer compatibility warning, although the SUB capture received contiguous sequences 0 through 6.

The single-worker smoke and live capture both ran in this Studio. The next integration question is whether the pinned router subscriber requests replay after this gap and removes the stale entry before another routing decision.

## Router subscriber experiment

Run `./router/run.sh` from the project directory. It fetches a pinned checkout and runs a Go test overlay against the upstream subscriber, event decoder and in-memory block index in a CPU-only Docker container. To reuse a clean checkout at the exact revision, set `ROUTER_SRC` to its absolute path. The first run builds Go dependencies. Docker volumes cache those dependencies and build objects for later runs.

The test loads payloads and sequence numbers from `results/eviction.r9mby591/frames.jsonl`. It uses the upstream harness's topic, endpoint identity and test replay server. Across four conditions it varies delivery of sequence 1 and availability of replay. Each condition starts with both original blocks indexed. The harness pauses for 500 ms after delivering or withholding sequence 1. It then sends sequence 2, inspects the index, sends the replacement store at sequence 3, and checks residency using request keys. It stops before the recorded revisit would store the old prefix again. All conditions run three times.

The pause and checkpoints are imposed by the test. They isolate state transitions and cannot estimate production time to recovery, route choice or request latency.

[All 12 trials passed](results/router.51tzr7/test.log). With sequence 1 withheld, both configurations still listed two original blocks at the 500 ms checkpoint, one more than the delivered control. On receipt of sequence 2, the replay-enabled subscriber requested history once starting at 1. By the final checkpoint it listed zero original and two replacement blocks, matching the healthy run. With both recovery endpoints disabled, the same omission left the second original block indexed alongside both replacements. Since the first original block was absent, a contiguous-prefix scorer might give the worker no credit for that stale second block. Testing the scorer and the selected worker is a separate experiment.

## Does an omitted eviction affect selection?

Run `./router/run.sh selection` to exercise the pinned precise-prefix producer, default prefix scorer and max-score picker. The test decodes sequences 0 through 3 from the saved worker A capture, applies them synchronously to the upstream index consumer, and scores the original 32 token IDs at three checkpoints. Worker B is a controlled index entry holding the first 16-token block. Both candidates are eligible and the prefix scorer is the only preference. This fixture bypasses transport recovery to isolate the consequences of a particular index state.

Three conditions replay the same worker events: deliver all, omit sequence 1 (the second block's removal), or omit sequence 2 (the first block's removal). Each checkpoint invokes the picker twice against a fixed index so the two choices cover a complete two-endpoint round-robin tie. These are selection calls, without HTTP dispatch, elapsed-time simulation, or request-induced cache updates. The runner repeats each condition three times and writes fresh environment and test logs to `results/router.*`.

[Selection results, 2026-12-07](results/router.GZyhdF/resumed.log): all nine trials passed. At the final checkpoint A scored 0 when both removals arrived or only its second block remained in the index. B scored 0.5 and won both picks in either case. With the first block's removal withheld, A incorrectly scored 0.5 and won one of two picks in every repeat. At the earlier checkpoint, withholding the second block's removal also inflated A's score from 0.5 to 1.0 and changed a tie into two picks for A. The capture establishes event order; the checkpoint does not establish how frequently requests arrive between events.
