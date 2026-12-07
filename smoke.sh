#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
sha=3801fb578cdd7d3319f531ab01aa668a59ff937b
mkdir -p results
run=$(mktemp -d "$PWD/results/smoke.XXXXXX")
src=$(mktemp -d)
container=''
cleanup() {
  if [[ -n "$container" ]]; then
    docker logs "$container" > "$run/worker.log" 2>&1 || true
    docker rm -f "$container" >/dev/null || true
  fi
  rm -rf "$src"
}
trap cleanup EXIT
echo "Evidence directory $run"
git -C "$src" init -q
git -C "$src" fetch -q --depth=1 https://github.com/llm-d/llm-d-inference-sim.git "$sha"
git -C "$src" checkout -q --detach FETCH_HEAD
git -C "$src" rev-parse HEAD > "$run/commit"
docker build -t "kv-sim:$sha" "$src" > "$run/build.log" 2>&1
container=$(docker run -d -p 127.0.0.1::8000 -e POD_IP=127.0.0.1 "kv-sim:$sha" --model demo --enable-kvcache --zmq-endpoint 'tcp://*:5557' --block-size 16)
url="http://$(docker port "$container" 8000/tcp)"
curl -fsS --retry 30 --retry-delay 1 --retry-connrefused "$url/v1/models" > "$run/models.json"
python -c 'import json; print(json.dumps(dict(model="demo",prompt="one two three four " * 32,max_tokens=1)))' > "$run/request.json"
curl -fsS "$url/metrics" > "$run/before.metrics"
for phase in cold warm; do
  curl -fsS --max-time 60 -H 'Content-Type: application/json' --data-binary @"$run/request.json" "$url/v1/completions" > "$run/$phase.json"
  python -c 'import json,sys; assert json.load(open(sys.argv[1]))["choices"]' "$run/$phase.json"
  curl -fsS "$url/metrics" > "$run/$phase.metrics"
done
