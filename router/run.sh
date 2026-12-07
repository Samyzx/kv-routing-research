#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
revision=df4ecfe138b24bca6b8baa18af2789c9bd2cb067
case "${1:-subscriber}" in
  subscriber) package=pkg/kvevents; file=captured_test.go; test_name=TestCapturedEviction ;;
  selection) package=pkg/epp/framework/plugins/requesthandling/dataproducer/preciseprefixcache; file=selection_test.go; test_name=TestCapturedSelection ;;
  *) echo "Usage: $0 [subscriber|selection]" >&2; exit 2 ;;
esac
src=${ROUTER_SRC:-}
if [[ -z "$src" ]]; then
  src=$(mktemp -d)
  git -C "$src" init -q
  git -C "$src" fetch -q --depth 1 https://github.com/llm-d/llm-d-router.git "$revision"
  git -C "$src" checkout -q --detach FETCH_HEAD
fi
[[ $(git -C "$src" rev-parse HEAD) == "$revision" ]]
[[ -z $(git -C "$src" status --porcelain) ]]
capture="$PWD/results/eviction.r9mby591/frames.jsonl"
run=$(mktemp -d "$PWD/results/router.XXXXXX")
echo "$run"
image=golang:1.27.4
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
{
  echo "revision=$revision"
  docker image inspect --format '{{.Id}}' "$image"
  docker info --format '{{.ServerVersion}} {{.NCPU}} CPUs {{.MemTotal}} bytes'
  lscpu
  sha256sum "$capture" "router/$file"
} > "$run/environment.txt"
printf '{"Replace":{"/src/%s/%s":"/experiment/%s"}}\n' "$package" "$file" "$file" > "$run/overlay.json"
docker run --rm -v "$src:/src:ro" -w /src \
  -v "$PWD/router:/experiment:ro" -v "$run/overlay.json:/overlay.json:ro" \
  -v "$capture:/trace.jsonl:ro" -e KV_CAPTURE=/trace.jsonl \
  -v kvresearch-mod:/go/pkg/mod -v kvresearch-build:/root/.cache/go-build \
  "$image" go test -overlay=/overlay.json -p 3 -count=3 -v -run "^${test_name}$" "./$package" \
  2>&1 | tee "$run/test.log"
