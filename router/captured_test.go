// Integration experiment for llm-d-router's pinned kvevents test harness.
package kvevents_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/llm-d/llm-d-router/pkg/kvevents/engineadapter"
	"os"
	"testing"
	"time"

	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// Match the upstream harness topology with the replay and snapshot URLs empty.
func liveOnlyHarness(t *testing.T) *replayHarness {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	index, err := kvblock.NewIndex(ctx, kvblock.DefaultIndexConfig())
	require.NoError(t, err)
	db, err := kvblock.NewChunkedTokenDatabase(kvblock.DefaultTokenProcessorConfig())
	require.NoError(t, err)
	pool, err := kvevents.NewPool(kvevents.DefaultConfig(), index, db, engineadapter.NewVLLMAdapter())
	require.NoError(t, err)
	pool.Start(ctx)
	t.Cleanup(func() { pool.Shutdown(ctx) })
	pub := zmq4.NewPub(ctx)
	endpoint := listenEphemeral(t, pub)
	t.Cleanup(func() { pub.Close() })
	manager := kvevents.NewSubscriberManager(pool)
	require.NoError(t, manager.EnsureSubscriber(ctx, "test-pod", "10.0.0.1:8000", endpoint, "", "", "kv@", true))
	t.Cleanup(func() { manager.Shutdown(ctx) })
	time.Sleep(150 * time.Millisecond)
	return &replayHarness{ctx: ctx, index: index, pub: pub, topic: []byte("kv@10.0.0.1:8000@TestModel"), buffer: &replayBuffer{}}
}

func TestCapturedEviction(t *testing.T) {
	f, err := os.Open(os.Getenv("KV_CAPTURE"))
	require.NoError(t, err)
	defer f.Close()
	var batches []replayMessage
	var hashes [][]uint64
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var row struct{ Frames []string }
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &row))
		require.Len(t, row.Frames, 3)
		seq, err := hex.DecodeString(row.Frames[1])
		require.NoError(t, err)
		require.Len(t, seq, 8)
		payload, err := hex.DecodeString(row.Frames[2])
		require.NoError(t, err)
		var batch struct {
			_msgpack struct{} `msgpack:",as_array"`
			Time     float64
			Events   []struct {
				Hashes []uint64 `msgpack:"block_hashes"`
			}
			Rank int
		}
		require.NoError(t, msgpack.Unmarshal(payload, &batch))
		require.Len(t, batch.Events, 1)
		require.Equal(t, uint64(len(batches)), binary.BigEndian.Uint64(seq))
		batches = append(batches, replayMessage{seq: binary.BigEndian.Uint64(seq), payload: payload})
		hashes = append(hashes, batch.Events[0].Hashes)
	}
	require.NoError(t, scanner.Err())
	require.Len(t, batches, 7)
	require.Len(t, hashes[0], 2)
	require.ElementsMatch(t, hashes[0], append(append([]uint64{}, hashes[1]...), hashes[2]...))
	for _, treatment := range []string{"delivered", "withheld", "withheld_no_replay", "delivered_no_replay"} {
		t.Run(treatment, func(t *testing.T) {
			liveOnly := treatment == "withheld_no_replay" || treatment == "delivered_no_replay"
			delivered := treatment == "delivered" || treatment == "delivered_no_replay"
			var h *replayHarness
			if liveOnly {
				h = liveOnlyHarness(t)
			} else {
				h = newReplayHarness(t, nil, false)
			}
			keys := make(map[uint64]kvblock.BlockHash)
			present := func(hash uint64) bool {
				key, found := keys[hash]
				if !found {
					resolved, err := h.index.GetRequestKey(h.ctx, kvevents.ModelEngineKey("TestModel", hash))
					if err != nil {
						return false
					}
					key = resolved
					keys[hash] = key
				}
				hits, err := h.index.Lookup(h.ctx, []kvblock.BlockHash{key}, nil)
				require.NoError(t, err)
				for _, hit := range hits[key] {
					if hit.PodIdentifier == "10.0.0.1:8000" {
						return true
					}
				}
				return false
			}
			count := func(keys []uint64) int {
				n := 0
				for _, hash := range keys {
					if present(hash) {
						n++
					}
				}
				return n
			}
			send := func(i int) { h.send(t, batches[i].seq, batches[i].payload) }
			send(0)
			require.Eventually(t, func() bool { return count(hashes[0]) == 2 }, 3*time.Second, 5*time.Millisecond)
			initialRequests := h.buffer.requests.Load()
			h.buffer.set(batches[:2]...)
			if delivered {
				send(1)
			}
			time.Sleep(500 * time.Millisecond)
			quiet := count(hashes[0])
			t.Logf("after 500ms quiet: original=%d replay_requests_since_warmup=%d", quiet, h.buffer.requests.Load()-initialRequests)
			require.EqualValues(t, initialRequests, h.buffer.requests.Load())
			if delivered {
				require.Equal(t, 1, quiet)
			} else {
				require.Equal(t, 2, quiet)
			}
			h.buffer.set(batches[:3]...)
			send(2)
			expectedOriginal := 0
			if liveOnly && !delivered {
				expectedOriginal = 1
			}
			require.Eventually(t, func() bool { return count(hashes[0]) == expectedOriginal }, 3*time.Second, 5*time.Millisecond)
			send(3)
			require.Eventually(t, func() bool { return count(hashes[3]) == 2 }, 3*time.Second, 5*time.Millisecond)
			requests := h.buffer.requests.Load() - initialRequests
			t.Logf("before revisit: original=%d replacement=%d extra_replay_requests=%d last_start=%d",
				count(hashes[0]), count(hashes[3]), requests, h.buffer.lastStartSeq.Load())
			if treatment == "withheld" {
				require.EqualValues(t, 1, requests)
				require.EqualValues(t, 1, h.buffer.lastStartSeq.Load())
			} else {
				require.Zero(t, requests)
			}
		})
	}
}
