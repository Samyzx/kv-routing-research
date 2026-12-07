// Overlay for the pinned precise prefix cache producer package.
package preciseprefixcache

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	dl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	sched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attr "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/maxscore"
	scorer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/prefix"
	"github.com/llm-d/llm-d-router/pkg/kvcache"
	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
	"github.com/llm-d/llm-d-router/pkg/kvevents/engineadapter"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/apimachinery/pkg/types"
)

func TestCapturedSelection(t *testing.T) {
	f, err := os.Open(os.Getenv("KV_CAPTURE"))
	require.NoError(t, err)
	defer f.Close()
	var batches []kvevents.EventBatch
	var worker, model string
	scan := bufio.NewScanner(f)
	for scan.Scan() && len(batches) < 4 {
		var row struct{ Frames []string }
		require.NoError(t, json.Unmarshal(scan.Bytes(), &row))
		require.Len(t, row.Frames, 3)
		frames := make([][]byte, 3)
		for i, field := range row.Frames {
			frames[i], err = hex.DecodeString(field)
			require.NoError(t, err)
		}
		require.Len(t, frames[1], 8)
		seq := binary.BigEndian.Uint64(frames[1])
		require.Equal(t, uint64(len(batches)), seq)
		pod, name, batch, err := engineadapter.NewVLLMAdapter().ParseMessage(&kvevents.RawMessage{Topic: string(frames[0]), Sequence: seq, Payload: frames[2]})
		require.NoError(t, err)
		if seq == 0 {
			worker, model = pod, name
		}
		require.Equal(t, worker, pod)
		require.Equal(t, model, name)
		require.Len(t, batch.Events, 1)
		batches = append(batches, batch)
	}
	require.NoError(t, scan.Err())
	require.Len(t, batches, 4)
	store := batches[0].Events[0].(*kvevents.BlockStoredEvent)
	require.Len(t, store.Tokens, 32)
	require.Len(t, store.BlockHashes, 2)
	for seq, block := range []int{1, 0} {
		require.Equal(t, store.BlockHashes[block:block+1], batches[seq+1].Events[0].(*kvevents.BlockRemovedEvent).BlockHashes)
	}
	for _, tc := range []struct {
		name         string
		omit         int
		quiet, final float64
	}{
		{"healthy", -1, .5, 0}, {"omit_second_block_removal", 1, 1, 0}, {"omit_first_block_removal", 2, .5, .5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := kvblock.NewChunkedTokenDatabase(kvblock.DefaultTokenProcessorConfig())
			require.NoError(t, err)
			cfg, err := kvcache.NewDefaultConfig()
			require.NoError(t, err)
			idx, err := kvcache.NewKVCacheIndexer(ctx, cfg, db)
			require.NoError(t, err)
			consumer := kvevents.NewIndexConsumer(idx.KVBlockIndex(), db)
			apply := func(pod string, seq int, batch kvevents.EventBatch) {
				require.NoError(t, consumer.ProcessEvents(ctx, kvevents.EventSource{Endpoint: pod, ModelName: model, Sequence: uint64(seq)}, batch))
			}
			apply(worker, 0, batches[0])
			// Hold B fixed at one genuine prefix block in the controlled index.
			other := *store
			other.Tokens = other.Tokens[:16]
			other.BlockHashes = other.BlockHashes[:1]
			apply("worker-b", 0, kvevents.EventBatch{Events: []kvevents.GenericEvent{&other}})
			const producerName = "precise-prefix-cache-producer"
			p := Producer{kvCacheIndexer: idx, dk: attr.PrefixCacheMatchInfoDataKey.WithNonEmptyProducerName(producerName)}
			plug, err := scorer.New(ctx, scorer.PrefixCacheScorerPluginType, producerName)
			require.NoError(t, err)
			picker := maxscore.NewMaxScorePicker(1)
			var endpoints []sched.Endpoint
			var candidates []endpointWithPodID
			for i, id := range []string{worker, "worker-b"} {
				ep := sched.NewEndpoint(&dl.EndpointMetadata{ID: types.NamespacedName{Name: []string{"a", "b"}[i]}}, dl.NewMetrics(), nil)
				endpoints = append(endpoints, ep)
				candidates = append(candidates, endpointWithPodID{endpoint: ep, podID: id})
			}
			format := kvblock.CacheFormat{BlockSize: 16}
			keys, mm, err := computeBlockKeysForTokens(ctx, idx, store.Tokens, nil, "", model, format)
			require.NoError(t, err)
			check := func(phase string, wantA float64) {
				results, err := p.matchEndpointBlockKeys(ctx, trace.SpanFromContext(ctx), nil, candidates, [][]kvblock.BlockHash{keys}, []*mmPromptContent{mm}, format)
				require.NoError(t, err)
				require.NoError(t, p.publishEndpointResults(ctx, results))
				scores := plug.Score(ctx, nil, endpoints)
				picks := map[string]int{}
				for range 2 {
					var options []*sched.ScoredEndpoint
					for _, ep := range endpoints {
						options = append(options, &sched.ScoredEndpoint{Endpoint: ep, Score: scores[ep]})
					}
					chosen := picker.Pick(ctx, options).TargetEndpoints
					require.Len(t, chosen, 1)
					picks[chosen[0].GetMetadata().GetNamespacedName().Name]++
				}
				t.Logf("%s A=%.2f B=%.2f picks_A=%d picks_B=%d", phase, scores[endpoints[0]], scores[endpoints[1]], picks["a"], picks["b"])
				require.Equal(t, wantA, scores[endpoints[0]])
				require.Equal(t, 0.5, scores[endpoints[1]])
				wantPicks := map[float64]int{0: 0, 0.5: 1, 1: 2}
				require.Equal(t, wantPicks[wantA], picks["a"])
			}
			check("warm", 1)
			for seq := 1; seq <= 3; seq++ {
				if seq != tc.omit {
					apply(worker, seq, batches[seq])
				}
				if seq == 1 {
					check("after_first_eviction", tc.quiet)
				}
			}
			check("before_revisit", tc.final)
		})
	}
}
