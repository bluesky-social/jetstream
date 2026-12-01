package live

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore/memstore"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

type delayedReplayStore struct{ *replayReadStore }

func (s delayedReplayStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	time.Sleep(100 * time.Millisecond)
	return s.replayReadStore.GetMany(ctx, keys)
}

// Compare the old one-event delivery with the production batch bounds under
// synthetic network latency. Only replay reads incur latency: this isolates their
// intake cost, rather than modeling PostgreSQL writes or verifier throughput.
func TestReplayBatch_WANLatency(t *testing.T) {
	t.Parallel()
	segment.WarmEncoder()
	const total = 2000
	const interval = time.Second / 500 // Synthetic traffic: one identity every ten events.
	commit, _ := buildCommit(t, "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "3l3qo2vutsw2b", struct{ Coll, Rkey string }{"app.bsky.feed.post", "a"})
	commit.Commit.Commit = commit.Commit.Ops[0].CID.Val()
	commit.Commit.Time = "2026-05-21T00:00:00Z"
	frames := make([][]byte, total)
	for i := range frames {
		seq := int64(i + 1)
		if i%10 == 0 {
			frames[i] = encodeIdentityFrame(t, fmt.Sprintf("did:plc:identity%d", i), seq)
		} else {
			commit.Commit.Seq = seq
			body, err := commit.Commit.MarshalCBOR()
			require.NoError(t, err)
			frames[i] = encodeFrame(t, "#commit", body)
		}
	}
	for _, readAhead := range []bool{false, true} {
		t.Run(fmt.Sprintf("read_ahead_%t", readAhead), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				st := delayedReplayStore{&replayReadStore{Store: memstore.New()}}
				conn := newMemConn()
				conn.frames = make(chan []byte, total)
				client, err := streaming.NewClient(streaming.Options{
					URL: "wss://example.invalid/xrpc/com.atproto.sync.subscribeRepos",
					// One worker keeps the repeated commit DID's queue
					// unbounded so this measures backlog, not drops.
					Parallelism: gt.Some(1),
					BatchSize:   gt.Some(1),
					Verifier:    gt.Some[*atmossync.Verifier](nil),
					Dial: gt.Some[streaming.DialFunc](func(context.Context, string, streaming.DialConfig) (streaming.Conn, *http.Response, error) {
						return conn, nil, nil
					}),
				})
				require.NoError(t, err)
				defer func() { _ = client.Close() }()
				start := time.Now()
				var delays []time.Duration
				c, err := Open(Config{
					SegmentsDir: "segments", FS: vfs.NewMem(), Store: st, SeqKey: "seq/next", CursorKey: "relay/cursor",
					RelayURL: "https://example.invalid", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
					Verifier: newTestVerifier(t), SyncStateStore: syncstate.New(st),
					OnEvent: func(ev *segment.Event) {
						delays = append(delays, time.Since(start)-time.Duration(ev.UpstreamRelayCursor-1)*interval)
						if len(delays) == total {
							cancel()
						}
					},
				})
				require.NoError(t, err)
				defer func() { require.NoError(t, c.Close()) }()
				go func() {
					for _, frame := range frames {
						conn.frames <- frame
						time.Sleep(interval)
					}
				}()
				if readAhead {
					stream := newEventStream(client)
					c.stream.Store(stream)
					_, err := c.consumeEvents(ctx, stream)
					require.NoError(t, err)
				} else {
					for batch, err := range client.Events(ctx) {
						require.NoError(t, err)
						require.NoError(t, c.processBatch(ctx, batch))
					}
				}
				require.Len(t, delays, total)
				elapsed := time.Since(start)
				slices.Sort(delays)
				p95 := delays[len(delays)*95/100]
				t.Logf("synthetic replay-read workload: elapsed=%s throughput=%.0f/s reads=%d p95=%s", elapsed, total/elapsed.Seconds(), st.bulk.Load(), p95)
				require.Zero(t, st.gets.Load())
				if !readAhead {
					require.Equal(t, int64(total/10), st.bulk.Load())
					require.Greater(t, elapsed, 19*time.Second)
				} else {
					require.Less(t, st.bulk.Load(), int64(50))
					require.Less(t, elapsed, 4300*time.Millisecond, "must keep up with the source, allowing the final batch to drain")
					require.Less(t, p95, 300*time.Millisecond)
				}
			})
		})
	}
}
