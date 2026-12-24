package subscribe

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	metricsNamespace = "jetstream"
	metricsSubsystem = "subscribe"
)

// Metrics owns the prometheus series for the subscribe package. A nil
// *Metrics is a valid zero-value: every method is a no-op, so tests can
// skip metric registration entirely. Mirrors the convention in
// internal/ingest/live/metrics.go.
type Metrics struct {
	Subscribers         *prometheus.GaugeVec
	CleanDisconnects    prometheus.Counter
	Disconnects         *prometheus.CounterVec
	EventsSent          *prometheus.CounterVec
	EventsSkippedSync   prometheus.Counter
	EventsSkippedResync prometheus.Counter
	EncodeErrors        prometheus.Counter

	// Compression observability (2026-07-09, #294): payload bytes written
	// and pre-compression JSON bytes, labeled by negotiated scheme, so the
	// scheme population mix, per-scheme egress, and the zstd compression
	// ratio are all visible in production.
	BytesSent    *prometheus.CounterVec
	BytesEncoded *prometheus.CounterVec

	// Added in 2026-05-27 v1-filtering port:
	EventsFiltered      prometheus.Counter
	EventsOversize      prometheus.Counter
	OptionsUpdates      prometheus.Counter
	OptionsUpdateErrors *prometheus.CounterVec

	// Added in 2026-05-28 v1-cursor port:
	CursorRequests       *prometheus.CounterVec
	CursorResolveSeconds prometheus.Histogram

	// Pull-fanout series (2026-05-31):
	HotReads         prometheus.Counter
	ColdReads        prometheus.Counter
	ColdThrottle     prometheus.Counter
	AdversarialDrops prometheus.Counter
	GapJumps         prometheus.Counter
	GapValuesSkipped prometheus.Counter

	// Proposal-0015 negotiation observability (#318): whether v2
	// connections explicitly offered xrpc.v1.json or fell back to the
	// lexicon default. Both get identical framing; the label shows
	// client-ecosystem adoption of explicit negotiation.
	SubprotocolNegotiations *prometheus.CounterVec
}

// NewMetrics registers the subscribe series against reg. Calls
// reg.MustRegister, which panics if these are already registered.
// Construct exactly once per process.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Subscribers: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "subscribers",
			Help: "Current number of connected /subscribe websocket clients, by negotiated compression scheme (none, deflate, zstd).",
		}, []string{"compression"}),
		CleanDisconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "clean_disconnects_total",
			Help: "Number of /subscribe connections closed by the client or normal shutdown.",
		}),
		Disconnects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "disconnects_total",
			Help: "Number of streaming /subscribe connections the server ended, by reason: write_timeout (a frame did not drain within the write timeout), write_error, ping_failed, consumer_too_slow, store_unavailable, read_error, stalled_cursor. Client closes and shutdown are clean_disconnects_total.",
		}, []string{"reason"}),
		EventsSent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "events_sent_total",
			Help: "Number of JSON frames the handler has written to its websocket clients, by negotiated compression scheme.",
		}, []string{"compression"}),
		BytesSent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "bytes_sent_total",
			Help: "Websocket payload bytes written to /subscribe clients, by negotiated compression scheme. For scheme=zstd this is the post-compression frame size; deflate compresses inside the websocket library, so scheme=deflate counts pre-compression bytes (kernel-level egress is the authoritative wire measure there).",
		}, []string{"compression"}),
		BytesEncoded: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "bytes_encoded_total",
			Help: "Pre-compression JSON bytes of frames written to /subscribe clients, by negotiated compression scheme. bytes_sent_total/bytes_encoded_total is the delivered compression ratio for scheme=zstd.",
		}, []string{"compression"}),
		EventsSkippedSync: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name:        "events_skipped_total",
			Help:        "Events deliberately not emitted on the v1-compat wire format.",
			ConstLabels: prometheus.Labels{"reason": "sync"},
		}),
		EventsSkippedResync: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name:        "events_skipped_total",
			Help:        "Events deliberately not emitted on the v1-compat wire format.",
			ConstLabels: prometheus.Labels{"reason": "resync_replacement"},
		}),
		EncodeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "encode_errors_total",
			Help: "Number of segment.Events the encoder failed to render to JSON.",
		}),
		EventsFiltered: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "events_filtered_total",
			Help: "Events the per-subscriber Filter dropped before encoding (Wants returned false).",
		}),
		EventsOversize: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "events_oversize_total",
			Help: "Encoded frames dropped because their size exceeded the subscriber's maxMessageSizeBytes.",
		}),
		OptionsUpdates: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "options_updates_total",
			Help: "Number of successful options_update messages applied to a connected subscriber.",
		}),
		OptionsUpdateErrors: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricsNamespace, Subsystem: metricsSubsystem,
				Name: "options_update_errors_total",
				Help: "Subscriber-sourced messages rejected. Reason label is one of: oversize, bad_envelope_json, bad_payload_json, invalid_options.",
			},
			[]string{"reason"},
		),
		CursorRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "cursor_requests_total",
			Help: "Number of /subscribe connections by cursor resolution mode. Mode is one of: live, seq, time_us, clamped, gap_clamped, disabled, unavailable, too_old (v2 seq cursor below the lookback floor, rejected with HTTP 400), resolve_failed (server-side segment read/decode fault during timestamp translation, returned as HTTP 503).",
		}, []string{"mode"}),
		CursorResolveSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name:    "cursor_resolve_seconds",
			Help:    "Wall-clock duration of ResolveCursor (parse + manifest lookup + optional block scan).",
			Buckets: prometheus.ExponentialBuckets(0.0001, 4, 8),
		}),
		HotReads: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "hot_reads_total",
			Help: "Number of ReadFrom calls served from the writer readable log.",
		}),
		ColdReads: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "cold_reads_total",
			Help: "Number of ReadFrom calls that fell through to the cold (disk) reader.",
		}),
		ColdThrottle: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "cold_throttle_seconds_total",
			Help: "Time subscribers spent waiting on the per-process cold read budget (JETSTREAM_SUBSCRIBE_COLD_EVENTS_PER_SEC).",
		}),
		AdversarialDrops: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "adversarial_drops_total",
			Help: "Number of /subscribe connections dropped by the adversarially-slow detector.",
		}),
		GapJumps: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "seq_gap_jumps_total",
			Help: "Number of cold-replay jumps across durable registered sequence vacancies.",
		}),
		GapValuesSkipped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "seq_gap_values_skipped_total",
			Help: "Number of vacant sequence values crossed by cold replay.",
		}),
		SubprotocolNegotiations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Subsystem: metricsSubsystem,
			Name: "subprotocol_negotiations_total",
			Help: "network.bsky.jetstream.subscribeEvents connections by Sec-WebSocket-Protocol outcome: negotiated (client offered xrpc.v1.json, server echoed it) or default (no recognized offer; lexicon-declared default applies). Framing is identical either way.",
		}, []string{"outcome"}),
	}
	reg.MustRegister(
		m.Subscribers, m.CleanDisconnects, m.Disconnects,
		m.EventsSent, m.BytesSent, m.BytesEncoded,
		m.EventsSkippedSync, m.EventsSkippedResync, m.EncodeErrors,
		m.EventsFiltered, m.EventsOversize,
		m.OptionsUpdates, m.OptionsUpdateErrors,
		m.CursorRequests, m.CursorResolveSeconds,
		m.HotReads, m.ColdReads, m.ColdThrottle, m.AdversarialDrops,
		m.GapJumps, m.GapValuesSkipped,
		m.SubprotocolNegotiations,
	)
	for _, r := range disconnectReasons {
		m.Disconnects.WithLabelValues(r)
	}
	return m
}

// Reasons for incDisconnect, pinned so callers can't drift the label
// cardinality.
const (
	disconnectWriteTimeout     = "write_timeout"
	disconnectWriteError       = "write_error"
	disconnectPingFailed       = "ping_failed"
	disconnectConsumerTooSlow  = "consumer_too_slow"
	disconnectStoreUnavailable = "store_unavailable"
	disconnectReadError        = "read_error"
	disconnectStalledCursor    = "stalled_cursor"
)

var disconnectReasons = []string{
	disconnectWriteTimeout, disconnectWriteError, disconnectPingFailed,
	disconnectConsumerTooSlow, disconnectStoreUnavailable, disconnectReadError,
	disconnectStalledCursor,
}

func (m *Metrics) incDisconnect(reason string) {
	if m != nil {
		m.Disconnects.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) incSubprotocolNegotiation(outcome string) {
	if m == nil {
		return
	}
	m.SubprotocolNegotiations.WithLabelValues(outcome).Inc()
}

// Compression scheme labels. Pinned as constants so callers can't drift
// the label cardinality (mirrors the optionsUpdateErrorReason convention).
const (
	compressionSchemeNone    = "none"
	compressionSchemeDeflate = "deflate"
	compressionSchemeZstd    = "zstd"
)

func (m *Metrics) incSubscribers(scheme string) {
	if m != nil {
		m.Subscribers.WithLabelValues(scheme).Inc()
	}
}
func (m *Metrics) decSubscribers(scheme string) {
	if m != nil {
		m.Subscribers.WithLabelValues(scheme).Dec()
	}
}
func (m *Metrics) incCleanDisconnects() {
	if m != nil {
		m.CleanDisconnects.Inc()
	}
}

type subscriberBatchMetrics struct {
	eventsSent          int
	payloadBytes        int
	encodedBytes        int
	eventsSkippedSync   int
	eventsSkippedResync int
	encodeErrors        int
	eventsFiltered      int
	eventsOversize      int
}

func (m *Metrics) addSubscriberBatch(scheme string, b subscriberBatchMetrics) {
	if m == nil {
		return
	}
	if b.eventsSent > 0 {
		m.EventsSent.WithLabelValues(scheme).Add(float64(b.eventsSent))
		m.BytesSent.WithLabelValues(scheme).Add(float64(b.payloadBytes))
		m.BytesEncoded.WithLabelValues(scheme).Add(float64(b.encodedBytes))
	}
	if b.eventsSkippedSync > 0 {
		m.EventsSkippedSync.Add(float64(b.eventsSkippedSync))
	}
	if b.eventsSkippedResync > 0 {
		m.EventsSkippedResync.Add(float64(b.eventsSkippedResync))
	}
	if b.encodeErrors > 0 {
		m.EncodeErrors.Add(float64(b.encodeErrors))
	}
	if b.eventsFiltered > 0 {
		m.EventsFiltered.Add(float64(b.eventsFiltered))
	}
	if b.eventsOversize > 0 {
		m.EventsOversize.Add(float64(b.eventsOversize))
	}
}
func (m *Metrics) incOptionsUpdates() {
	if m != nil {
		m.OptionsUpdates.Inc()
	}
}

// Reasons for incOptionsUpdateError. Defined as constants so callers can't
// drift the label cardinality. Kept unexported — these are pinned to the
// handler in this package; widening the surface invites accidental drift.
const (
	optionsUpdateErrorReasonOversize        = "oversize"
	optionsUpdateErrorReasonBadEnvelopeJSON = "bad_envelope_json"
	optionsUpdateErrorReasonBadPayloadJSON  = "bad_payload_json"
	optionsUpdateErrorReasonInvalidOptions  = "invalid_options"
)

func (m *Metrics) incOptionsUpdateError(reason string) {
	if m != nil {
		m.OptionsUpdateErrors.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) incCursorRequests(mode string) {
	if m != nil {
		m.CursorRequests.WithLabelValues(mode).Inc()
	}
}

func (m *Metrics) observeCursorResolveSeconds(d float64) {
	if m != nil {
		m.CursorResolveSeconds.Observe(d)
	}
}

func (m *Metrics) incHotReads() {
	if m == nil {
		return
	}
	m.HotReads.Inc()
}
func (m *Metrics) incColdReads() {
	if m == nil {
		return
	}
	m.ColdReads.Inc()
}
func (m *Metrics) addColdThrottle(d time.Duration) {
	if m == nil {
		return
	}
	m.ColdThrottle.Add(d.Seconds())
}
func (m *Metrics) incAdversarialDrops() {
	if m == nil {
		return
	}
	m.AdversarialDrops.Inc()
}

func (m *Metrics) incGapJump(start, end uint64) {
	if m == nil {
		return
	}
	m.GapJumps.Inc()
	m.GapValuesSkipped.Add(float64(end - start))
}
