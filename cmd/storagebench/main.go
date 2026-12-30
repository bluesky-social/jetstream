// Command storagebench measures disaggregated storage (design §22) against
// real PostgreSQL and S3, normally the `just up` environment: `just
// storagebench write` drives the hot writer at production rates, `just
// storagebench footers` times a pod start over a pop1-sized synthetic
// catalog, `just storagebench bootstrap` drives a bootstrapping leader's
// writers and reports fenced transactions per second, `just storagebench
// retryscan` times the failed-repo retry pass's scan of metadata_kv, and
// `just storagebench compaction` measures the leader's tombstone rebuild and
// a compaction pass's block fetches. Each run creates a scratch database and
// a fresh object prefix, and drops the database when it finishes.
//
// The PostgreSQL URL holds a password, so it is only ever printed through
// pgstore.RedactURL.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"runtime/pprof"
	"syscall"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/catalog/follower"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/leader"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/objstore/objcache"
	"github.com/bluesky-social/jetstream/internal/objstore/protocol"
	"github.com/bluesky-social/jetstream/internal/objstore/s3"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgfixture"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/urfave/cli/v3"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := newApp().Run(ctx, os.Args); err != nil {
		fmt.Fprintln(os.Stderr, "storagebench:", err)
		os.Exit(1)
	}
}

// stopProfile ends the --cpuprofile profile, if one is running.
var stopProfile = func() {}

func newApp() *cli.Command {
	return &cli.Command{
		Name:  "storagebench",
		Usage: "Measure disaggregated storage against PostgreSQL and S3 (design §22)",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "pg-url",
				Usage:   "PostgreSQL maintenance URL; its role needs CREATEDB. Each run uses a scratch database",
				Sources: cli.EnvVars("JETSTREAM_BENCH_PG_URL"),
			},
			&cli.StringFlag{
				Name:    "probe-pg-url",
				Usage:   "Optional PostgreSQL URL (e.g. Toxiproxy :15433) used for timed probe phases while fixtures seed over --pg-url",
				Sources: cli.EnvVars("JETSTREAM_BENCH_PROBE_PG_URL"),
			},
			&cli.StringFlag{Name: "s3-endpoint", Sources: cli.EnvVars("JETSTREAM_S3_ENDPOINT")},
			&cli.StringFlag{
				Name:    "probe-s3-endpoint",
				Usage:   "Optional S3 endpoint (e.g. Toxiproxy :18334) used for timed probe phases while fixtures seed over --s3-endpoint",
				Sources: cli.EnvVars("JETSTREAM_BENCH_PROBE_S3_ENDPOINT"),
			},
			&cli.StringFlag{Name: "s3-region", Value: "us-east-1", Sources: cli.EnvVars("JETSTREAM_S3_REGION")},
			&cli.StringFlag{Name: "s3-bucket", Sources: cli.EnvVars("JETSTREAM_S3_BUCKET")},
			&cli.BoolFlag{Name: "s3-path-style", Value: true, Sources: cli.EnvVars("JETSTREAM_S3_PATH_STYLE")},
			&cli.IntFlag{Name: "pg-max-conns", Value: pgstore.DefaultMaxConns},
			&cli.DurationFlag{Name: "pg-read-statement-timeout", Value: pgstore.DefaultReadStatementTimeout},
			&cli.BoolFlag{Name: "keep", Usage: "Keep the scratch database instead of dropping it"},
			&cli.StringFlag{Name: "log-level", Value: "warn", Usage: "debug|info|warn|error, for the components under test"},
			&cli.StringFlag{Name: "cpuprofile", Usage: "Write a CPU profile of the whole run to this file"},
		},
		Before: func(ctx context.Context, cmd *cli.Command) (context.Context, error) {
			path := cmd.String("cpuprofile")
			if path == "" {
				return ctx, nil
			}
			f, err := os.Create(path)
			if err != nil {
				return ctx, err
			}
			if err := pprof.StartCPUProfile(f); err != nil {
				_ = f.Close()
				return ctx, err
			}
			stopProfile = func() {
				pprof.StopCPUProfile()
				_ = f.Close()
			}
			return ctx, nil
		},
		After: func(context.Context, *cli.Command) error {
			stopProfile()
			return nil
		},
		Commands: []*cli.Command{
			writeCommand(), footersCommand(), calibrateCommand(), bootstrapCommand(), retryScanCommand(), compactionCommand(), resyncCommand(),
		},
	}
}

// bench is one run's scratch catalog and object prefix.
type bench struct {
	logger     *slog.Logger
	pgURL      string // the scratch database: holds the password
	probePGURL string // optional proxy URL for timed probes (defaults to pgURL)
	pg         *pgstore.Store
	blob       objstore.Blob
	probeBlob  objstore.Blob
	archive    catalog.ArchiveRow
	close      func()
}

func openBench(ctx context.Context, cmd *cli.Command) (*bench, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(cmd.String("log-level"))); err != nil {
		return nil, fmt.Errorf("--log-level: %w", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	admin := cmd.String("pg-url")
	switch {
	case admin == "":
		return nil, errors.New("--pg-url (JETSTREAM_BENCH_PG_URL) is required")
	case cmd.String("s3-endpoint") == "" || cmd.String("s3-bucket") == "":
		return nil, errors.New("--s3-endpoint and --s3-bucket (JETSTREAM_S3_ENDPOINT, JETSTREAM_S3_BUCKET) are required")
	}

	scratchURL, drop, err := pgfixture.CreateDatabase(ctx, admin)
	if err != nil {
		return nil, err
	}
	probeURL := scratchURL
	if rawProbe := cmd.String("probe-pg-url"); rawProbe != "" {
		probeURL, err = redirectDBURL(scratchURL, rawProbe)
		if err != nil {
			dctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			_ = drop(dctx)
			cancel()
			return nil, fmt.Errorf("--probe-pg-url: %w", err)
		}
	}
	b := &bench{logger: logger, pgURL: scratchURL, probePGURL: probeURL}
	b.close = func() {
		if b.pg != nil {
			b.pg.Close()
		}
		if cmd.Bool("keep") {
			fmt.Printf("kept scratch database %s\n", pgstore.RedactURL(scratchURL))
			return
		}
		dctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := drop(dctx); err != nil {
			fmt.Fprintln(os.Stderr, "storagebench:", err)
		}
	}
	fail := func(err error) (*bench, error) {
		b.close()
		return nil, err
	}
	if b.pg, err = b.openStore(ctx, cmd, nil); err != nil {
		return fail(err)
	}
	var id [16]byte
	_, _ = rand.Read(id[:])
	if err := b.pg.Initialize(ctx, id); err != nil {
		return fail(err)
	}
	if b.archive, err = b.pg.CheckVersions(ctx); err != nil {
		return fail(err)
	}

	var prefix [8]byte
	_, _ = rand.Read(prefix[:])
	objPrefix := "storagebench/" + hex.EncodeToString(prefix[:]) + "/"
	// Credentials come from the AWS default chain, as in production.
	b.blob, err = s3.New(ctx, s3.Config{
		Endpoint:  cmd.String("s3-endpoint"),
		Region:    cmd.String("s3-region"),
		Bucket:    cmd.String("s3-bucket"),
		Prefix:    objPrefix,
		PathStyle: cmd.Bool("s3-path-style"),
	})
	if err != nil {
		return fail(err)
	}
	b.probeBlob = b.blob
	if probeS3 := cmd.String("probe-s3-endpoint"); probeS3 != "" && probeS3 != cmd.String("s3-endpoint") {
		b.probeBlob, err = s3.New(ctx, s3.Config{
			Endpoint:  probeS3,
			Region:    cmd.String("s3-region"),
			Bucket:    cmd.String("s3-bucket"),
			Prefix:    objPrefix,
			PathStyle: cmd.Bool("s3-path-style"),
		})
		if err != nil {
			return fail(err)
		}
	}
	if err := objstore.Probe(ctx, b.blob, b.archive.ArchiveID); err != nil {
		return fail(err)
	}
	fmt.Printf("database %s, archive %s, bucket %s at %s\n", pgstore.RedactURL(scratchURL),
		objstore.FormatUUID(b.archive.ArchiveID), cmd.String("s3-bucket"), cmd.String("s3-endpoint"))
	if b.probePGURL != b.pgURL {
		fmt.Printf("probe    %s, s3 at %s\n", pgstore.RedactURL(b.probePGURL),
			orDefault(cmd.String("probe-s3-endpoint"), cmd.String("s3-endpoint")))
	}
	return b, nil
}

func orDefault(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

// redirectDBURL copies the scratch database name from scratchURL onto the
// host/port/credentials of probeURL so fixtures seed fast on direct Postgres
// while timed probes run through a WAN proxy (e.g. Toxiproxy :15433).
func redirectDBURL(scratchURL, probeURL string) (string, error) {
	su, err := url.Parse(scratchURL)
	if err != nil {
		return "", err
	}
	pu, err := url.Parse(probeURL)
	if err != nil {
		return "", err
	}
	if pu.Host == "" {
		return "", errors.New("probe URL must include a host")
	}
	pu.Path = su.Path
	return pu.String(), nil
}

// openStore opens another pool on the scratch database, as a second pod
// would.
func (b *bench) openStore(ctx context.Context, cmd *cli.Command, m *pgstore.Metrics) (*pgstore.Store, error) {
	return pgstore.Open(ctx, pgstore.Config{
		URL:                  b.pgURL,
		MaxConns:             int32(cmd.Int("pg-max-conns")),
		ReadStatementTimeout: cmd.Duration("pg-read-statement-timeout"),
		Metrics:              m,
	})
}

// openProbeStore opens a pool targeting probePGURL (e.g. Toxiproxy) for timed
// measurement phases.
func (b *bench) openProbeStore(ctx context.Context, cmd *cli.Command, m *pgstore.Metrics) (*pgstore.Store, error) {
	return pgstore.Open(ctx, pgstore.Config{
		URL:                  b.probePGURL,
		MaxConns:             int32(cmd.Int("pg-max-conns")),
		ReadStatementTimeout: cmd.Duration("pg-read-statement-timeout"),
		Metrics:              m,
	})
}

// pod is one simulated pod's metrics, on its own registry so two pods can
// share a process.
type pod struct {
	reg      *prometheus.Registry
	catalog  *catalog.Metrics
	protocol *protocol.Metrics
	ingest   *ingest.Metrics
	follower *follower.Metrics
	manifest *manifest.Metrics
	memory   *obs.MemoryMetrics
	leader   *leader.Metrics
}

func newPod() *pod {
	reg := prometheus.NewRegistry()
	return &pod{
		reg:      reg,
		catalog:  catalog.NewMetrics(reg),
		protocol: protocol.NewMetrics(reg),
		ingest:   ingest.NewMetrics(reg),
		follower: follower.NewMetrics(reg),
		manifest: manifest.NewMetrics(reg),
		memory:   obs.NewMemoryMetrics(reg),
		leader:   leader.NewMetrics(reg),
	}
}

// newFollower builds a pod's catalog follower over db, with a remote
// manifest so it loads footers the way a pod does at start.
func (b *bench) newFollower(p *pod, db *pgstore.Store, cache *objcache.Cache, pollInterval, maxViewAge time.Duration, readConcurrency int) (*follower.Follower, *manifest.Manifest, error) {
	mft, err := manifest.NewRemote(manifest.Options{Logger: b.logger, Metrics: p.manifest})
	if err != nil {
		return nil, nil, err
	}
	f, err := follower.New(follower.Config{
		DB:              db,
		Listener:        db,
		Blob:            b.probeBlob,
		ArchiveID:       b.archive.ArchiveID,
		Cache:           cache,
		Manifest:        mft,
		PollInterval:    pollInterval,
		MaxViewAge:      maxViewAge,
		ReadConcurrency: readConcurrency,
		ReadLogBytes:    256 << 20,
		Logger:          b.logger,
		Metrics:         p.follower,
		CatalogMetrics:  p.catalog,
		ProtocolMetrics: p.protocol,
		IngestMetrics:   p.ingest,
	})
	if err != nil {
		return nil, nil, err
	}
	return f, mft, nil
}
