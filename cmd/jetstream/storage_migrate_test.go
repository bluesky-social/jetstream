package main

import (
	"testing"

	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgtest"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // withClearedEnv mutates the process environment
func TestStorageMigrate_RequiresPGURLAndRedactsPassword(t *testing.T) {
	withClearedEnv(t)
	app := newTestApp()
	var out, errOut lockedBuffer
	app.Writer, app.ErrWriter = &out, &errOut
	err := app.Run(t.Context(), []string{"jetstream", "storage", "migrate"})
	require.ErrorContains(t, err, "JETSTREAM_PG_URL is required")

	app = newTestApp()
	var out2, errOut2 lockedBuffer
	app.Writer, app.ErrWriter = &out2, &errOut2
	err = app.Run(t.Context(), []string{
		"jetstream", "storage", "migrate",
		"--pg-url=postgres://jetstream:" + pgSecret + "@127.0.0.1:1/jetstream?sslmode=disable&connect_timeout=1",
	})
	require.ErrorContains(t, err, "connect to PostgreSQL")
	require.NotContains(t, err.Error()+out2.String()+errOut2.String(), pgSecret)
}

//nolint:paralleltest // withClearedEnv mutates the process environment
func TestStorageMigrate_RealStorage(t *testing.T) {
	pgURL := pgtest.NewDatabase(t)
	store := pgtest.OpenURL(t, pgURL, nil)
	require.NoError(t, store.Initialize(t.Context(), objstore.NewUUID()))
	// Simulate an existing pre-migration v1 DB by removing schema_migrations
	// and dropping the online partial indexes before invoking the CLI.
	_, err := store.Pool().Exec(t.Context(), `
		DROP TABLE schema_migrations;
		DROP INDEX objects_gc_available_age;
		DROP INDEX objects_gc_uploading_age;
		DROP INDEX objects_gc_deleting;
	`)
	require.NoError(t, err)

	withClearedEnv(t)
	t.Setenv("JETSTREAM_PG_URL", pgURL)

	// First run applies every compiled online migration.
	app := newTestApp()
	var out lockedBuffer
	app.Writer = &out
	require.NoError(t, app.Run(t.Context(), []string{"jetstream", "storage", "migrate"}))
	for _, name := range pgstore.OnlineMigrationNames() {
		require.Contains(t, out.String(), "applied online migration "+name)
	}

	// Second run is a clean idempotent no-op.
	app = newTestApp()
	var outAgain lockedBuffer
	app.Writer = &outAgain
	require.NoError(t, app.Run(t.Context(), []string{"jetstream", "storage", "migrate"}))
	require.Equal(t, "schema is already up to date\n", outAgain.String())
}
