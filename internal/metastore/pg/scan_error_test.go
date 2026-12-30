package pg

import (
	"fmt"
	"io"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestTemporaryScanError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		cause error
		want  bool
	}{
		{&pgconn.PgError{Code: "57014"}, true},
		{&pgconn.PgError{Code: "55P03"}, true},
		{&pgconn.PgError{Code: "57P01"}, true},
		{&pgconn.PgError{Code: "08006"}, true},
		{syscall.ECONNRESET, true},
		{io.ErrUnexpectedEOF, true},
		{&pgconn.PgError{Code: "XX001"}, false},
		{&pgconn.PgError{Code: "XX002"}, false},
		{&pgconn.PgError{Code: "42P01"}, false},
	} {
		err := fmt.Errorf("pgstore: meta scan: %w", tc.cause)
		require.Equal(t, tc.want, temporaryScanError(err), "%v", err)
	}
}
