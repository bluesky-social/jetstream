package pgstore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/jetstream/internal/leader"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jcalabro/atmos/streaming"
)

// leaderLeaseDDL creates the single-row leader_lease table that decouples
// lease liveness (Renew/Release) from the archive row lock held by fenced
// write transactions (hot_batch, fold, seal, metadata). Like
// migration_control.go, it sits outside migrations/0001_init.sql so existing
// SchemaVersion=1 archives upgrade in place without a schema version bump.
//
// Lock ordering across all transactions is strictly leader_lease -> archive:
//   - Acquire locks leader_lease then archive, bumping writer_epoch on both
//     so in-flight fenced transactions drain before the new epoch is returned.
//   - Renew and Release update leader_lease authoritatively and mirror to
//     archive with FOR NO KEY UPDATE SKIP LOCKED (0ms wait when a write
//     transaction holds archive), preserving rolling-upgrade compatibility
//     with older binaries and diagnostics reading archive.
//   - Fenced write transactions (FenceBump / FenceBumpAt) lock only archive.
const leaderLeaseDDL = `
CREATE TABLE IF NOT EXISTS leader_lease (
	id               smallint    PRIMARY KEY CHECK (id = 1),
	writer_epoch     bigint      NOT NULL DEFAULT 0,
	holder_id        uuid,
	lease_expires_at timestamptz
);
INSERT INTO leader_lease (id, writer_epoch, holder_id, lease_expires_at)
SELECT id, writer_epoch, holder_id, lease_expires_at FROM archive WHERE id = 1
ON CONFLICT (id) DO NOTHING;`

const leaderLeaseDDLAdvisoryLock = 7467817

// ensureLeaseTable creates leader_lease once on existing SchemaVersion=1
// databases that predate it. Steady-state calls hit the atomic flag in O(1).
func (s *Store) ensureLeaseTable(ctx context.Context) error {
	if s.leaseReady.Load() {
		return nil
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('leader_lease') IS NOT NULL`).Scan(&exists); err != nil {
		return fmt.Errorf("pgstore: check leader_lease table: %w", err)
	}
	if !exists {
		err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			// Serialize concurrent DDL across pods to avoid PostgreSQL's
			// pg_type unique-violation race on CREATE TABLE IF NOT EXISTS.
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, leaderLeaseDDLAdvisoryLock); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, leaderLeaseDDL)
			return err
		})
		if err != nil {
			return fmt.Errorf("pgstore: ensure leader_lease table: %w", err)
		}
	}
	s.leaseReady.Store(true)
	return nil
}

// Lease is the writer lease (design §6.2), backed by leader_lease and fenced
// against archive.writer_epoch. It lives here rather than in internal/leader
// because pgstore's catalog.DB already imports leader (through catalog).
type Lease struct {
	s      *Store
	holder [16]byte
	epoch  atomic.Uint64
}

var _ leader.Locker = (*Lease)(nil)

// NewLease returns a lease with a random holder ID. Each process picks one
// at startup.
func (s *Store) NewLease() *Lease {
	l := &Lease{s: s}
	_, _ = rand.Read(l.holder[:])
	return l
}

// Holder returns the lease's holder ID.
func (l *Lease) Holder() [16]byte { return l.holder }

// Epoch implements leader.Locker: the epoch of the last successful Acquire.
func (l *Lease) Epoch() uint64 { return l.epoch.Load() }

// Acquire implements streaming.DistributedLocker.
func (l *Lease) Acquire(ctx context.Context, lease time.Duration) error {
	if err := l.s.ensureLeaseTable(ctx); err != nil {
		return fmt.Errorf("pgstore: lease acquire: %w", err)
	}
	var nextEpoch uint64
	err := pgx.BeginTxFunc(ctx, l.s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		// Step 1: check leader_lease BEFORE touching archive. When the lease
		// is already held, returning immediately avoids holding a lock on
		// leader_lease while waiting on an in-flight write transaction's
		// archive lock (which would block the active leader's Renew).
		var (
			lEpoch, aEpoch     uint64
			lHeld, aHeld       bool
			lHolder, aHolder   pgtype.UUID
			lExpires, aExpires pgtype.Timestamptz
		)
		lErr := tx.QueryRow(ctx,
			`SELECT writer_epoch, holder_id, lease_expires_at,
			        holder_id IS NOT NULL AND lease_expires_at > now()
			 FROM leader_lease WHERE id = 1 FOR UPDATE`).Scan(&lEpoch, &lHolder, &lExpires, &lHeld)
		if lErr == nil && lHeld {
			return streaming.ErrLockHeld
		}
		if lErr != nil && !errors.Is(lErr, pgx.ErrNoRows) {
			return lErr
		}

		// Step 2: leader_lease is free (or empty). Lock archive next (strict
		// lock order leader_lease -> archive) to drain any in-flight fenced
		// transaction and check for an older binary holding archive directly.
		if err := tx.QueryRow(ctx,
			`SELECT writer_epoch, holder_id, lease_expires_at,
			        holder_id IS NOT NULL AND lease_expires_at > now()
			 FROM archive WHERE id = 1 FOR UPDATE`).Scan(&aEpoch, &aHolder, &aExpires, &aHeld); err != nil {
			return err
		}
		if errors.Is(lErr, pgx.ErrNoRows) {
			if _, err := tx.Exec(ctx,
				`INSERT INTO leader_lease (id, writer_epoch, holder_id, lease_expires_at)
				 SELECT id, writer_epoch, holder_id, lease_expires_at FROM archive WHERE id = 1
				 ON CONFLICT (id) DO NOTHING`); err != nil {
				return err
			}
			lEpoch, lHolder, lExpires, lHeld = aEpoch, aHolder, aExpires, aHeld
		}
		// Archive is authoritative if an older binary acquired a higher epoch
		// on archive directly, or is still renewing a lease that was copied
		// into leader_lease at the same epoch (so archive's expiry moved past
		// leader_lease's copy; Renew never sets archive past leader_lease, and
		// Release clears leader_lease.holder_id).
		oldRenewing := aHeld && lHolder.Valid && aHolder.Valid &&
			lHolder.Bytes == aHolder.Bytes &&
			aExpires.Valid && (!lExpires.Valid || aExpires.Time.After(lExpires.Time))
		if lHeld || (aEpoch > lEpoch && aHeld) || oldRenewing {
			return streaming.ErrLockHeld
		}

		nextEpoch = max(lEpoch, aEpoch) + 1
		us := lease.Microseconds()
		ub := &pgx.Batch{}
		ub.Queue(
			`UPDATE leader_lease
			 SET writer_epoch = $1,
			     holder_id = $2,
			     lease_expires_at = now() + $3::bigint * interval '1 microsecond'
			 WHERE id = 1`, nextEpoch, l.holder, us)
		ub.Queue(
			`UPDATE archive
			 SET writer_epoch = $1,
			     holder_id = $2,
			     lease_expires_at = now() + $3::bigint * interval '1 microsecond'
			 WHERE id = 1`, nextEpoch, l.holder, us)
		ubr := tx.SendBatch(ctx, ub)
		_, u1 := ubr.Exec()
		_, u2 := ubr.Exec()
		cErr := ubr.Close()
		if u1 != nil {
			return u1
		}
		if u2 != nil {
			return u2
		}
		return cErr
	})
	if errors.Is(err, streaming.ErrLockHeld) {
		return streaming.ErrLockHeld
	}
	if err != nil {
		return fmt.Errorf("pgstore: lease acquire: %w", err)
	}
	l.epoch.Store(nextEpoch)
	return nil
}

// Renew implements streaming.DistributedLocker. It updates leader_lease
// authoritatively without waiting on archive (which an in-flight fenced write
// transaction may lock), and mirrors to archive via SKIP LOCKED in the same
// round trip so older binaries and diagnostics observe a fresh expiry.
func (l *Lease) Renew(ctx context.Context, lease time.Duration) error {
	epoch := l.epoch.Load()
	if epoch == 0 {
		return streaming.ErrNotHolder
	}
	us := lease.Microseconds()
	b := &pgx.Batch{}
	// The EXISTS subquery is a plain MVCC read on archive (never waits on
	// archive's row lock), so Renew refuses to extend leader_lease if an older
	// binary took over archive directly and bumped archive.writer_epoch.
	b.Queue(
		`UPDATE leader_lease
		 SET lease_expires_at = now() + $3::bigint * interval '1 microsecond'
		 WHERE id = 1 AND writer_epoch = $1 AND holder_id = $2
		   AND lease_expires_at > now()
		   AND EXISTS (SELECT 1 FROM archive WHERE id = 1 AND writer_epoch = $1)`, epoch, l.holder, us)
	b.Queue(
		`UPDATE archive a
		 SET lease_expires_at = l.lease_expires_at
		 FROM leader_lease l
		 WHERE a.id = (
			SELECT id FROM archive
			WHERE id = 1 AND writer_epoch = $1 AND holder_id = $2
			FOR NO KEY UPDATE SKIP LOCKED
		 )
		   AND l.id = 1 AND l.writer_epoch = $1 AND l.holder_id = $2
		   AND l.lease_expires_at > now()`, epoch, l.holder)
	br := l.s.pool.SendBatch(ctx, b)
	tag, err := br.Exec()
	mirrorTag, mirrorErr := br.Exec()
	closeErr := br.Close()
	if err != nil {
		return fmt.Errorf("pgstore: lease renew: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return streaming.ErrNotHolder
	}
	if mirrorErr != nil {
		return fmt.Errorf("pgstore: lease renew mirror: %w", mirrorErr)
	}
	if closeErr != nil {
		return fmt.Errorf("pgstore: lease renew: %w", closeErr)
	}
	// If SKIP LOCKED skipped archive under steady write load, attempt a brief
	// bounded wait so archive.lease_expires_at stays fresh for rolling-upgrade
	// compatibility without risking lease loss when archive is wedged for
	// seconds. leader_lease is already renewed, so a lock_timeout (55P03) here
	// is benign.
	if mirrorTag.RowsAffected() == 0 {
		l.mirrorArchiveBounded(ctx, epoch, min(max(lease/8, 50*time.Millisecond), 250*time.Millisecond))
	}
	return nil
}

func (l *Lease) mirrorArchiveBounded(ctx context.Context, epoch uint64, wait time.Duration) {
	conn, err := l.s.pool.Acquire(ctx)
	if err != nil {
		return
	}
	defer conn.Release()
	b := &pgx.Batch{}
	b.Queue(`BEGIN`)
	b.Queue(`SELECT set_config('lock_timeout', $1, true)`, durationParam(wait))
	b.Queue(
		`UPDATE archive a
		 SET lease_expires_at = l.lease_expires_at
		 FROM leader_lease l
		 WHERE a.id = 1 AND a.writer_epoch = $1 AND a.holder_id = $2
		   AND l.id = 1 AND l.writer_epoch = $1 AND l.holder_id = $2
		   AND l.lease_expires_at > now()`, epoch, l.holder)
	b.Queue(`COMMIT`)
	br := conn.SendBatch(ctx, b)
	_, e1 := br.Exec()
	var ignored string
	e2 := br.QueryRow().Scan(&ignored)
	_, e3 := br.Exec()
	_, e4 := br.Exec()
	e5 := br.Close()
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil {
		if !conn.Conn().IsClosed() && conn.Conn().PgConn().TxStatus() != 'I' {
			_, _ = conn.Exec(context.WithoutCancel(ctx), `ROLLBACK`)
		}
	}
}

// Release implements streaming.DistributedLocker. Like Renew, it releases
// leader_lease without blocking on archive and mirrors via SKIP LOCKED.
func (l *Lease) Release(ctx context.Context) error {
	epoch := l.epoch.Load()
	if epoch == 0 {
		return streaming.ErrNotHolder
	}
	b := &pgx.Batch{}
	b.Queue(
		`UPDATE leader_lease SET holder_id = NULL, lease_expires_at = now()
		 WHERE id = 1 AND writer_epoch = $1 AND holder_id = $2`, epoch, l.holder)
	b.Queue(
		`UPDATE archive SET holder_id = NULL, lease_expires_at = now()
		 WHERE id = (
			SELECT id FROM archive
			WHERE id = 1 AND writer_epoch = $1 AND holder_id = $2
			FOR NO KEY UPDATE SKIP LOCKED
		 )`, epoch, l.holder)
	br := l.s.pool.SendBatch(ctx, b)
	tag, err := br.Exec()
	_, mirrorErr := br.Exec()
	closeErr := br.Close()
	if err != nil {
		return fmt.Errorf("pgstore: lease release: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return streaming.ErrNotHolder
	}
	if mirrorErr != nil {
		return fmt.Errorf("pgstore: lease release mirror: %w", mirrorErr)
	}
	if closeErr != nil {
		return fmt.Errorf("pgstore: lease release: %w", closeErr)
	}
	return nil
}
