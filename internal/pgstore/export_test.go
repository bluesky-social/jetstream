package pgstore

import "context"

// SetReadLimits shrinks the per-statement ID caps of s's read transactions.
func SetReadLimits(s *Store, objects, generations int) {
	s.readLimits = readLimits{objects: objects, generations: generations}
}

// InitializeBaseV1 initializes a database with only the base 0001_init.sql
// schema (no online migrations) so tests can verify online upgrades from an
// authentic pre-migration v1 database.
func InitializeBaseV1(ctx context.Context, s *Store, archiveID [16]byte) error {
	return s.initializeBase(ctx, archiveID)
}
