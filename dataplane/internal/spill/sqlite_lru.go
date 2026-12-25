//go:build sqlite

package spill

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const sqliteLRUPragmas = `
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA mmap_size=0;
PRAGMA cache_size=-8000;
`

const sqliteLRUSchema = `
CREATE TABLE IF NOT EXISTS spill_lru (
	key        TEXT    PRIMARY KEY,
	size_bytes INTEGER NOT NULL DEFAULT 0,
	last_touch INTEGER NOT NULL,
	pinned     INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_spill_lru_touch ON spill_lru(pinned, last_touch ASC);
`

// SQLiteLRU persists SpillCache LRU metadata in SQLite using WAL mode and
// bounded memory pragmas suitable for constrained hosts.
type SQLiteLRU struct {
	db *sql.DB
}

// OpenSQLiteLRU opens (or creates) the SQLite LRU index at dbPath, applies
// low-memory WAL pragmas, and ensures the schema exists.
func OpenSQLiteLRU(dbPath string) (*SQLiteLRU, error) {
	p := strings.TrimSpace(dbPath)
	if p == "" {
		return nil, fmt.Errorf("spill: empty sqlite path")
	}
	if p != ":memory:" && !strings.HasPrefix(p, "file:") {
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			return nil, fmt.Errorf("spill: create sqlite dir: %w", err)
		}
	}

	db, err := sql.Open("sqlite", p)
	if err != nil {
		return nil, fmt.Errorf("spill: open sqlite db: %w", err)
	}
	// Single connection keeps SQLite writer serialization simple and RAM bounded.
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(sqliteLRUPragmas); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("spill: apply sqlite pragmas: %w", err)
	}
	if _, err := db.Exec(sqliteLRUSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("spill: init sqlite schema: %w", err)
	}
	return &SQLiteLRU{db: db}, nil
}

// Touch upserts key with its current byte size and updates its LRU timestamp.
func (l *SQLiteLRU) Touch(key string, sizeBytes int64) error {
	if key == "" {
		return ErrInvalidKey
	}
	if sizeBytes < 0 {
		sizeBytes = 0
	}
	now := time.Now().UnixNano()
	const query = `
INSERT INTO spill_lru (key, size_bytes, last_touch, pinned)
VALUES (?, ?, ?, 0)
ON CONFLICT(key) DO UPDATE SET
	size_bytes = excluded.size_bytes,
	last_touch = excluded.last_touch;
`
	if _, err := l.db.Exec(query, key, sizeBytes, now); err != nil {
		return fmt.Errorf("spill: sqlite touch %q: %w", key, err)
	}
	return nil
}

// SetPinned marks or unmarks key as pinned so ListEvictCandidates skips it.
func (l *SQLiteLRU) SetPinned(key string, pinned bool) error {
	if key == "" {
		return ErrInvalidKey
	}
	flag := 0
	if pinned {
		flag = 1
	}
	const query = `UPDATE spill_lru SET pinned = ? WHERE key = ?;`
	if _, err := l.db.Exec(query, flag, key); err != nil {
		return fmt.Errorf("spill: sqlite set pinned %q: %w", key, err)
	}
	return nil
}

// ListEvictCandidates returns the oldest unpinned keys whose cumulative sizes
// cover at least overBytes. When overBytes <= 0 it returns nil, nil.
func (l *SQLiteLRU) ListEvictCandidates(overBytes int64) ([]string, error) {
	if overBytes <= 0 {
		return nil, nil
	}
	const query = `
SELECT key, size_bytes
FROM spill_lru
WHERE pinned = 0
ORDER BY last_touch ASC;
`
	rows, err := l.db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("spill: sqlite list evict candidates: %w", err)
	}
	defer rows.Close()

	var (
		keys      []string
		reclaimed int64
	)
	for rows.Next() {
		var (
			key  string
			size int64
		)
		if err := rows.Scan(&key, &size); err != nil {
			return nil, fmt.Errorf("spill: sqlite scan evict candidate: %w", err)
		}
		keys = append(keys, key)
		if size > 0 {
			reclaimed += size
		}
		if reclaimed >= overBytes {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("spill: sqlite iterate evict candidates: %w", err)
	}
	return keys, nil
}

// Delete removes key from the LRU table.
func (l *SQLiteLRU) Delete(key string) error {
	if key == "" {
		return ErrInvalidKey
	}
	if _, err := l.db.Exec(`DELETE FROM spill_lru WHERE key = ?;`, key); err != nil {
		return fmt.Errorf("spill: sqlite delete %q: %w", key, err)
	}
	return nil
}

// TotalBytes returns the sum of tracked size_bytes across all entries.
func (l *SQLiteLRU) TotalBytes() (int64, error) {
	var total sql.NullInt64
	if err := l.db.QueryRow(`SELECT SUM(size_bytes) FROM spill_lru;`).Scan(&total); err != nil {
		return 0, fmt.Errorf("spill: sqlite total bytes: %w", err)
	}
	if !total.Valid {
		return 0, nil
	}
	return total.Int64, nil
}

// Close closes the underlying SQLite database handle.
func (l *SQLiteLRU) Close() error {
	if l == nil || l.db == nil {
		return nil
	}
	return l.db.Close()
}
