package pendingack

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// InspectInSpoolDir is used by readiness/doctor beside a running writer. It
// never checkpoints, updates the schema or launches another group writer.
func InspectInSpoolDir(ctx context.Context, dir string) (Diagnostics, error) {
	path := filepath.Join(dir, Filename)
	if _, err := os.Stat(path); os.IsNotExist(err) {
		j, err := Open(path)
		if err != nil {
			return Diagnostics{}, err
		}
		s := j.Snapshot()
		s.WriterObserved = false
		return s, j.Close()
	} else if err != nil {
		return Diagnostics{}, err
	}
	uri := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	q := url.Values{}
	q.Set("mode", "ro")
	q.Add("_pragma", "busy_timeout(5000)")
	uri.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return Diagnostics{}, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	s := Diagnostics{ObservedAt: time.Now()}
	for i, table := range []string{"pending_ack", "sink_attempt"} {
		var count int
		var oldest sql.NullString
		if err := db.QueryRowContext(ctx, "SELECT count(*),min(created_at) FROM "+table).Scan(&count, &oldest); err != nil {
			return s, err
		}
		if i == 0 {
			s.Pending = count
			s.OldestPendingAgeSec = ageSeconds(oldest)
		} else {
			s.SinkAttempts = count
			s.OldestSinkAgeSec = ageSeconds(oldest)
		}
	}
	if s.DatabaseBytes, err = statSize(path); err != nil {
		return s, err
	}
	if s.WALBytes, err = statSize(path + "-wal"); err != nil {
		return s, err
	}
	s.FreeBytes, err = diskFree(dir)
	return s, err
}
