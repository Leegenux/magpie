package sessions

import (
	"database/sql"
	"os"
	"strings"
	"sync"
	"time"
)

// OpenCode 2 projects a durable session event and advances event_sequence
// in the same transaction. In particular, editing an older reply advances
// seq even when the latest message and the session timestamp stay put.
type ocSummary struct {
	id, parent                string
	seq                       sql.NullInt64
	updated, count, sum, last int64
}

type ocSnapshot struct {
	path, stamp      string
	info             os.FileInfo
	checked, rebuilt time.Time
	rows             []ocSummary
}

// Both views consume the same immutable values. Neither the database nor
// a fileMore pointing into it survives in the cache.
var ocVersions struct {
	sync.Mutex
	snapshot ocSnapshot
}

// Reconcile out-of-band edits that didn't go through OpenCode's event bus.
const ocRecheck = 5 * time.Minute

// A warm-up may reuse an earlier listing. Never stamp that listing with
// the newer WAL's time, or a waiting page would miss the change.
func ocListing(path string, db *sql.DB, calls bool) (files []file, ok, fresh bool) {
	ocVersions.Lock()
	defer ocVersions.Unlock()
	info, err := os.Stat(path)
	if err != nil {
		return nil, false, false
	}
	now := time.Now()
	old := ocVersions.snapshot
	if old.path != path || old.info == nil || !os.SameFile(old.info, info) || now.Sub(old.rebuilt) >= ocRecheck {
		old = ocSnapshot{rebuilt: now}
	}
	stamp := ocStamp(path)
	// Sessions also supplies the active-session guard for deletion. Windows
	// may leave an open WAL's timestamp unchanged across commits.
	if !calls || now.Sub(old.checked) >= warmListingFor || (old.stamp != stamp && !quiet()) {
		// V1 and partly migrated databases still need the mixed-table reader.
		if !ocHasTable(db, "event_sequence") || !ocHasTable(db, "session_v2") || (ocHasTable(db, "session") && !ocMigrated(db)) {
			ocVersions.snapshot = ocSnapshot{}
			return nil, false, false
		}
		rows, err := ocRefresh(db, old.rows)
		if err != nil {
			// Never publish a partial listing or remember a failed stamp.
			ocVersions.snapshot = ocSnapshot{}
			return nil, false, false
		}
		old = ocSnapshot{path: path, stamp: stamp, info: info, checked: now, rebuilt: old.rebuilt, rows: rows}
		ocVersions.snapshot = old
	}
	out := make([]file, 0, len(old.rows))
	parents := make(map[string]string, len(old.rows))
	for _, r := range old.rows {
		parents[r.id] = r.parent
		more := &fileMore{sid: r.id}
		size := r.count
		if calls {
			size += r.sum
		} else {
			more.oc = ocV2DB{db}
		}
		out = append(out, file{agent: "opencode", path: path + "#" + r.id, size: size, mod: modOf(ms(max(r.updated, r.last))), more: more})
	}
	return ocRoots(out, parents), true, old.stamp == stamp
}

func ocRefresh(db *sql.DB, previous []ocSummary) ([]ocSummary, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.Query(`SELECT s.id, COALESCE(s.parent_id,''), s.time_updated, e.seq
		FROM session_v2 s LEFT JOIN event_sequence e ON e.aggregate_id=s.id ORDER BY s.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	known := make(map[string]ocSummary, len(previous))
	for _, r := range previous {
		known[r.id] = r
	}
	next := make([]ocSummary, 0, len(previous))
	var dirty []any
	indexes := make(map[string]int)
	for rows.Next() {
		var r ocSummary
		if err := rows.Scan(&r.id, &r.parent, &r.updated, &r.seq); err != nil {
			return nil, err
		}
		if was, ok := known[r.id]; ok && r.seq.Valid && r.seq == was.seq && r.updated == was.updated {
			r.count, r.sum, r.last = was.count, was.sum, was.last
		} else {
			dirty = append(dirty, r.id)
			indexes[r.id] = len(next)
		}
		next = append(next, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// The session_id index limits message reads to changed conversations.
	// Stay below the variable limit even when opening a large history cold.
	for len(dirty) > 0 {
		n := min(500, len(dirty))
		q := `SELECT session_id, COUNT(id), SUM(time_updated), MAX(time_updated)
			FROM session_message WHERE session_id IN (?` + strings.Repeat(",?", n-1) + `) GROUP BY session_id`
		messages, err := tx.Query(q, dirty[:n]...)
		if err != nil {
			return nil, err
		}
		for messages.Next() {
			var id string
			var count, sum, last int64
			if err := messages.Scan(&id, &count, &sum, &last); err != nil {
				messages.Close()
				return nil, err
			}
			r := &next[indexes[id]]
			r.count, r.sum, r.last = count, sum, last
		}
		if err := messages.Err(); err != nil {
			return nil, err
		}
		dirty = dirty[n:]
	}
	return next, tx.Commit()
}
