package sessions

import (
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"modernc.org/sqlite"
)

var ocOldReads atomic.Int64

func init() {
	// Count real SQLite evaluations on the unchanged child, including reads
	// through a different connection opened by the Sessions page.
	sqlite.MustRegisterScalarFunction("magpie_test_updated", 2, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if args[0] == ocChild {
			ocOldReads.Add(1)
		}
		return args[1], nil
	})
}

func ocListingExec(t testing.TB, db *sql.DB, statement string, args ...any) {
	t.Helper()
	if _, err := db.Exec(statement, args...); err != nil {
		t.Fatal(err)
	}
}

func ocVersioned(t *testing.T) *sql.DB {
	data, _ := setupMore(t)
	db := ocMakeV2(t, filepath.Join(data, "opencode", "opencode.db"))
	t.Cleanup(func() { resetOCCalls(); closeDBs() })
	ocListingExec(t, db, `CREATE TABLE event_sequence(aggregate_id TEXT PRIMARY KEY, seq INTEGER NOT NULL);
        INSERT INTO event_sequence SELECT id, 1 FROM session_v2;
        ALTER TABLE session_message RENAME TO messages;
        CREATE UNIQUE INDEX by_session ON messages(session_id,seq);
        CREATE VIEW session_message AS SELECT id, session_id, type, seq, time_created,
        magpie_test_updated(session_id,time_updated) AS time_updated, data FROM messages`)
	ocOldReads.Store(0)
	return db
}

func ocListed(t *testing.T, fs []file, id string) file {
	t.Helper()
	for _, f := range fs {
		if f.m().sid == id {
			return f
		}
	}
	t.Fatalf("missing session %s in %d rows", id, len(fs))
	return file{}
}

func TestOpenCodeIncrementalListing(t *testing.T) {
	db := ocVersioned(t)
	first := ocListed(t, openCodeCallFiles(), ocMain)
	if first.m().oc != nil || ocOldReads.Swap(0) == 0 {
		t.Fatal("missing cold read or retained database")
	}
	ocListingExec(t, db, `UPDATE messages SET time_updated=time_updated+9 WHERE id='msg_0002'`)
	ocListingExec(t, db, `UPDATE event_sequence SET seq=seq+1 WHERE aggregate_id=?`, ocMain)
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			if len(openCodeCallFiles()) != 3 {
				t.Error("lost a session")
			}
		})
	}
	wg.Wait()
	if got := ocListed(t, openCodeCallFiles(), ocMain); got.size != first.size+9 {
		t.Fatalf("missed edit of older message: delta %d", got.size-first.size)
	}
	if got := ocListed(t, openCodeFiles(), ocMain); got.size != 5 || got.m().oc == nil {
		t.Fatalf("Sessions needs count and live store, got %d", got.size)
	}
	if n := ocOldReads.Swap(0); n != 0 {
		t.Errorf("re-read unchanged child %d times", n)
	}
	ocListingExec(t, db, `DELETE FROM event_sequence WHERE aggregate_id=?`, ocChild)
	old := ocListed(t, openCodeCallFiles(), ocChild)
	ocListingExec(t, db, `UPDATE messages SET time_updated=time_updated+11 WHERE id='msg_0004'`)
	if got := ocListed(t, openCodeCallFiles(), ocChild); got.size != old.size+11 {
		t.Fatal("missed edit without a sequence")
	}
	ocListingExec(t, db, `UPDATE session_v2 SET parent_id=NULL WHERE id=?`, ocChild)
	ocListingExec(t, db, `DELETE FROM session_v2 WHERE id=?`, ocMain)
	fs := openCodeCallFiles()
	if len(fs) != 2 || ocListed(t, fs, ocChild).key != "opencode:"+ocChild {
		t.Fatal("stale parent or deleted session")
	}
	resetOCCalls()
	ocOldReads.Store(0)
	if len(openCodeCallFiles()) != 2 || ocOldReads.Load() == 0 {
		t.Fatal("reset did not rebuild")
	}
}

func TestOpenCodeQuietListing(t *testing.T) {
	db := ocVersioned(t)
	Warm(func() {
		before := ocListed(t, openCodeCallFiles(), ocMain)
		ocListingExec(t, db, `UPDATE messages SET time_updated=time_updated+7 WHERE id='msg_0002'`)
		ocListingExec(t, db, `UPDATE event_sequence SET seq=seq+1 WHERE aggregate_id=?`, ocMain)
		if got := ocListed(t, openCodeCallFiles(), ocMain); got.size != before.size {
			t.Error("background readers repeated a scan")
		}
		defer Ask()()
		if got := ocListed(t, openCodeCallFiles(), ocMain); got.size != before.size+7 {
			t.Error("foreground used stale background data")
		}
	})
}

func TestOpenCodeRecheckAndLegacyListing(t *testing.T) {
	db := ocVersioned(t)
	before := ocListed(t, openCodeCallFiles(), ocMain)
	ocListingExec(t, db, `UPDATE messages SET time_updated=time_updated+17 WHERE id='msg_0002'`)
	ocVersions.Lock()
	ocVersions.snapshot.rebuilt = time.Now().Add(-ocRecheck)
	ocVersions.Unlock()
	if got := ocListed(t, openCodeCallFiles(), ocMain); got.size != before.size+17 {
		t.Fatal("missed an out-of-band update after reconciliation")
	}
	ocListingExec(t, db, `DROP TABLE event_sequence`)
	openCodeCallFiles()
	ocCallList.Lock()
	ocCallList.checked = time.Now().Add(-2 * warmListingFor)
	ocCallList.Unlock()
	ocOldReads.Store(0)
	if len(openCodeCallFiles()) != 3 || ocOldReads.Load() != 0 {
		t.Fatal("re-read an unchanged older database without event_sequence")
	}
}

func TestOpenCodeForegroundSameStamp(t *testing.T) {
	db := ocVersioned(t)
	old := ocListed(t, openCodeFiles(), ocMain)
	ocListingExec(t, db, `DELETE FROM messages WHERE id='msg_0002'`)
	ocListingExec(t, db, `UPDATE event_sequence SET seq=seq+1 WHERE aggregate_id=?`, ocMain)
	// An open WAL on Windows can have the same visible size and mtime.
	ocVersions.Lock()
	ocVersions.snapshot.stamp = ocStamp(openCodeDB())
	ocVersions.Unlock()
	if got := ocListed(t, openCodeFiles(), ocMain); got.size != old.size-1 {
		t.Fatal("foreground missed committed change on an unchanged WAL stamp")
	}
}

func TestOpenCodeReparentCalls(t *testing.T) {
	db := ocVersioned(t)
	if got := ocCalls(t)["msg_0004"].Session; got != ocMain {
		t.Fatalf("initial root %s", got)
	}
	ocListingExec(t, db, `UPDATE session_v2 SET parent_id=NULL WHERE id=?`, ocChild)
	if got := ocCalls(t)["msg_0004"].Session; got != ocChild {
		t.Fatalf("stale root %s", got)
	}
}

func BenchmarkOpenCodeListing(b *testing.B) {
	path := filepath.Join(b.TempDir(), "opencode.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ocListingExec(b, db, `PRAGMA journal_mode=WAL;
		CREATE TABLE session_v2(id TEXT PRIMARY KEY, parent_id TEXT, time_updated INTEGER);
		CREATE TABLE event_sequence(aggregate_id TEXT PRIMARY KEY, seq INTEGER);
		CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT, time_updated INTEGER, data TEXT);
		CREATE INDEX by_session ON session_message(session_id);
		WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<599)
		INSERT INTO session_v2 SELECT 's'||i,NULL,1 FROM n;
		INSERT INTO event_sequence SELECT id,1 FROM session_v2;
		WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<49)
		INSERT INTO session_message SELECT id||'_'||i,id,i,zeroblob(1024) FROM session_v2,n`)
	for _, method := range []string{"full", "incremental"} {
		b.Run(method, func(b *testing.B) {
			resetOCCalls()
			defer resetOCCalls()
			files, ok, _ := ocListing(path, db, true)
			if !ok || len(files) != 600 || files[1].m().sid != "s1" {
				b.Fatal("cold listing")
			}
			want := files[1].size
			b.ReportAllocs()
			for b.Loop() {
				ocListingExec(b, db, `UPDATE session_message SET time_updated=time_updated+1 WHERE id='s1_1'; UPDATE event_sequence SET seq=seq+1 WHERE aggregate_id='s1'`)
				var files []file
				if method == "full" {
					files = openCodeDBFilesIn("opencode", path, db, "COUNT(m.id) + COALESCE(SUM(m.time_updated), 0)")
				} else {
					files, _, _ = ocListing(path, db, true)
				}
				want++
				if len(files) != 600 || files[1].size != want {
					b.Fatal("incomplete or stale listing")
				}
			}
		})
	}
}
