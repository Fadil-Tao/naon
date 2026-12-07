package pagestore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/pageservice"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
)

type timelinePages struct{ tl *timeline.Timeline }

func (p timelinePages) GetPage(page uint32, at lsn.Lsn) ([]byte, error) {
	data, err := p.tl.Get(context.Background(), waldecode.PageKey(page), at)
	if errors.Is(err, timeline.ErrNotFound) {
		return nil, fmt.Errorf("%w: %d", pageservice.ErrNotFound, page)
	}
	return data, err
}

func newTimeline(t *testing.T, start lsn.Lsn) *timeline.Timeline {
	t.Helper()
	tl, err := timeline.Create(t.TempDir(), ids.NewTenantID(), ids.NewTimelineID(), timeline.RootMetadata(start, 0), timeline.DefaultConfig(), timeline.Dependencies{Redo: walredo.Patch{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tl.Stop)
	return tl
}

func ingest(t *testing.T, tl *timeline.Timeline, wal *fakeWAL, start lsn.Lsn) {
	t.Helper()
	dec, err := waldecode.NewSQLite(start)
	if err != nil {
		t.Fatal(err)
	}
	wal.mu.Lock()
	writes := slices.Clone(wal.writes)
	wal.mu.Unlock()
	for _, w := range writes {
		dec.Feed(w)
		for {
			b, ok, err := dec.Next()
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			if err := tl.PutBatch(b.Puts, b.EndLsn); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func openDB(t *testing.T, name string, wal WAL, pages Pageserver, start lsn.Lsn) *Database {
	t.Helper()
	db, err := Open(name, wal, pages, start)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func exec(t *testing.T, db *Database, statements ...string) {
	t.Helper()
	for _, s := range statements {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

func ints(t *testing.T, db *Database, query string) []int {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []int
	for rows.Next() {
		var x int
		if err := rows.Scan(&x); err != nil {
			t.Fatal(err)
		}
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCreateInsertSelect(t *testing.T) {
	wal := newFakeWAL(0x100)
	db := openDB(t, t.Name(), wal, newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)")
	if wal.count() != 1 {
		t.Fatalf("CREATE TABLE made %d WAL writes, want 1", wal.count())
	}
	create := wal.transaction(t, 0)
	if !slices.Equal(imagePages(create), []uint32{1, 2}) || len(create.Patches) != 0 {
		t.Fatalf("CREATE TABLE record: images %v, %d patches", imagePages(create), len(create.Patches))
	}
	if len(create.Images[0].Data) != 8192 {
		t.Fatalf("page size = %d, want 8192", len(create.Images[0].Data))
	}

	exec(t, db, "INSERT INTO t VALUES (1), (2)")
	insert := wal.transaction(t, 1)
	if len(insert.Images) != 0 || len(insert.Patches) != 1 || insert.Patches[0].Page != 2 {
		t.Fatalf("INSERT record: images %v, patches %+v, want one patch of page 2", imagePages(insert), insert.Patches)
	}
	if got := len(wal.writes[1]); got > 500 {
		t.Fatalf("INSERT record is %d bytes, want under 500", got)
	}
	if got := ints(t, db, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("rows = %v, want [1 2]", got)
	}
	if db.CommitLsn() != wal.next {
		t.Fatalf("CommitLsn = %s, want %s", db.CommitLsn(), wal.next)
	}
}

func TestRollbackWritesNothing(t *testing.T) {
	wal := newFakeWAL(0x100)
	db := openDB(t, t.Name(), wal, newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)")
	before := db.CommitLsn()

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t SELECT value FROM generate_series(1, 5000)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if wal.count() != 1 || db.CommitLsn() != before {
		t.Fatalf("after rollback: %d writes, lsn %s, want 1 write at %s", wal.count(), db.CommitLsn(), before)
	}
	if got := ints(t, db, "SELECT count(*) FROM t"); !slices.Equal(got, []int{0}) {
		t.Fatalf("count = %v, want [0]", got)
	}
}

func TestReopenFromTimeline(t *testing.T) {
	const start = lsn.Lsn(0x100)
	wal := newFakeWAL(start)
	db := openDB(t, t.Name()+"-writer", wal, newFake(), start)
	exec(t, db,
		"CREATE TABLE t(x INTEGER PRIMARY KEY, v TEXT)",
		"INSERT INTO t SELECT value, printf('row %05d', value) FROM generate_series(1, 2000)",
		"UPDATE t SET v = 'changed' WHERE x % 100 = 0",
		"DELETE FROM t WHERE x > 1500",
	)
	end := db.CommitLsn()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	tl := newTimeline(t, start)
	ingest(t, tl, wal, start)
	if tl.LastRecordLsn() != end {
		t.Fatalf("timeline at %s, want %s", tl.LastRecordLsn(), end)
	}

	reader := openDB(t, t.Name()+"-reader", newFakeWAL(end), timelinePages{tl}, end)
	if got := ints(t, reader, "SELECT count(*) FROM t"); !slices.Equal(got, []int{1500}) {
		t.Fatalf("count = %v, want [1500]", got)
	}
	if got := ints(t, reader, "SELECT count(*) FROM t WHERE v = 'changed'"); !slices.Equal(got, []int{15}) {
		t.Fatalf("changed = %v, want [15]", got)
	}
	var check string
	if err := reader.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity_check = %q, %v", check, err)
	}
}

func TestBigTransactionThroughTimeline(t *testing.T) {
	const start = lsn.Lsn(0x100)
	wal := newFakeWAL(start)
	db := openDB(t, t.Name()+"-writer", wal, newFake(), start)
	exec(t, db,
		"CREATE TABLE t(x INTEGER PRIMARY KEY, pad BLOB)",
		"INSERT INTO t SELECT value, randomblob(300) FROM generate_series(1, 60000)",
	)
	end := db.CommitLsn()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if wal.count() < 4 {
		t.Fatalf("%d WAL writes, want the 18 MiB insert in several", wal.count())
	}

	tl := newTimeline(t, start)
	half := &fakeWAL{writes: wal.writes[:wal.count()-1]}
	ingest(t, tl, half, start)
	createEnd := start + lsn.Lsn(len(wal.writes[0]))
	if tl.LastRecordLsn() != createEnd {
		t.Fatalf("timeline at %s with the insert's last write missing, want %s (before the insert)", tl.LastRecordLsn(), createEnd)
	}

	tl = newTimeline(t, start)
	ingest(t, tl, wal, start)
	if tl.LastRecordLsn() != end {
		t.Fatalf("timeline at %s, want %s", tl.LastRecordLsn(), end)
	}
	reader := openDB(t, t.Name()+"-reader", newFakeWAL(end), timelinePages{tl}, end)
	if got := ints(t, reader, "SELECT count(*) FROM t UNION ALL SELECT sum(x) FROM t"); !slices.Equal(got, []int{60000, 1800030000}) {
		t.Fatalf("count, sum = %v", got)
	}
	var check string
	if err := reader.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity_check = %q, %v", check, err)
	}
}

func TestFailedCommitBreaksDatabase(t *testing.T) {
	wal := newFakeWAL(0x100)
	wal.fail[2] = errors.New("proposer: no quorum")
	db := openDB(t, t.Name(), wal, newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)")
	before := db.CommitLsn()
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err == nil {
		t.Fatal("INSERT succeeded, want error")
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err == nil || !strings.Contains(err.Error(), ErrBroken.Error()) {
		t.Fatalf("SELECT after failed commit: %v, want broken error", err)
	}
	if db.CommitLsn() != before || wal.count() != 1 {
		t.Fatalf("lsn %s with %d writes, want %s with 1", db.CommitLsn(), wal.count(), before)
	}
}

func TestTempTables(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TEMP TABLE scratch AS SELECT value AS x, randomblob(200) AS pad FROM generate_series(1, 30000)")
	if got := ints(t, db, "SELECT count(*) FROM scratch"); !slices.Equal(got, []int{30000}) {
		t.Fatalf("temp rows = %v, want [30000]", got)
	}
}

func TestOneConnection(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)", "INSERT INTO t SELECT value FROM generate_series(1, 100)")
	rows, err := db.Query("SELECT x FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	done := make(chan error, 1)
	go func() {
		var n int
		done <- db.QueryRow("SELECT count(*) FROM t").Scan(&n)
	}()
	select {
	case err := <-done:
		t.Fatalf("second query ran while the first held the connection: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	rows.Close()
	if err := <-done; err != nil {
		t.Fatalf("second query after the first finished: %v", err)
	}
}

func TestOpenNameInUse(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	if _, err := Open(t.Name(), newFakeWAL(0x100), newFake(), 0x100); !errors.Is(err, ErrInUse) {
		t.Fatalf("second Open: %v, want ErrInUse", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := Open(t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	if err != nil {
		t.Fatalf("Open after Close: %v", err)
	}
	again.Close()
}

func TestOpenBadDatabase(t *testing.T) {
	bad := header(512, 1)
	bad[0] = 'X'
	if _, err := Open(t.Name(), newFakeWAL(0x100), newFake(bad), 0x100); !errors.Is(err, ErrBadHeader) {
		t.Fatalf("Open: %v, want ErrBadHeader", err)
	}
	if _, err := Open(t.Name(), newFakeWAL(0x100), newFake(header(512, 1)), 0x100); err == nil {
		t.Fatal("Open of a header SQLite rejects succeeded")
	}
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)")
}
