package pagestore

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"

	"github.com/ncruces/go-sqlite3"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

func rawConn(t *testing.T, db *Database) (*sql.Conn, *sqlite3.Conn) {
	t.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	var c *sqlite3.Conn
	conn.Raw(func(dc any) error {
		c = dc.(interface{ Raw() *sqlite3.Conn }).Raw()
		return nil
	})
	return conn, c
}

func TestClientPragmas(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x INTEGER PRIMARY KEY, y)", "CREATE INDEX ty ON t(y)")
	for _, q := range []string{
		"PRAGMA journal_mode = WAL", "PRAGMA journal_mode = DELETE", "PRAGMA main.journal_mode = WAL",
		"PRAGMA locking_mode = EXCLUSIVE", "PRAGMA cache_size = -2000000", "PRAGMA mmap_size = 1073741824",
		"PRAGMA writable_schema = ON", "PRAGMA page_size = 1024", "PRAGMA query_only = ON",
		"PRAGMA synchronous = OFF", "PRAGMA temp_store = MEMORY", "PRAGMA busy_timeout = 1",
		"PRAGMA schema_version = 99", "ATTACH DATABASE ':memory:' AS m", "ATTACH DATABASE '/tmp/naon.db' AS f",
		"ATTACH DATABASE 'file:x?mode=memory' AS u", "VACUUM INTO '/tmp/naon-copy.db'",
	} {
		if _, err := db.Exec(q); err == nil || !strings.Contains(err.Error(), "authoriz") {
			t.Errorf("%s: %v, want an authorization error", q, err)
		}
	}
	for _, q := range []string{
		"PRAGMA journal_mode", "PRAGMA query_only", "PRAGMA page_size", "PRAGMA table_info(t)",
		"PRAGMA index_list('t')", "PRAGMA index_info(ty)", "PRAGMA integrity_check", "PRAGMA quick_check(5)",
		"PRAGMA foreign_key_check", "PRAGMA foreign_keys = ON", "PRAGMA user_version = 5", "PRAGMA optimize",
		"SELECT * FROM pragma_table_info('t')", "PRAGMA table_list", "PRAGMA compile_options",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Errorf("%s: %v, want allowed", q, err)
		}
	}
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "memory" {
		t.Fatalf("journal_mode = %q, %v", mode, err)
	}
	exec(t, db, "INSERT INTO t VALUES (1, 'still works')")
}

func TestFTS5(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE VIRTUAL TABLE docs USING fts5(body)",
		"INSERT INTO docs VALUES ('separated storage and compute'), ('sqlite as the compute')")
	if got := ints(t, db, "SELECT count(*) FROM docs WHERE docs MATCH 'storage'"); !slices.Equal(got, []int{1}) {
		t.Fatalf("MATCH storage = %v, want [1]", got)
	}
}

func TestInternalAndReset(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	_, c := rawConn(t, db)
	if err := Internal(c, func() error { return c.Exec("PRAGMA query_only = ON") }); err != nil {
		t.Fatalf("server pragma: %v", err)
	}
	if err := c.Exec("PRAGMA query_only = OFF"); err == nil {
		t.Fatal("client set query_only outside Internal")
	}
	get := func(p string) int {
		stmt, _, err := c.Prepare("PRAGMA " + p)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Close()
		stmt.Step()
		return stmt.ColumnInt(0)
	}
	fk := get("foreign_keys") // the build's default
	if err := c.Exec("PRAGMA foreign_keys = " + map[int]string{0: "ON", 1: "OFF"}[fk] + "; PRAGMA recursive_triggers = ON"); err != nil {
		t.Fatal(err)
	}
	if !ResetConn(c) {
		t.Fatal("ResetConn refused a clean connection")
	}
	if get("query_only") != 0 || get("foreign_keys") != fk || get("recursive_triggers") != 0 {
		t.Fatalf("after ResetConn: query_only %d foreign_keys %d (want %d) recursive_triggers %d",
			get("query_only"), get("foreign_keys"), fk, get("recursive_triggers"))
	}
	if err := c.Exec("ATTACH DATABASE '' AS scratchdb"); err != nil {
		t.Fatalf("attach a temporary database: %v", err)
	}
	if ResetConn(c) {
		t.Fatal("ResetConn kept a connection with an attached database")
	}
	if err := c.Exec("DETACH DATABASE scratchdb; CREATE TEMP TABLE scratch(a)"); err != nil {
		t.Fatal(err)
	}
	if ResetConn(c) {
		t.Fatal("ResetConn kept a connection with temp tables")
	}
}

func TestVacuum(t *testing.T) {
	const start = lsn.Lsn(0x100)
	wal := newFakeWAL(start)
	db := openDB(t, t.Name(), wal, newFake(), start)
	exec(t, db, "CREATE TABLE t(x, pad)", "INSERT INTO t SELECT value, randomblob(2000) FROM generate_series(1, 500)",
		"DELETE FROM t WHERE x % 2 = 0")
	r := conn(t, db)
	run(t, r, "BEGIN")
	before := count(t, r)
	exec(t, db, "VACUUM")
	if n := count(t, r); n != before {
		t.Fatalf("reader's snapshot changed during VACUUM: %d rows, was %d", n, before)
	}
	run(t, r, "COMMIT")
	if got := ints(t, db, "SELECT count(*) FROM t UNION ALL SELECT sum(x) FROM t"); !slices.Equal(got, []int{250, 62500}) {
		t.Fatalf("after VACUUM: %v", got)
	}
	var check string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity_check = %q, %v", check, err)
	}
	end := db.CommitLsn()
	db.Close()
	tl := newTimeline(t, start)
	ingest(t, tl, wal, start)
	replayed := openDB(t, t.Name()+"-replayed", newFakeWAL(end), timelinePages{tl}, end)
	if got := ints(t, replayed, "SELECT count(*) FROM t"); !slices.Equal(got, []int{250}) {
		t.Fatalf("replayed after VACUUM: %v", got)
	}
}

func TestWALHeaderRepair(t *testing.T) {
	const start = lsn.Lsn(0x100)
	wal := newFakeWAL(start)
	db := openDB(t, t.Name()+"-writer", wal, newFake(), start)
	exec(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1), (2)")
	end := db.CommitLsn()
	db.Close()
	tl := newTimeline(t, start)
	ingest(t, tl, wal, start)

	pages := newFake()
	src := timelinePages{tl}
	first, err := src.GetPage(1, end)
	if err != nil {
		t.Fatal(err)
	}
	n := int(first[31]) | int(first[30])<<8
	for no := 1; no <= n; no++ {
		p, err := src.GetPage(uint32(no), end)
		if err != nil {
			t.Fatal(err)
		}
		pages.pages[uint32(no)] = p
	}
	pages.pages[1][18], pages.pages[1][19] = 2, 2 // what PRAGMA journal_mode = WAL left behind

	reader := openDB(t, t.Name()+"-reader", newFakeWAL(end), pages, end)
	if got := ints(t, reader, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("rows = %v, want [1 2]", got)
	}
	exec(t, reader, "INSERT INTO t VALUES (3)")
	var mode string
	if err := reader.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "memory" {
		t.Fatalf("journal_mode = %q, %v", mode, err)
	}
}
