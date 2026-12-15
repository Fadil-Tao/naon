package pagestore

import (
	"context"
	"database/sql"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

func conn(t *testing.T, db *Database) *sql.Conn {
	t.Helper()
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func run(t *testing.T, c *sql.Conn, q string) {
	t.Helper()
	if _, err := c.ExecContext(context.Background(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func count(t *testing.T, c *sql.Conn) int {
	t.Helper()
	var n int
	if err := c.QueryRowContext(context.Background(), "SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// within fails the test if f takes longer than d: the call was blocked.
func within(t *testing.T, d time.Duration, what string, f func()) {
	t.Helper()
	start := time.Now()
	f()
	if took := time.Since(start); took > d {
		t.Fatalf("%s took %s, want under %s", what, took, d)
	}
}

func TestReadersDontWaitForWriter(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	w, r := conn(t, db), conn(t, db)
	run(t, w, "BEGIN IMMEDIATE")
	run(t, w, "INSERT INTO t VALUES (2)")
	within(t, time.Second, "read during an open write transaction", func() {
		if n := count(t, r); n != 1 {
			t.Fatalf("reader sees %d rows, want 1 (no uncommitted rows)", n)
		}
	})
	run(t, w, "COMMIT")
	if n := count(t, r); n != 2 {
		t.Fatalf("after commit reader sees %d rows, want 2", n)
	}
}

// heldWAL holds each write, once hold is set, until release is closed:
// a commit stuck waiting on the safekeepers.
type heldWAL struct {
	*fakeWAL
	hold    atomic.Bool
	held    chan struct{}
	release chan struct{}
}

func (w *heldWAL) Write(data []byte) (lsn.Lsn, error) {
	if w.hold.Load() {
		w.held <- struct{}{}
		<-w.release
	}
	return w.fakeWAL.Write(data)
}

func TestReadsDontWaitForCommit(t *testing.T) {
	wal := &heldWAL{fakeWAL: newFakeWAL(0x100), held: make(chan struct{}), release: make(chan struct{})}
	db := openDB(t, t.Name(), wal, newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	w, r := conn(t, db), conn(t, db)
	ctx := context.Background()

	wal.hold.Store(true)
	committed := make(chan error, 1)
	go func() {
		_, err := w.ExecContext(ctx, "INSERT INTO t VALUES (2)")
		committed <- err
	}()
	<-wal.held

	read := make(chan int, 1)
	go func() {
		var n int
		r.QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&n)
		read <- n
	}()
	select {
	case n := <-read:
		if n != 1 {
			t.Errorf("read during the commit sees %d rows, want 1", n)
		}
	case <-time.After(time.Second):
		t.Error("read waited for the commit in flight")
	}
	close(wal.release)
	if err := <-committed; err != nil {
		t.Fatal(err)
	}
	if n := count(t, r); n != 2 {
		t.Fatalf("after the commit reader sees %d rows, want 2", n)
	}
}

func TestSnapshotHoldsForReadTransaction(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	r, w := conn(t, db), conn(t, db)
	run(t, r, "BEGIN")
	if n := count(t, r); n != 1 {
		t.Fatal(n)
	}
	within(t, time.Second, "commit while a reader holds a snapshot", func() {
		run(t, w, "INSERT INTO t VALUES (2)")
	})
	if n := count(t, r); n != 1 {
		t.Fatalf("read transaction sees %d rows, want its snapshot's 1", n)
	}
	run(t, r, "COMMIT")
	if n := count(t, r); n != 2 {
		t.Fatalf("after its transaction the reader sees %d rows, want 2", n)
	}
}

func TestWritersTakeTurns(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)")
	a, b := conn(t, db), conn(t, db)
	run(t, a, "BEGIN IMMEDIATE")
	run(t, a, "INSERT INTO t VALUES (1)")
	done := make(chan error, 1)
	go func() {
		_, err := b.ExecContext(context.Background(), "INSERT INTO t VALUES (2)")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("second writer ran during the first's transaction: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	run(t, a, "COMMIT")
	if err := <-done; err != nil {
		t.Fatalf("second writer after the first committed: %v", err)
	}
	if n := count(t, a); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}
}

func TestStaleUpgradeFailsFast(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)")
	r, w := conn(t, db), conn(t, db)
	run(t, r, "BEGIN DEFERRED")
	count(t, r)
	run(t, w, "INSERT INTO t VALUES (1)")
	within(t, 2*time.Second, "writing on a stale snapshot", func() {
		_, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (2)")
		if err == nil || !strings.Contains(err.Error(), "locked") {
			t.Fatalf("write on a stale snapshot: %v, want database is locked", err)
		}
	})
	run(t, r, "ROLLBACK")
	run(t, r, "INSERT INTO t VALUES (2)")
	if n := count(t, r); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}
}

func TestLongQueryBlocksNobody(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (0)")
	slow, other := conn(t, db), conn(t, db)
	done := make(chan error, 1)
	go func() {
		var n int
		done <- slow.QueryRowContext(context.Background(),
			"WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 10000000) SELECT count(*) FROM c, t").Scan(&n)
	}()
	time.Sleep(100 * time.Millisecond)
	within(t, time.Second, "read and write beside a long query", func() {
		run(t, other, "INSERT INTO t VALUES (1)")
		count(t, other)
	})
	select {
	case err := <-done:
		t.Fatalf("the long query was already done (%v): nothing was tested", err)
	default:
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestVersionsArePruned(t *testing.T) {
	db := openDB(t, t.Name(), newFakeWAL(0x100), newFake(), 0x100)
	exec(t, db, "CREATE TABLE t(x)")
	r, w := conn(t, db), conn(t, db)
	run(t, r, "BEGIN")
	count(t, r)
	for i := range 5 {
		run(t, w, "INSERT INTO t VALUES ("+strconv.Itoa(i)+")")
	}
	s := db.storage
	s.mu.Lock()
	held := len(s.versions[2])
	s.mu.Unlock()
	if held < 2 {
		t.Fatalf("page 2 holds %d versions while a reader pins an old one, want several", held)
	}
	run(t, r, "COMMIT")
	r.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	for no, vs := range s.versions {
		if len(vs) > 1 {
			t.Fatalf("page %d keeps %d versions with no reader left", no, len(vs))
		}
	}
	if len(s.pins) != 0 && len(s.pins) != 1 {
		t.Fatalf("pins = %v", s.pins)
	}
}

// TestSnapshotStress moves money between accounts from several writers while
// readers check that every snapshot balances. A reader seeing half a
// transaction, or a lost update, breaks the total.
func TestSnapshotStress(t *testing.T) {
	const start = lsn.Lsn(0x100)
	const accounts, each = 20, 100
	wal := newFakeWAL(start)
	db := openDB(t, t.Name(), wal, newFake(), start)
	exec(t, db, "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, pad BLOB)")
	for i := range accounts {
		exec(t, db, "INSERT INTO acct VALUES ("+strconv.Itoa(i)+", "+strconv.Itoa(each)+", randomblob(3000))")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var moves, reads, busy atomic.Int64
	fail := make(chan string, 16)
	for w := range 4 {
		wg.Go(func() {
			r := rand.New(rand.NewSource(int64(w)))
			for ctx.Err() == nil {
				tx, err := db.Begin()
				if err != nil {
					busy.Add(1)
					continue
				}
				from, to, amt := r.Intn(accounts), r.Intn(accounts), r.Intn(10)
				_, err1 := tx.Exec("UPDATE acct SET bal = bal - ?, pad = randomblob(3000) WHERE id = ?", amt, from)
				_, err2 := tx.Exec("UPDATE acct SET bal = bal + ? WHERE id = ?", amt, to)
				if err1 != nil || err2 != nil {
					tx.Rollback()
					busy.Add(1)
					continue
				}
				if err := tx.Commit(); err != nil {
					fail <- "commit: " + err.Error()
					return
				}
				moves.Add(1)
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			c, err := db.Conn(context.Background())
			if err != nil {
				fail <- err.Error()
				return
			}
			defer c.Close()
			for ctx.Err() == nil {
				var sum, n int
				if _, err := c.ExecContext(context.Background(), "BEGIN"); err != nil {
					fail <- "begin: " + err.Error()
					return
				}
				err1 := c.QueryRowContext(context.Background(), "SELECT sum(bal) FROM acct").Scan(&sum)
				err2 := c.QueryRowContext(context.Background(), "SELECT count(*) FROM acct WHERE bal IS NOT NULL").Scan(&n)
				c.ExecContext(context.Background(), "COMMIT")
				if err1 != nil || err2 != nil {
					fail <- "read: " + errString(err1, err2)
					return
				}
				if sum != accounts*each || n != accounts {
					fail <- "snapshot sum " + strconv.Itoa(sum) + " over " + strconv.Itoa(n) + " accounts"
					return
				}
				reads.Add(1)
			}
		})
	}
	wg.Wait()
	close(fail)
	for f := range fail {
		t.Fatal(f)
	}
	if moves.Load() < 20 || reads.Load() < 20 {
		t.Fatalf("too little work: %d moves, %d reads", moves.Load(), reads.Load())
	}
	t.Logf("%d moves, %d snapshot reads, %d busy retries", moves.Load(), reads.Load(), busy.Load())
	var check string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity_check = %q, %v", check, err)
	}
	end := db.CommitLsn()
	db.Close()

	tl := newTimeline(t, start)
	ingest(t, tl, wal, start)
	replayed := openDB(t, t.Name()+"-replayed", newFakeWAL(end), timelinePages{tl}, end)
	var sum int
	if err := replayed.QueryRow("SELECT sum(bal) FROM acct").Scan(&sum); err != nil || sum != accounts*each {
		t.Fatalf("WAL replay sum = %d, %v", sum, err)
	}
}

func errString(errs ...error) string {
	var s []string
	for _, e := range errs {
		if e != nil {
			s = append(s, e.Error())
		}
	}
	return strings.Join(s, "; ")
}
