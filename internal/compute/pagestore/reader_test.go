package pagestore

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	_ "github.com/ncruces/go-sqlite3/driver"
	"github.com/ncruces/go-sqlite3/vfs/readervfs"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/pageservice"
)

type fakePageserver struct {
	mu    sync.Mutex
	pages map[uint32][]byte
	fail  map[uint32]error
	calls []uint32
	lsns  []lsn.Lsn
}

func newFake(pages ...[]byte) *fakePageserver {
	f := &fakePageserver{pages: make(map[uint32][]byte), fail: make(map[uint32]error)}
	for i, p := range pages {
		f.pages[uint32(i+1)] = p
	}
	return f
}

func (f *fakePageserver) GetPage(page uint32, at lsn.Lsn) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, page)
	f.lsns = append(f.lsns, at)
	if err, ok := f.fail[page]; ok {
		delete(f.fail, page)
		return nil, err
	}
	data, ok := f.pages[page]
	if !ok {
		return nil, fmt.Errorf("%w: %d", pageservice.ErrNotFound, page)
	}
	return slices.Clone(data), nil
}

func (f *fakePageserver) callsFor(page uint32) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == page {
			n++
		}
	}
	return n
}

func header(pageSize int, count uint32) []byte {
	p := bytes.Repeat([]byte{1}, pageSize)
	copy(p, magic)
	field := uint16(pageSize)
	if pageSize == 65536 {
		field = 1
	}
	binary.BigEndian.PutUint16(p[16:18], field)
	binary.BigEndian.PutUint32(p[24:28], 7)
	binary.BigEndian.PutUint32(p[28:32], count)
	binary.BigEndian.PutUint32(p[92:96], 7)
	return p
}

func filled(pageSize int, b byte) []byte { return bytes.Repeat([]byte{b}, pageSize) }

func TestSize(t *testing.T) {
	cases := []struct {
		name  string
		first []byte
		want  int64
	}{
		{"three pages of 512", header(512, 3), 1536},
		{"one page of 8192", header(8192, 1), 8192},
		{"page size 65536 stored as 1", header(65536, 2), 131072},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := NewReader(newFake(c.first), 0x110).Size()
			if err != nil || got != c.want {
				t.Fatalf("Size = %d, %v, want %d", got, err, c.want)
			}
		})
	}
}

func TestSizeEmpty(t *testing.T) {
	f := newFake()
	r := NewReader(f, 0x110)
	for range 2 {
		if got, err := r.Size(); err != nil || got != 0 {
			t.Fatalf("Size = %d, %v, want 0", got, err)
		}
	}
	if n, err := r.ReadAt(make([]byte, 100), 0); n != 0 || err != io.EOF {
		t.Fatalf("ReadAt on empty = %d, %v, want 0, EOF", n, err)
	}
	if got := f.callsFor(1); got != 1 {
		t.Fatalf("page 1 fetched %d times, want 1", got)
	}
}

func TestBadHeader(t *testing.T) {
	short := header(512, 1)[:99]
	noMagic := header(512, 1)
	noMagic[0] = 'X'
	wrongSize := header(512, 1)
	binary.BigEndian.PutUint16(wrongSize[16:18], 1024)
	stale := header(512, 1)
	binary.BigEndian.PutUint32(stale[92:96], 6)
	tiny := header(512, 1)[:64]
	binary.BigEndian.PutUint16(tiny[16:18], 64)
	for name, first := range map[string][]byte{"short": short, "no magic": noMagic, "wrong page size": wrongSize, "stale count": stale, "tiny page": tiny} {
		t.Run(name, func(t *testing.T) {
			r := NewReader(newFake(first), 0x110)
			if _, err := r.Size(); !errors.Is(err, ErrBadHeader) {
				t.Fatalf("Size: %v, want ErrBadHeader", err)
			}
			if _, err := r.ReadAt(make([]byte, 10), 0); !errors.Is(err, ErrBadHeader) {
				t.Fatalf("ReadAt: %v, want ErrBadHeader", err)
			}
		})
	}
}

func TestReadAt(t *testing.T) {
	first := header(512, 3)
	f := newFake(first, filled(512, 2), filled(512, 3))
	r := NewReader(f, 0x110)
	cases := []struct {
		name string
		off  int64
		n    int
		want []byte
	}{
		{"header", 0, 100, first[:100]},
		{"whole page 1", 0, 512, first},
		{"whole page 2", 512, 512, filled(512, 2)},
		{"inside page 3", 1024 + 10, 20, filled(20, 3)},
		{"across pages 1 and 2", 510, 4, []byte{first[510], first[511], 2, 2}},
		{"from last byte of page 1", 511, 2, []byte{first[511], 2}},
		{"across three pages", 500, 536, slices.Concat(first[500:], filled(512, 2), filled(12, 3))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			buf := make([]byte, c.n)
			n, err := r.ReadAt(buf, c.off)
			if err != nil || n != c.n || !bytes.Equal(buf, c.want) {
				t.Fatalf("ReadAt(%d, %d) = %d, %v", c.n, c.off, n, err)
			}
		})
	}
	if got := f.callsFor(1); got != 1 {
		t.Fatalf("page 1 fetched %d times, want 1", got)
	}
	for i, at := range f.lsns {
		if at != 0x110 {
			t.Fatalf("call %d at %s, want 0/110", i, at)
		}
	}
}

func TestReadPastEnd(t *testing.T) {
	r := NewReader(newFake(header(512, 2), filled(512, 2)), 0x110)
	buf := bytes.Repeat([]byte{9}, 100)
	n, err := r.ReadAt(buf, 1024-50)
	if n != 50 || err != io.EOF || !bytes.Equal(buf[:50], filled(50, 2)) {
		t.Fatalf("partial = %d, %v", n, err)
	}
	if n, err := r.ReadAt(buf, 1024); n != 0 || err != io.EOF {
		t.Fatalf("past end = %d, %v, want 0, EOF", n, err)
	}
}

func TestPageErrors(t *testing.T) {
	boom := errors.New("boom")
	f := newFake(header(512, 3), filled(512, 2), filled(100, 3))
	f.fail[1] = boom
	f.fail[2] = boom
	r := NewReader(f, 0x110)

	if _, err := r.Size(); !errors.Is(err, boom) {
		t.Fatalf("Size: %v, want boom", err)
	}
	if got, err := r.Size(); err != nil || got != 1536 {
		t.Fatalf("Size retry = %d, %v, want 1536", got, err)
	}
	if n, err := r.ReadAt(make([]byte, 10), 512); n != 0 || !errors.Is(err, boom) {
		t.Fatalf("ReadAt page 2 = %d, %v, want boom", n, err)
	}
	if n, err := r.ReadAt(make([]byte, 10), 1024); n != 0 || !errors.Is(err, ErrPageSize) {
		t.Fatalf("ReadAt short page 3 = %d, %v, want ErrPageSize", n, err)
	}
}

func sqliteFile(t *testing.T, statements ...string) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "shop.db")
	db, err := sql.Open("sqlite3", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range slices.Concat([]string{"PRAGMA page_size=8192"}, statements) {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func split(data []byte, size int) [][]byte {
	var pages [][]byte
	for len(data) > 0 {
		pages = append(pages, data[:size])
		data = data[size:]
	}
	return pages
}

func openReader(t *testing.T, r *Reader) *sql.DB {
	t.Helper()
	name := t.Name() + ".db"
	readervfs.Create(name, r)
	t.Cleanup(func() { readervfs.Delete(name) })
	db, err := sql.Open("sqlite3", "file:"+name+"?vfs=reader")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestSQLiteReadsThroughReader(t *testing.T) {
	data := sqliteFile(t, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1), (2), (3)")
	if len(data) != 2*8192 {
		t.Fatalf("database is %d bytes, want 2 pages of 8192", len(data))
	}
	f := newFake(split(data, 8192)...)
	db := openReader(t, NewReader(f, 0x110))

	rows, err := db.Query("SELECT x FROM t ORDER BY x")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []int
	for rows.Next() {
		var x int
		if err := rows.Scan(&x); err != nil {
			t.Fatal(err)
		}
		got = append(got, x)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("rows = %v, want [1 2 3]", got)
	}
	if f.callsFor(2) == 0 {
		t.Fatal("page 2 never fetched")
	}
	if _, err := db.Exec("INSERT INTO t VALUES (4)"); err == nil {
		t.Fatal("write through reader succeeded, want read-only error")
	}
}

func TestSQLiteEmptyDatabase(t *testing.T) {
	db := openReader(t, NewReader(newFake(), 0x110))
	var n int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
		t.Fatalf("count = %d, %v, want 0", n, err)
	}
}
