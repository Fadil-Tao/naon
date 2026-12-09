package pagestore

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/vfs"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

type fakeWAL struct {
	mu     sync.Mutex
	next   lsn.Lsn
	writes [][]byte
	fail   map[int]error
}

func newFakeWAL(start lsn.Lsn) *fakeWAL {
	return &fakeWAL{next: start, fail: make(map[int]error)}
}

func (w *fakeWAL) Write(data []byte) (lsn.Lsn, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err, ok := w.fail[len(w.writes)+1]; ok {
		return 0, err
	}
	w.writes = append(w.writes, bytes.Clone(data))
	w.next += lsn.Lsn(len(data))
	return w.next, nil
}

func (w *fakeWAL) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.writes)
}

// transaction returns write i as one transaction: its TxnParts merged, after
// checking the write is whole records ending in a Commit with a timestamp.
func (w *fakeWAL) transaction(t *testing.T, i int) walrecord.Transaction {
	t.Helper()
	w.mu.Lock()
	data := w.writes[i]
	w.mu.Unlock()
	recs := decodeWrite(t, data)
	if len(recs) < 2 {
		t.Fatalf("write %d: %d records, want parts and a Commit", i, len(recs))
	}
	c, ok := recs[len(recs)-1].(walrecord.Commit)
	if !ok || c.Timestamp == 0 {
		t.Fatalf("write %d: last record %#v, want a Commit with a timestamp", i, recs[len(recs)-1])
	}
	var tx walrecord.Transaction
	for _, rec := range recs[:len(recs)-1] {
		p, ok := rec.(walrecord.TxnPart)
		if !ok {
			t.Fatalf("write %d: record is %T, want TxnPart", i, rec)
		}
		tx.Images = append(tx.Images, p.Images...)
		tx.Patches = append(tx.Patches, p.Patches...)
	}
	return tx
}

func newTestStorage(t *testing.T, wal WAL, pages ...[]byte) *storage {
	t.Helper()
	s, err := newStorage(wal, NewReader(newFake(pages...), 0x100), 0x100)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func mustWrite(t *testing.T, s *storage, no uint32, data []byte) {
	t.Helper()
	if n, err := s.writeAt(data, int64(no-1)*int64(len(data))); err != nil || n != len(data) {
		t.Fatalf("write page %d = %d, %v", no, n, err)
	}
}

func TestStorageEmpty(t *testing.T) {
	s := newTestStorage(t, newFakeWAL(0x100))
	if size, err := s.fileSize(); err != nil || size != 0 {
		t.Fatalf("size = %d, %v", size, err)
	}
	if n, err := s.readAt(make([]byte, 100), 0); n != 0 || err != io.EOF {
		t.Fatalf("read empty = %d, %v, want 0, EOF", n, err)
	}
}

func TestStorageWriteRules(t *testing.T) {
	s := newTestStorage(t, newFakeWAL(0x100))
	for _, n := range []int{100, 1536} {
		if _, err := s.writeAt(make([]byte, n), 0); !errors.Is(err, ErrUnaligned) {
			t.Fatalf("%d-byte first write: %v, want ErrUnaligned", n, err)
		}
	}
	mustWrite(t, s, 3, filled(1024, 3))
	if s.pageSize != 1024 {
		t.Fatalf("page size = %d, want 1024 from first write", s.pageSize)
	}
	for _, c := range []struct {
		n   int
		off int64
	}{{512, 0}, {1024, 100}, {2048, 0}} {
		if _, err := s.writeAt(make([]byte, c.n), c.off); !errors.Is(err, ErrUnaligned) {
			t.Fatalf("write %d at %d: %v, want ErrUnaligned", c.n, c.off, err)
		}
	}
	mustWrite(t, s, 1, filled(1024, 1))
	if size, _ := s.fileSize(); size != 3072 {
		t.Fatalf("size after writing page 1 below page 3 = %d, want 3072", size)
	}
	buf := make([]byte, 1024)
	if n, err := s.readAt(buf, 1024); n != 1024 || err != nil || !bytes.Equal(buf, make([]byte, 1024)) {
		t.Fatalf("hole page 2 = %d, %v, want zeros", n, err)
	}
	if n, err := s.readAt(buf, 2048); n != 1024 || err != nil || !bytes.Equal(buf, filled(1024, 3)) {
		t.Fatalf("dirty page 3 = %d, %v", n, err)
	}
	if n, err := s.readAt(buf, 2048+512); n != 512 || err != io.EOF {
		t.Fatalf("read across end = %d, %v, want 512, EOF", n, err)
	}
}

func TestStorageTransactionKinds(t *testing.T) {
	first := header(512, 4)
	wal := newFakeWAL(0x100)
	s := newTestStorage(t, wal, first, filled(512, 2), filled(512, 3), filled(512, 4))

	small := bytes.Clone(first)
	small[24], small[92] = 9, 9
	mustWrite(t, s, 1, small)
	big := filled(512, 2)
	for i := range 300 {
		big[i] = 0xEE
	}
	mustWrite(t, s, 2, big)
	mustWrite(t, s, 3, filled(512, 3))
	mustWrite(t, s, 5, filled(512, 5))
	if err := s.sync(); err != nil {
		t.Fatal(err)
	}

	tx := wal.transaction(t, 0)
	if len(tx.Patches) != 1 || tx.Patches[0].Page != 1 || len(tx.Patches[0].Ranges) != 2 {
		t.Fatalf("patches = %+v, want page 1 with 2 ranges", tx.Patches)
	}
	if r := tx.Patches[0].Ranges; r[0].Off != 24 || len(r[0].Data) != 1 || r[1].Off != 92 || len(r[1].Data) != 1 {
		t.Fatalf("ranges = %+v, want bytes 24 and 92", r)
	}
	if len(tx.Images) != 2 || tx.Images[0].Page != 2 || tx.Images[1].Page != 5 {
		t.Fatalf("images = pages %v, want [2 5]", imagePages(tx))
	}
	if !bytes.Equal(tx.Images[0].Data, big) || !bytes.Equal(tx.Images[1].Data, filled(512, 5)) {
		t.Fatal("image data does not match the written pages")
	}
	if got := s.lsn(); got != wal.next {
		t.Fatalf("commit lsn = %s, want %s", got, wal.next)
	}
}

func TestStorageNearbyChangesMerge(t *testing.T) {
	wal := newFakeWAL(0x100)
	s := newTestStorage(t, wal, header(512, 2), filled(512, 2))
	page := filled(512, 2)
	page[10], page[14] = 9, 9
	mustWrite(t, s, 2, page)
	if err := s.sync(); err != nil {
		t.Fatal(err)
	}
	tx := wal.transaction(t, 0)
	if len(tx.Patches) != 1 || len(tx.Patches[0].Ranges) != 1 {
		t.Fatalf("patches = %+v, want one range covering bytes 10..14", tx.Patches)
	}
	if r := tx.Patches[0].Ranges[0]; r.Off != 10 || !bytes.Equal(r.Data, page[10:15]) {
		t.Fatalf("range = %d %v, want 10 %v", r.Off, r.Data, page[10:15])
	}
}

func TestVFSLocks(t *testing.T) {
	s := newTestStorage(t, newFakeWAL(0x100))
	s.writerWait = 50 * time.Millisecond
	name := t.Name()
	registryMu.Lock()
	registry[name] = s
	registryMu.Unlock()
	t.Cleanup(func() { unregister(name) })
	open := func() *file {
		f, _, err := pageVFS{}.Open(name, vfs.OPEN_MAIN_DB)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f.(*file)
	}
	lock := func(f *file, l vfs.LockLevel, want error) {
		t.Helper()
		if err := f.Lock(l); !errors.Is(err, want) && err != want {
			t.Fatalf("lock %v: %v, want %v", l, err, want)
		}
	}
	a, b := open(), open()
	lock(a, vfs.LOCK_SHARED, nil)
	lock(b, vfs.LOCK_SHARED, nil)
	lock(a, vfs.LOCK_RESERVED, nil)
	lock(b, vfs.LOCK_RESERVED, sqlite3.BUSY)
	lock(a, vfs.LOCK_EXCLUSIVE, nil) // readers don't hold it up

	if _, err := a.WriteAt(filled(512, 7), 0); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Size(); n != 0 {
		t.Fatalf("reader sees the writer's uncommitted size %d", n)
	}
	if err := a.Sync(0); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Size(); n != 0 {
		t.Fatalf("reader's pinned snapshot moved to size %d", n)
	}
	a.Unlock(vfs.LOCK_SHARED)
	if n, _ := a.Size(); n != 512 {
		t.Fatalf("writer after commit sees size %d, want 512", n)
	}
	lock(b, vfs.LOCK_RESERVED, sqlite3.BUSY_SNAPSHOT)
	b.Unlock(vfs.LOCK_NONE)
	lock(b, vfs.LOCK_SHARED, nil)
	got := make([]byte, 512)
	if n, err := b.ReadAt(got, 0); n != 512 || err != nil || got[0] != 7 {
		t.Fatalf("new snapshot read = %d %v %d", n, err, got[0])
	}
	lock(b, vfs.LOCK_RESERVED, nil)
	if ok, _ := a.CheckReservedLock(); !ok {
		t.Fatal("CheckReservedLock missed b")
	}
}

func imagePages(tx walrecord.Transaction) []uint32 {
	var out []uint32
	for _, img := range tx.Images {
		out = append(out, img.Page)
	}
	return out
}

func TestStorageNothingToCommit(t *testing.T) {
	wal := newFakeWAL(0x100)
	s := newTestStorage(t, wal, header(512, 2), filled(512, 2))
	if err := s.sync(); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, s, 2, filled(512, 2))
	if err := s.sync(); err != nil {
		t.Fatal(err)
	}
	if wal.count() != 0 {
		t.Fatalf("%d WAL writes, want 0", wal.count())
	}
	if s.lsn() != 0x100 {
		t.Fatalf("commit lsn = %s, want 0/100", s.lsn())
	}
}

func TestStorageCommittedPagesAreCached(t *testing.T) {
	fake := newFake(header(512, 2), filled(512, 2))
	wal := newFakeWAL(0x100)
	s, err := newStorage(wal, NewReader(fake, 0x100), 0x100)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 512)
	for range 3 {
		if _, err := s.readAt(buf, 512); err != nil {
			t.Fatal(err)
		}
	}
	if got := fake.callsFor(2); got != 1 {
		t.Fatalf("page 2 fetched %d times, want 1", got)
	}
	mustWrite(t, s, 2, filled(512, 7))
	if err := s.sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.readAt(buf, 512); err != nil || !bytes.Equal(buf, filled(512, 7)) {
		t.Fatalf("after commit page 2 = %v, %v", buf[:4], err)
	}
	if got := fake.callsFor(2); got != 1 {
		t.Fatalf("page 2 fetched %d times after commit, want 1", got)
	}
}

func TestStorageTruncate(t *testing.T) {
	wal := newFakeWAL(0x100)
	s := newTestStorage(t, wal, header(512, 3), filled(512, 2), filled(512, 3))
	mustWrite(t, s, 3, filled(512, 9))
	mustWrite(t, s, 4, filled(512, 4))
	if err := s.truncate(1024); err != nil {
		t.Fatal(err)
	}
	if size, _ := s.fileSize(); size != 1024 {
		t.Fatalf("size = %d, want 1024", size)
	}
	if n, err := s.readAt(make([]byte, 512), 1024); n != 0 || err != io.EOF {
		t.Fatalf("read truncated page = %d, %v, want 0, EOF", n, err)
	}
	if err := s.sync(); err != nil {
		t.Fatal(err)
	}
	if wal.count() != 0 {
		t.Fatalf("truncated dirty pages were written: %d writes", wal.count())
	}

	mustWrite(t, s, 3, filled(512, 3))
	if err := s.sync(); err != nil {
		t.Fatal(err)
	}
	tx := wal.transaction(t, 0)
	if len(tx.Images) != 1 || tx.Images[0].Page != 3 || len(tx.Patches) != 0 {
		t.Fatalf("regrown page 3: images %v patches %d, want image of page 3", imagePages(tx), len(tx.Patches))
	}
}

func TestStorageBrokenAfterFailedWrite(t *testing.T) {
	boom := errors.New("boom")
	wal := newFakeWAL(0x100)
	wal.fail[1] = boom
	s := newTestStorage(t, wal, header(512, 2), filled(512, 2))
	mustWrite(t, s, 2, filled(512, 8))
	if err := s.sync(); !errors.Is(err, ErrBroken) || !errors.Is(err, boom) {
		t.Fatalf("sync: %v, want ErrBroken wrapping boom", err)
	}
	if s.lsn() != 0x100 {
		t.Fatalf("commit lsn moved to %s", s.lsn())
	}
	delete(wal.fail, 1)
	checks := map[string]error{
		"sync":     s.sync(),
		"truncate": s.truncate(0),
	}
	_, checks["read"] = s.readAt(make([]byte, 10), 0)
	_, checks["write"] = s.writeAt(make([]byte, 512), 0)
	_, checks["size"] = s.fileSize()
	for name, err := range checks {
		if !errors.Is(err, ErrBroken) {
			t.Fatalf("%s after failure: %v, want ErrBroken", name, err)
		}
	}
	if wal.count() != 0 {
		t.Fatalf("%d WAL writes after failure, want 0", wal.count())
	}
}

func decodeWrite(t *testing.T, data []byte) []walrecord.Record {
	t.Helper()
	d, err := walrecord.NewDecoder(0)
	if err != nil {
		t.Fatal(err)
	}
	d.Feed(data)
	var recs []walrecord.Record
	for {
		rec, ok, err := d.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		recs = append(recs, rec.Rec)
	}
	if d.Pending() != 0 {
		t.Fatalf("write ends %d bytes into a record", d.Pending())
	}
	return recs
}

func TestStorageBigTransactionIsChunked(t *testing.T) {
	wal := newFakeWAL(0x100)
	s := newTestStorage(t, wal)
	for no := uint32(1); no <= 300; no++ {
		mustWrite(t, s, no, filled(65536, byte(no)))
	}
	if err := s.sync(); err != nil {
		t.Fatalf("sync of a %d MiB transaction: %v", 300*65536>>20, err)
	}
	if wal.count() < 3 {
		t.Fatalf("%d WAL writes, want the transaction split into several", wal.count())
	}
	var pages []uint32
	var last walrecord.Record
	for i, w := range wal.writes {
		if len(w) > maxWrite {
			t.Fatalf("write %d is %d bytes, over %d", i, len(w), maxWrite)
		}
		for _, rec := range decodeWrite(t, w) {
			if _, done := last.(walrecord.Commit); done {
				t.Fatalf("record %T after the Commit", rec)
			}
			switch r := rec.(type) {
			case walrecord.TxnPart:
				pages = append(pages, imagePages(walrecord.Transaction(r))...)
			case walrecord.Commit:
				if r.TxnID == 0 || r.Timestamp == 0 {
					t.Fatalf("commit %+v has no id or timestamp", r)
				}
			default:
				t.Fatalf("write %d holds %T, want TxnPart or Commit", i, rec)
			}
			last = rec
		}
	}
	if _, ok := last.(walrecord.Commit); !ok {
		t.Fatalf("last record is %T, want Commit", last)
	}
	if len(pages) != 300 || !slices.IsSorted(pages) || pages[0] != 1 || pages[299] != 300 {
		t.Fatalf("parts hold %d pages, want 1..300 once each", len(pages))
	}
	if s.lsn() != wal.next {
		t.Fatalf("commit lsn %s, want the end of the last write %s", s.lsn(), wal.next)
	}

	mustWrite(t, s, 1, filled(65536, 0xEE))
	if err := s.sync(); err != nil || wal.count() == 0 {
		t.Fatal(err)
	}
	if recs := decodeWrite(t, wal.writes[len(wal.writes)-1]); len(recs) != 2 {
		t.Fatalf("small transaction after a big one is %d records, want one part and a Commit", len(recs))
	}
}

func TestStorageBigTransactionFailedChunkBreaks(t *testing.T) {
	boom := errors.New("boom")
	wal := newFakeWAL(0x100)
	wal.fail[2] = boom
	s := newTestStorage(t, wal)
	for no := uint32(1); no <= 300; no++ {
		mustWrite(t, s, no, filled(65536, byte(no)))
	}
	if err := s.sync(); !errors.Is(err, ErrBroken) || !errors.Is(err, boom) {
		t.Fatalf("sync: %v, want ErrBroken wrapping boom", err)
	}
	if s.lsn() != 0x100 || wal.count() != 1 {
		t.Fatalf("commit lsn %s after %d writes, want 0x100 after 1", s.lsn(), wal.count())
	}
	if _, err := s.fileSize(); !errors.Is(err, ErrBroken) {
		t.Fatalf("size after failure: %v, want ErrBroken", err)
	}
}

func TestStorageMissingCommittedPage(t *testing.T) {
	s := newTestStorage(t, newFakeWAL(0x100), header(512, 3), filled(512, 2))
	if _, err := s.readAt(make([]byte, 512), 1024); !errors.Is(err, ErrMissing) {
		t.Fatalf("read page 3: %v, want ErrMissing", err)
	}
}

func TestWriterHandoverIsImmediate(t *testing.T) {
	s := newTestStorage(t, newFakeWAL(0x100))
	name := t.Name()
	registryMu.Lock()
	registry[name] = s
	registryMu.Unlock()
	t.Cleanup(func() { unregister(name) })
	open := func() *file {
		f, _, err := pageVFS{}.Open(name, vfs.OPEN_MAIN_DB)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f.(*file)
	}
	a, b := open(), open()
	a.Lock(vfs.LOCK_SHARED)
	a.Lock(vfs.LOCK_RESERVED)
	b.Lock(vfs.LOCK_SHARED)
	got := make(chan error, 1)
	go func() { got <- b.Lock(vfs.LOCK_RESERVED) }()
	select {
	case err := <-got:
		t.Fatalf("b became the writer while a held it: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	released := time.Now()
	a.Unlock(vfs.LOCK_NONE)
	if err := <-got; err != nil {
		t.Fatalf("b after a released: %v", err)
	}
	if took := time.Since(released); took > 20*time.Millisecond {
		t.Fatalf("handover took %s, want immediate", took)
	}
}
