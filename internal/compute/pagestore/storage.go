package pagestore

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/ncruces/go-sqlite3/vfs"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const mergeGap = 8

// maxWrite caps one WAL write. A transaction goes out as TxnPart records and
// a Commit stamped with the commit time: in one write when it fits, else in
// several, each holding whole records only.
var maxWrite = 8 << 20

var (
	ErrBroken    = errors.New("pagestore: database is broken after a failed commit")
	ErrUnaligned = errors.New("pagestore: write is not a whole page")
	ErrMissing   = errors.New("pagestore: committed page is missing on the pageserver")
)

type WAL interface {
	Write(data []byte) (lsn.Lsn, error)
}

// storage is one branch's database file, shared by every connection of its
// compute. Committed pages are kept per version (one version per commit):
// a connection holding a read lock reads the version it pinned, so readers
// never wait for the writer and never see its uncommitted pages, and the
// writer never waits for readers. Pages unchanged since the compute opened
// come from the pageserver at the open LSN.
type storage struct {
	wal    WAL
	reader *Reader

	mu            sync.Mutex
	opens         int
	pageSize      int64
	ver           uint64                   // latest committed version
	versions      map[uint32][]pageVersion // pages committed since open, oldest first
	base          map[uint32][]byte        // pages as of open, fetched on demand
	sizes         []sizeVersion            // file size per version, oldest first
	committedSize int64                    // size at s.ver
	pins          map[uint64]int           // versions pinned by readers
	multi         map[uint32]bool          // pages holding more than one version
	writer        *file                    // holds RESERVED or more
	writerFree    *sync.Cond               // signalled when writer becomes nil
	writerWait    time.Duration            // how long a connection waits to become the writer
	size          int64                    // the writer's file size
	dirty         map[uint32][]byte        // the writer's uncommitted pages
	commitLsn     lsn.Lsn
	txnID         uint64
	broken        error
	obs           Observer
}

// Observer receives what the compute does, for metrics. Its functions run
// with the storage locked and must be quick; nil ones are skipped.
type Observer struct {
	// Commit reports a transaction that reached the safekeepers: its WAL
	// bytes and how long writing them took.
	Commit func(walBytes int64, took time.Duration)
	// WriterWait reports how long a connection waited for another writer.
	WriterWait func(took time.Duration)
}

type pageVersion struct {
	ver  uint64
	data []byte
}

type sizeVersion struct {
	ver  uint64
	size int64
}

func newStorage(wal WAL, reader *Reader, start lsn.Lsn) (*storage, error) {
	pageSize, err := reader.PageSize()
	if err != nil {
		return nil, err
	}
	size, err := reader.Size()
	if err != nil {
		return nil, err
	}
	s := &storage{
		wal:           wal,
		reader:        reader,
		pageSize:      int64(pageSize),
		size:          size,
		committedSize: size,
		sizes:         []sizeVersion{{0, size}},
		versions:      make(map[uint32][]pageVersion),
		base:          make(map[uint32][]byte),
		pins:          make(map[uint64]int),
		multi:         make(map[uint32]bool),
		dirty:         make(map[uint32][]byte),
		commitLsn:     start,
	}
	s.writerFree = sync.NewCond(&s.mu)
	s.writerWait = BusyTimeout
	return s, nil
}

// awaitWriter waits, with s.mu held, until no other connection is the
// writer, for up to s.writerWait. Waiting here hands the lock over the moment
// it is free; SQLite's own busy handler would poll with growing sleeps.
func (s *storage) awaitWriter(f *file) bool {
	if s.writer == nil || s.writer == f {
		return true
	}
	start := time.Now()
	if s.obs.WriterWait != nil {
		defer func() { s.obs.WriterWait(time.Since(start)) }()
	}
	deadline := start.Add(s.writerWait)
	for s.writer != nil && s.writer != f {
		left := time.Until(deadline)
		if left <= 0 {
			return false
		}
		t := time.AfterFunc(left, s.writerFree.Broadcast)
		s.writerFree.Wait()
		t.Stop()
	}
	return true
}

func (s *storage) lsn() lsn.Lsn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitLsn
}

func (s *storage) err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.broken
}

// readAt reads as the writer: its uncommitted pages over the latest version.
func (s *storage) readAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readWriter(p, off)
}

// readFor reads what connection f may see: the writer's view if f is the
// writer, else the version f pinned (the latest one if f holds no lock).
func (s *storage) readFor(f *file, p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f == s.writer {
		return s.readWriter(p, off)
	}
	return s.readVersion(s.viewOf(f), p, off)
}

func (s *storage) sizeFor(f *file) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return 0, s.broken
	}
	if f == s.writer {
		return s.size, nil
	}
	return s.sizeAt(s.viewOf(f)), nil
}

func (s *storage) viewOf(f *file) uint64 {
	if f.level >= vfs.LOCK_SHARED {
		return f.snap
	}
	return s.ver
}

func (s *storage) readVersion(v uint64, p []byte, off int64) (int, error) {
	if s.broken != nil {
		return 0, s.broken
	}
	size := s.sizeAt(v)
	n := 0
	for n < len(p) {
		pos := off + int64(n)
		if pos >= size {
			return n, io.EOF
		}
		data, err := s.pageAt(uint32(pos/s.pageSize+1), v)
		if err != nil {
			return n, err
		}
		n += copy(p[n:], data[pos%s.pageSize:])
	}
	return n, nil
}

func (s *storage) readWriter(p []byte, off int64) (int, error) {
	if s.broken != nil {
		return 0, s.broken
	}
	n := 0
	for n < len(p) {
		pos := off + int64(n)
		if pos >= s.size {
			return n, io.EOF
		}
		no := uint32(pos/s.pageSize + 1)
		data, err := s.current(no)
		if err != nil {
			return n, err
		}
		n += copy(p[n:], data[pos%s.pageSize:])
	}
	return n, nil
}

func (s *storage) writeAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return 0, s.broken
	}
	if s.pageSize == 0 && validPageSize(len(p)) {
		s.pageSize = int64(len(p))
	}
	if s.pageSize == 0 || int64(len(p)) != s.pageSize || off%s.pageSize != 0 {
		return 0, fmt.Errorf("%w: %d bytes at %d", ErrUnaligned, len(p), off)
	}
	s.dirty[uint32(off/s.pageSize+1)] = bytes.Clone(p)
	s.size = max(s.size, off+s.pageSize)
	return len(p), nil
}

func (s *storage) truncate(size int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return s.broken
	}
	s.size = size
	for no := range s.dirty {
		if s.beyond(no, size) {
			delete(s.dirty, no)
		}
	}
	return nil
}

func (s *storage) fileSize() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return 0, s.broken
	}
	return s.size, nil
}

func (s *storage) sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken != nil {
		return s.broken
	}
	tx, err := s.transaction()
	if err != nil {
		return err
	}
	if len(tx.Images)+len(tx.Patches) > 0 {
		start := time.Now()
		// The WAL write waits on the safekeepers. Readers see only committed
		// versions, and only the writer, whose connection is in this call,
		// touches dirty pages, txnID and the WAL, so s.mu is released for it.
		s.mu.Unlock()
		end, err := s.writeTxn(tx)
		s.mu.Lock()
		if err != nil {
			s.broken = fmt.Errorf("%w: %w", ErrBroken, err)
			return s.broken
		}
		if s.obs.Commit != nil {
			s.obs.Commit(int64(end-s.commitLsn), time.Since(start))
		}
		s.commitLsn = end
	}
	if len(s.dirty) > 0 || s.size != s.committedSize {
		s.ver++
		for no, data := range s.dirty {
			if s.beyond(no, s.size) {
				continue
			}
			s.versions[no] = append(s.versions[no], pageVersion{s.ver, data})
			if len(s.versions[no]) > 1 {
				s.multi[no] = true
			}
		}
		if s.size != s.committedSize {
			s.sizes = append(s.sizes, sizeVersion{s.ver, s.size})
		}
		s.committedSize = s.size
	}
	clear(s.dirty)
	return nil
}

// prune drops page versions no pinned reader can see: for each page, all
// but the newest version at or before the oldest pin.
func (s *storage) prune() {
	oldest := s.ver
	for v := range s.pins {
		oldest = min(oldest, v)
	}
	for no := range s.multi {
		vs := s.versions[no]
		keep := 0
		for i, pv := range vs {
			if pv.ver <= oldest {
				keep = i
			}
		}
		if keep > 0 {
			s.versions[no] = slices.Clone(vs[keep:])
		}
		if len(s.versions[no]) <= 1 {
			delete(s.multi, no)
		}
	}
	keep := 0
	for i, sv := range s.sizes {
		if sv.ver <= oldest {
			keep = i
		}
	}
	s.sizes = s.sizes[keep:]
}

// cacheBytes is the memory held by committed page versions and pages read
// from the pageserver.
func (s *storage) cacheBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, vs := range s.versions {
		for _, v := range vs {
			n += int64(len(v.data))
		}
	}
	for _, data := range s.base {
		n += int64(len(data))
	}
	return n
}

func (s *storage) unpin(v uint64) {
	if s.pins[v]--; s.pins[v] <= 0 {
		delete(s.pins, v)
	}
}

func (s *storage) sizeAt(v uint64) int64 {
	size := s.sizes[0].size
	for _, sv := range s.sizes {
		if sv.ver <= v {
			size = sv.size
		}
	}
	return size
}

// pageAt is page no as of version v: its newest version at or before v, or
// the page as it was when the compute opened.
func (s *storage) pageAt(no uint32, v uint64) ([]byte, error) {
	vs := s.versions[no]
	for i := len(vs) - 1; i >= 0; i-- {
		if vs[i].ver <= v {
			return vs[i].data, nil
		}
	}
	if data, ok := s.base[no]; ok {
		return data, nil
	}
	data := make([]byte, s.pageSize)
	n, err := s.reader.ReadAt(data, int64(no-1)*s.pageSize)
	if errors.Is(err, io.EOF) && n < len(data) {
		return nil, fmt.Errorf("%w: page %d", ErrMissing, no)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	s.base[no] = data
	return data, nil
}

func (s *storage) writeTxn(tx walrecord.Transaction) (lsn.Lsn, error) {
	var buf []byte
	var part walrecord.TxnPart
	size := 0
	flush := func() error {
		if len(part.Images)+len(part.Patches) == 0 {
			return nil
		}
		var err error
		if buf, err = walrecord.Append(buf, part); err != nil {
			return err
		}
		part, size = walrecord.TxnPart{}, 0
		if len(buf) >= maxWrite/2 {
			_, err = s.wal.Write(buf)
			buf = nil
		}
		return err
	}
	add := func(n int) error {
		if size+n > maxWrite/2 {
			return flush()
		}
		return nil
	}
	for _, img := range tx.Images {
		if err := add(len(img.Data)); err != nil {
			return 0, err
		}
		part.Images = append(part.Images, img)
		size += len(img.Data)
	}
	for _, p := range tx.Patches {
		n := patchSize(p)
		if err := add(n); err != nil {
			return 0, err
		}
		part.Patches = append(part.Patches, p)
		size += n
	}
	if err := flush(); err != nil {
		return 0, err
	}
	s.txnID++
	buf, err := walrecord.Append(buf, walrecord.Commit{TxnID: s.txnID, Timestamp: time.Now().UnixNano()})
	if err != nil {
		return 0, err
	}
	return s.wal.Write(buf)
}

func patchSize(p walrecord.PagePatch) int {
	n := 8
	for _, r := range p.Ranges {
		n += 8 + len(r.Data)
	}
	return n
}

func (s *storage) transaction() (walrecord.Transaction, error) {
	var tx walrecord.Transaction
	for _, no := range slices.Sorted(maps.Keys(s.dirty)) {
		cur := s.dirty[no]
		if s.beyond(no, s.committedSize) {
			tx.Images = append(tx.Images, walrecord.PageImage{Page: no, Data: cur})
			continue
		}
		old, err := s.committed(no)
		if err != nil {
			return walrecord.Transaction{}, err
		}
		ranges := walrecord.Diff(old, cur, mergeGap)
		changed := 0
		for _, r := range ranges {
			changed += len(r.Data)
		}
		switch {
		case len(ranges) == 0:
		case changed > len(cur)/2:
			tx.Images = append(tx.Images, walrecord.PageImage{Page: no, Data: cur})
		default:
			tx.Patches = append(tx.Patches, walrecord.PagePatch{Page: no, Ranges: ranges})
		}
	}
	return tx, nil
}

func (s *storage) current(no uint32) ([]byte, error) {
	if data, ok := s.dirty[no]; ok {
		return data, nil
	}
	if s.beyond(no, s.committedSize) {
		return make([]byte, s.pageSize), nil
	}
	return s.committed(no)
}

func (s *storage) committed(no uint32) ([]byte, error) {
	return s.pageAt(no, s.ver)
}

func (s *storage) beyond(no uint32, size int64) bool {
	return int64(no-1)*s.pageSize >= size
}

func validPageSize(n int) bool {
	return n >= 512 && n <= 65536 && n&(n-1) == 0
}
