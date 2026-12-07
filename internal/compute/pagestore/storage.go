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

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const mergeGap = 8

// maxWrite caps one WAL write. A transaction bigger than this goes out as
// TxnPart chunks and a Commit, each write holding whole records only.
var maxWrite = 8 << 20

var (
	ErrBroken    = errors.New("pagestore: database is broken after a failed commit")
	ErrUnaligned = errors.New("pagestore: write is not a whole page")
	ErrMissing   = errors.New("pagestore: committed page is missing on the pageserver")
)

type WAL interface {
	Write(data []byte) (lsn.Lsn, error)
}

type storage struct {
	wal    WAL
	reader *Reader

	mu            sync.Mutex
	open          bool
	pageSize      int64
	size          int64
	committedSize int64
	pages         map[uint32][]byte
	dirty         map[uint32][]byte
	commitLsn     lsn.Lsn
	txnID         uint64
	broken        error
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
	return &storage{
		wal:           wal,
		reader:        reader,
		pageSize:      int64(pageSize),
		size:          size,
		committedSize: size,
		pages:         make(map[uint32][]byte),
		dirty:         make(map[uint32][]byte),
		commitLsn:     start,
	}, nil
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

func (s *storage) readAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
		end, err := s.writeTxn(tx)
		if err != nil {
			s.broken = fmt.Errorf("%w: %w", ErrBroken, err)
			return s.broken
		}
		s.commitLsn = end
	}
	maps.Copy(s.pages, s.dirty)
	for no := range s.pages {
		if s.beyond(no, s.size) {
			delete(s.pages, no)
		}
	}
	s.committedSize = s.size
	clear(s.dirty)
	return nil
}

func (s *storage) writeTxn(tx walrecord.Transaction) (lsn.Lsn, error) {
	if rec, err := walrecord.Append(nil, tx); err == nil && len(rec) <= maxWrite {
		return s.wal.Write(rec)
	}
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
	if data, ok := s.pages[no]; ok {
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
	s.pages[no] = data
	return data, nil
}

func (s *storage) beyond(no uint32, size int64) bool {
	return int64(no-1)*s.pageSize >= size
}

func validPageSize(n int) bool {
	return n >= 512 && n <= 65536 && n&(n-1) == 0
}
