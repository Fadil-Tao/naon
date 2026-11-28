package walstore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/Fadil-Tao/naon/internal/pageserver/iox"
	"github.com/Fadil-Tao/naon/internal/pageserver/lsn"
)

var (
	ErrGap        = errors.New("walstore: write does not continue at end of WAL")
	ErrOutOfRange = errors.New("walstore: LSN out of range")
	ErrMissing    = errors.New("walstore: missing WAL")
	ErrClosed     = errors.New("walstore: closed")
)

type FindEnd func(r io.Reader, start lsn.Lsn) (lsn.Lsn, error)

type Store struct {
	dir      string
	segSize  uint64
	start    lsn.Lsn
	write    lsn.Lsn
	flush    lsn.Lsn
	cur      *os.File
	curStart lsn.Lsn
	dirDirty bool
	broken   error
}

func Open(dir string, segSize uint64, start, scanFrom lsn.Lsn, findEnd FindEnd) (*Store, error) {
	if segSize < 8 || segSize&(segSize-1) != 0 {
		return nil, fmt.Errorf("walstore: segment size %d is not a power of two >= 8", segSize)
	}
	if scanFrom < start {
		return nil, fmt.Errorf("%w: scan from %s below start %s", ErrOutOfRange, scanFrom, start)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("walstore: %w", err)
	}
	s := &Store{dir: dir, segSize: segSize, start: start}
	if err := s.removeBelow(s.segFloor(start)); err != nil {
		return nil, err
	}
	segs, err := s.segments()
	if err != nil {
		return nil, err
	}
	physEnd, err := s.checkContiguous(segs)
	if err != nil {
		return nil, err
	}
	if physEnd < scanFrom {
		return nil, fmt.Errorf("%w: WAL ends at %s, need at least %s", ErrMissing, physEnd, scanFrom)
	}
	end := scanFrom
	if physEnd > scanFrom {
		end, err = findEnd(&scanReader{s: s, at: scanFrom, limit: physEnd}, scanFrom)
		if err != nil {
			return nil, err
		}
		if end < scanFrom || end > physEnd {
			return nil, fmt.Errorf("walstore: end of WAL %s outside [%s, %s]", end, scanFrom, physEnd)
		}
	}
	if err := s.truncateFiles(end); err != nil {
		return nil, err
	}
	s.write, s.flush = end, end
	return s, nil
}

func (s *Store) Start() lsn.Lsn      { return s.start }
func (s *Store) WriteLsn() lsn.Lsn   { return s.write }
func (s *Store) FlushLsn() lsn.Lsn   { return s.flush }
func (s *Store) SegmentSize() uint64 { return s.segSize }

func (s *Store) SegmentFloor(l lsn.Lsn) lsn.Lsn { return s.segFloor(l) }

func (s *Store) Write(at lsn.Lsn, data []byte) error {
	if s.broken != nil {
		return s.broken
	}
	if at != s.write {
		return fmt.Errorf("%w: got %s, end is %s", ErrGap, at, s.write)
	}
	for len(data) > 0 {
		seg := s.segFloor(s.write)
		if s.cur == nil || s.curStart != seg {
			if err := s.switchTo(seg); err != nil {
				return s.fail(err)
			}
		}
		off := uint64(s.write - seg)
		n := min(uint64(len(data)), s.segSize-off)
		if _, err := s.cur.WriteAt(data[:n], int64(off)); err != nil {
			return s.fail(fmt.Errorf("walstore: write %s: %w", s.write, err))
		}
		s.write += lsn.Lsn(n)
		data = data[n:]
	}
	return nil
}

func (s *Store) Sync() error {
	if s.broken != nil {
		return s.broken
	}
	if s.cur != nil {
		if err := s.cur.Sync(); err != nil {
			return s.fail(fmt.Errorf("walstore: fsync: %w", err))
		}
	}
	if s.dirDirty {
		if err := iox.SyncDir(s.dir); err != nil {
			return s.fail(err)
		}
		s.dirDirty = false
	}
	s.flush = s.write
	return nil
}

func (s *Store) Read(at lsn.Lsn, p []byte) (int, error) {
	if s.broken != nil {
		return 0, s.broken
	}
	if at < s.start || at > s.flush {
		return 0, fmt.Errorf("%w: read at %s, have [%s, %s]", ErrOutOfRange, at, s.start, s.flush)
	}
	if at == s.flush {
		return 0, io.EOF
	}
	return s.readRange(at, p, s.flush)
}

func (s *Store) Truncate(at lsn.Lsn) error {
	if s.broken != nil {
		return s.broken
	}
	if at < s.start || at > s.write {
		return fmt.Errorf("%w: truncate at %s, have [%s, %s]", ErrOutOfRange, at, s.start, s.write)
	}
	if err := s.closeCur(); err != nil {
		return s.fail(err)
	}
	if err := s.truncateFiles(at); err != nil {
		return s.fail(err)
	}
	s.write = at
	s.flush = min(s.flush, at)
	return nil
}

func (s *Store) RemoveBefore(at lsn.Lsn) error {
	if s.broken != nil {
		return s.broken
	}
	if at > s.flush {
		return fmt.Errorf("%w: remove before %s, flushed to %s", ErrOutOfRange, at, s.flush)
	}
	floor := s.segFloor(at)
	if floor <= s.start {
		return nil
	}
	if err := s.removeBelow(floor); err != nil {
		return s.fail(err)
	}
	s.start = floor
	return nil
}

func (s *Store) Close() error {
	if s.broken == ErrClosed {
		return nil
	}
	err := s.closeCur()
	s.broken = ErrClosed
	return err
}

func (s *Store) fail(err error) error {
	s.broken = err
	return err
}

func (s *Store) segFloor(l lsn.Lsn) lsn.Lsn { return l &^ lsn.Lsn(s.segSize-1) }

func (s *Store) segPath(seg lsn.Lsn) string { return filepath.Join(s.dir, seg.FileName()) }

func (s *Store) segments() ([]lsn.Lsn, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("walstore: %w", err)
	}
	var segs []lsn.Lsn
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		seg, err := lsn.ParseFileName(e.Name())
		if err != nil {
			continue
		}
		if seg != s.segFloor(seg) {
			return nil, fmt.Errorf("walstore: segment %s not aligned to %d", e.Name(), s.segSize)
		}
		segs = append(segs, seg)
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i] < segs[j] })
	return segs, nil
}

func (s *Store) checkContiguous(segs []lsn.Lsn) (lsn.Lsn, error) {
	if len(segs) == 0 {
		return s.start, nil
	}
	if segs[0] != s.segFloor(s.start) {
		return 0, fmt.Errorf("%w: first segment %s, want %s", ErrMissing, segs[0].FileName(), s.segFloor(s.start).FileName())
	}
	var end lsn.Lsn
	for i, seg := range segs {
		if i > 0 && seg != segs[i-1]+lsn.Lsn(s.segSize) {
			return 0, fmt.Errorf("%w: segment after %s", ErrMissing, segs[i-1].FileName())
		}
		fi, err := os.Stat(s.segPath(seg))
		if err != nil {
			return 0, fmt.Errorf("walstore: %w", err)
		}
		size := uint64(fi.Size())
		last := i == len(segs)-1
		if size > s.segSize || (!last && size != s.segSize) {
			return 0, fmt.Errorf("walstore: segment %s has size %d", seg.FileName(), size)
		}
		end = seg + lsn.Lsn(size)
	}
	return max(end, s.start), nil
}

func (s *Store) removeBelow(floor lsn.Lsn) error {
	segs, err := s.segments()
	if err != nil {
		return err
	}
	removed := false
	for _, seg := range segs {
		if seg >= floor {
			break
		}
		if err := os.Remove(s.segPath(seg)); err != nil {
			return fmt.Errorf("walstore: %w", err)
		}
		removed = true
	}
	if removed {
		return iox.SyncDir(s.dir)
	}
	return nil
}

func (s *Store) truncateFiles(at lsn.Lsn) error {
	segs, err := s.segments()
	if err != nil {
		return err
	}
	changed := false
	for _, seg := range segs {
		switch {
		case seg >= at:
			if err := os.Remove(s.segPath(seg)); err != nil {
				return fmt.Errorf("walstore: %w", err)
			}
			changed = true
		case seg+lsn.Lsn(s.segSize) > at:
			if err := truncateSync(s.segPath(seg), int64(at-seg)); err != nil {
				return err
			}
		}
	}
	if changed {
		return iox.SyncDir(s.dir)
	}
	return nil
}

func truncateSync(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("walstore: %w", err)
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return fmt.Errorf("walstore: truncate %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("walstore: fsync %s: %w", path, err)
	}
	return nil
}

func (s *Store) switchTo(seg lsn.Lsn) error {
	if err := s.closeCur(); err != nil {
		return err
	}
	path := s.segPath(seg)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err == nil {
		s.dirDirty = true
	} else if errors.Is(err, os.ErrExist) {
		f, err = os.OpenFile(path, os.O_WRONLY, 0)
	}
	if err != nil {
		return fmt.Errorf("walstore: open %s: %w", path, err)
	}
	s.cur, s.curStart = f, seg
	return nil
}

func (s *Store) closeCur() error {
	if s.cur == nil {
		return nil
	}
	f := s.cur
	s.cur = nil
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("walstore: fsync: %w", err)
	}
	return f.Close()
}

func (s *Store) readRange(at lsn.Lsn, p []byte, limit lsn.Lsn) (int, error) {
	n := 0
	for n < len(p) && at < limit {
		seg := s.segFloor(at)
		off := uint64(at - seg)
		want := min(uint64(len(p)-n), s.segSize-off, uint64(limit-at))
		f, err := os.Open(s.segPath(seg))
		if err != nil {
			return n, fmt.Errorf("walstore: %w", err)
		}
		_, err = f.ReadAt(p[n:n+int(want)], int64(off))
		f.Close()
		if err != nil {
			return n, fmt.Errorf("walstore: read %s: %w", at, err)
		}
		n += int(want)
		at += lsn.Lsn(want)
	}
	return n, nil
}

type scanReader struct {
	s     *Store
	at    lsn.Lsn
	limit lsn.Lsn
}

func (r *scanReader) Read(p []byte) (int, error) {
	if r.at >= r.limit {
		return 0, io.EOF
	}
	n, err := r.s.readRange(r.at, p, r.limit)
	r.at += lsn.Lsn(n)
	return n, err
}
