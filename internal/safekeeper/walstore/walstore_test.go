package walstore

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/Fadil-Tao/naon/internal/pageserver/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/walrecord"
)

func makeWal(t *testing.T, n, size int) ([]byte, []lsn.Lsn) {
	t.Helper()
	var wal []byte
	var ends []lsn.Lsn
	for i := range n {
		var err error
		wal, err = walrecord.Append(wal, walrecord.PageImage{Page: uint32(i), Data: bytes.Repeat([]byte{byte(i + 1)}, size)})
		if err != nil {
			t.Fatal(err)
		}
		ends = append(ends, lsn.Lsn(len(wal)))
	}
	return wal, ends
}

func shift(ends []lsn.Lsn, by lsn.Lsn) []lsn.Lsn {
	out := make([]lsn.Lsn, len(ends))
	for i, e := range ends {
		out[i] = e + by
	}
	return out
}

func mustOpen(t *testing.T, dir string, seg uint64, start, scan lsn.Lsn) *Store {
	t.Helper()
	s, err := Open(dir, seg, start, scan, WalRecordEnd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mustWriteSync(t *testing.T, s *Store, at lsn.Lsn, data []byte) {
	t.Helper()
	if err := s.Write(at, data); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
}

func readAll(t *testing.T, s *Store, at lsn.Lsn) []byte {
	t.Helper()
	buf := make([]byte, s.FlushLsn()-at)
	n, err := s.Read(at, buf)
	if err != nil || n != len(buf) {
		t.Fatalf("read at %s: n=%d err=%v", at, n, err)
	}
	return buf
}

func segFiles(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, e := range entries {
		if _, err := lsn.ParseFileName(e.Name()); err != nil {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = fi.Size()
	}
	return out
}

func TestInvalidSegmentSize(t *testing.T) {
	for _, seg := range []uint64{0, 4, 100, 1000} {
		if _, err := Open(t.TempDir(), seg, 0, 0, WalRecordEnd); err == nil {
			t.Errorf("segment size %d accepted", seg)
		}
	}
}

func TestWriteReadAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, 64, 0, 0)
	data := make([]byte, 500)
	rand.New(rand.NewSource(1)).Read(data)
	at := lsn.Lsn(0)
	for _, n := range []int{1, 63, 64, 100, 7, 265} {
		if err := s.Write(at, data[at:at+lsn.Lsn(n)]); err != nil {
			t.Fatal(err)
		}
		at += lsn.Lsn(n)
	}
	if s.WriteLsn() != 500 || s.FlushLsn() != 0 {
		t.Fatalf("write=%s flush=%s, want 500 and 0", s.WriteLsn(), s.FlushLsn())
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if s.FlushLsn() != 500 {
		t.Fatalf("flush=%s, want 500", s.FlushLsn())
	}
	if !bytes.Equal(readAll(t, s, 0), data) {
		t.Fatal("data mismatch")
	}
	if !bytes.Equal(readAll(t, s, 130), data[130:]) {
		t.Fatal("data mismatch from 130")
	}
	files := segFiles(t, dir)
	if len(files) != 8 {
		t.Fatalf("got %d segments, want 8", len(files))
	}
	for name, size := range files {
		want := int64(64)
		if name == lsn.Lsn(448).FileName() {
			want = 500 - 448
		}
		if size != want {
			t.Errorf("segment %s size %d, want %d", name, size, want)
		}
	}
}

func TestReadBounds(t *testing.T) {
	s := mustOpen(t, t.TempDir(), 64, 0, 0)
	if err := s.Write(0, make([]byte, 40)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(0, make([]byte, 8)); err != io.EOF {
		t.Fatalf("read of unsynced WAL: %v, want io.EOF", err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(41, make([]byte, 8)); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("read past flush: %v", err)
	}
	if _, err := s.Read(40, make([]byte, 8)); err != io.EOF {
		t.Fatalf("read at flush: %v, want io.EOF", err)
	}
	n, err := s.Read(32, make([]byte, 100))
	if err != nil || n != 8 {
		t.Fatalf("short read: n=%d err=%v, want 8", n, err)
	}
}

func TestWriteGap(t *testing.T) {
	s := mustOpen(t, t.TempDir(), 64, 0, 0)
	mustWriteSync(t, s, 0, make([]byte, 16))
	for _, at := range []lsn.Lsn{0, 8, 24} {
		if err := s.Write(at, []byte{1}); !errors.Is(err, ErrGap) {
			t.Errorf("write at %s: %v, want ErrGap", at, err)
		}
	}
	if err := s.Write(16, []byte{1}); err != nil {
		t.Fatalf("write at end: %v", err)
	}
}

func TestReopenFindsEnd(t *testing.T) {
	dir := t.TempDir()
	wal, ends := makeWal(t, 10, 50)
	s := mustOpen(t, dir, 128, 0, 0)
	mustWriteSync(t, s, 0, wal)
	s.Close()
	for _, scan := range []lsn.Lsn{0, ends[3], ends[9]} {
		s := mustOpen(t, dir, 128, 0, scan)
		if s.FlushLsn() != ends[9] || s.WriteLsn() != ends[9] {
			t.Fatalf("scan from %s: flush=%s write=%s, want %s", scan, s.FlushLsn(), s.WriteLsn(), ends[9])
		}
		if !bytes.Equal(readAll(t, s, 0), wal) {
			t.Fatal("data mismatch")
		}
		s.Close()
	}
}

func TestReopenCutsCorruptTail(t *testing.T) {
	wal, ends := makeWal(t, 6, 50)
	cases := []struct {
		name string
		mess func(dir string)
		want lsn.Lsn
	}{
		{"partial record", func(dir string) {
			truncateSync(filepath.Join(dir, lsn.Lsn(256).FileName()), int64(ends[5]-256-10))
		}, ends[4]},
		{"flipped byte in last record", func(dir string) {
			flipByte(dir, ends[5]-20)
		}, ends[4]},
		{"flipped byte in middle record", func(dir string) {
			flipByte(dir, ends[2]+30)
		}, ends[2]},
		{"garbage after end", func(dir string) {
			f, _ := os.OpenFile(filepath.Join(dir, lsn.Lsn(256).FileName()), os.O_WRONLY|os.O_APPEND, 0)
			f.Write([]byte{0, 0, 0, 99, 1})
			f.Close()
		}, ends[5]},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := mustOpen(t, dir, 256, 0, 0)
			mustWriteSync(t, s, 0, wal)
			s.Close()
			tc.mess(dir)
			s = mustOpen(t, dir, 256, 0, 0)
			if s.FlushLsn() != tc.want {
				t.Fatalf("flush=%s, want %s", s.FlushLsn(), tc.want)
			}
			total := int64(0)
			for _, size := range segFiles(t, dir) {
				total += size
			}
			if total != int64(tc.want) {
				t.Fatalf("segment bytes %d, want %d", total, tc.want)
			}
			if !bytes.Equal(readAll(t, s, 0), wal[:tc.want]) {
				t.Fatal("data mismatch")
			}
			mustWriteSync(t, s, tc.want, wal[tc.want:])
			s.Close()
			s = mustOpen(t, dir, 256, 0, 0)
			if s.FlushLsn() != ends[5] {
				t.Fatalf("after rewrite flush=%s, want %s", s.FlushLsn(), ends[5])
			}
		})
	}
}

func flipByte(dir string, at lsn.Lsn) {
	seg := at &^ 255
	path := filepath.Join(dir, seg.FileName())
	b, _ := os.ReadFile(path)
	b[at-seg] ^= 0xFF
	os.WriteFile(path, b, 0o644)
}

func TestTruncate(t *testing.T) {
	dir := t.TempDir()
	wal, ends := makeWal(t, 8, 50)
	s := mustOpen(t, dir, 128, 0, 0)
	mustWriteSync(t, s, 0, wal)
	if err := s.Truncate(ends[8-1] + 1); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("truncate past end: %v", err)
	}
	if err := s.Truncate(ends[2]); err != nil {
		t.Fatal(err)
	}
	if s.FlushLsn() != ends[2] || s.WriteLsn() != ends[2] {
		t.Fatalf("flush=%s write=%s, want %s", s.FlushLsn(), s.WriteLsn(), ends[2])
	}
	for name := range segFiles(t, dir) {
		seg, _ := lsn.ParseFileName(name)
		if seg >= ends[2] {
			t.Errorf("segment %s survived truncate at %s", name, ends[2])
		}
	}
	other, _ := makeWal(t, 3, 9)
	mustWriteSync(t, s, ends[2], other)
	s.Close()
	s = mustOpen(t, dir, 128, 0, 0)
	want := append(append([]byte{}, wal[:ends[2]]...), other...)
	if s.FlushLsn() != lsn.Lsn(len(want)) {
		t.Fatalf("reopen flush=%s, want %d", s.FlushLsn(), len(want))
	}
	if !bytes.Equal(readAll(t, s, 0), want) {
		t.Fatal("data mismatch")
	}
}

func TestTruncateUnsynced(t *testing.T) {
	s := mustOpen(t, t.TempDir(), 64, 0, 0)
	mustWriteSync(t, s, 0, make([]byte, 40))
	if err := s.Write(40, make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	if err := s.Truncate(100); err != nil {
		t.Fatal(err)
	}
	if s.FlushLsn() != 40 || s.WriteLsn() != 100 {
		t.Fatalf("flush=%s write=%s, want 40 and 100", s.FlushLsn(), s.WriteLsn())
	}
}

func TestTruncateAtSegmentBoundary(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, 64, 0, 0)
	mustWriteSync(t, s, 0, make([]byte, 200))
	if err := s.Truncate(128); err != nil {
		t.Fatal(err)
	}
	files := segFiles(t, dir)
	if len(files) != 2 || files[lsn.Lsn(64).FileName()] != 64 {
		t.Fatalf("segments %v, want two full ones", files)
	}
	mustWriteSync(t, s, 128, make([]byte, 10))
	if got := segFiles(t, dir)[lsn.Lsn(128).FileName()]; got != 10 {
		t.Fatalf("new segment size %d, want 10", got)
	}
}

func TestRemoveBefore(t *testing.T) {
	dir := t.TempDir()
	data := make([]byte, 500)
	rand.New(rand.NewSource(2)).Read(data)
	s := mustOpen(t, dir, 64, 0, 0)
	mustWriteSync(t, s, 0, data)
	if err := s.RemoveBefore(501); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("remove past flush: %v", err)
	}
	if err := s.RemoveBefore(200); err != nil {
		t.Fatal(err)
	}
	if s.Start() != 192 {
		t.Fatalf("start=%s, want 192", s.Start())
	}
	if len(segFiles(t, dir)) != 5 {
		t.Fatalf("segments %v, want 5", segFiles(t, dir))
	}
	if _, err := s.Read(191, make([]byte, 1)); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("read below start: %v", err)
	}
	if !bytes.Equal(readAll(t, s, 192), data[192:]) {
		t.Fatal("data mismatch")
	}
	if err := s.RemoveBefore(100); err != nil || s.Start() != 192 {
		t.Fatalf("remove below start: err=%v start=%s", err, s.Start())
	}
	if err := s.Truncate(150); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("truncate below start: %v", err)
	}
}

func TestOpenFinishesTrim(t *testing.T) {
	dir := t.TempDir()
	wal, ends := makeWal(t, 10, 50)
	s := mustOpen(t, dir, 64, 0, 0)
	mustWriteSync(t, s, 0, wal)
	s.Close()
	s = mustOpen(t, dir, 64, 200, ends[5])
	if s.Start() != 200 || s.FlushLsn() != ends[9] {
		t.Fatalf("start=%s flush=%s", s.Start(), s.FlushLsn())
	}
	for name := range segFiles(t, dir) {
		if seg, _ := lsn.ParseFileName(name); seg < 192 {
			t.Errorf("segment %s below start survived", name)
		}
	}
}

func TestOpenMissing(t *testing.T) {
	wal, ends := makeWal(t, 10, 50)
	setup := func(t *testing.T) string {
		dir := t.TempDir()
		s := mustOpen(t, dir, 64, 0, 0)
		mustWriteSync(t, s, 0, wal)
		s.Close()
		return dir
	}
	t.Run("hole", func(t *testing.T) {
		dir := setup(t)
		os.Remove(filepath.Join(dir, lsn.Lsn(128).FileName()))
		if _, err := Open(dir, 64, 0, 0, WalRecordEnd); !errors.Is(err, ErrMissing) {
			t.Fatalf("got %v, want ErrMissing", err)
		}
	})
	t.Run("first segment", func(t *testing.T) {
		dir := setup(t)
		os.Remove(filepath.Join(dir, lsn.Lsn(0).FileName()))
		if _, err := Open(dir, 64, 0, 0, WalRecordEnd); !errors.Is(err, ErrMissing) {
			t.Fatalf("got %v, want ErrMissing", err)
		}
	})
	t.Run("commit beyond WAL", func(t *testing.T) {
		dir := setup(t)
		if _, err := Open(dir, 64, 0, ends[9]+8, WalRecordEnd); !errors.Is(err, ErrMissing) {
			t.Fatalf("got %v, want ErrMissing", err)
		}
	})
	t.Run("empty dir with commit", func(t *testing.T) {
		if _, err := Open(t.TempDir(), 64, 0, 8, WalRecordEnd); !errors.Is(err, ErrMissing) {
			t.Fatalf("got %v, want ErrMissing", err)
		}
	})
	t.Run("short middle segment", func(t *testing.T) {
		dir := setup(t)
		truncateSync(filepath.Join(dir, lsn.Lsn(64).FileName()), 10)
		if _, err := Open(dir, 64, 0, 0, WalRecordEnd); err == nil {
			t.Fatal("short middle segment accepted")
		}
	})
	t.Run("scan below start", func(t *testing.T) {
		if _, err := Open(t.TempDir(), 64, 16, 8, WalRecordEnd); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("got %v, want ErrOutOfRange", err)
		}
	})
}

func TestStartMidSegment(t *testing.T) {
	dir := t.TempDir()
	wal, ends := makeWal(t, 5, 30)
	s := mustOpen(t, dir, 64, 104, 104)
	if s.FlushLsn() != 104 {
		t.Fatalf("empty flush=%s, want 104", s.FlushLsn())
	}
	mustWriteSync(t, s, 104, wal)
	s.Close()
	s = mustOpen(t, dir, 64, 104, 104)
	if s.FlushLsn() != 104+ends[4] {
		t.Fatalf("flush=%s, want %s", s.FlushLsn(), 104+ends[4])
	}
	if !bytes.Equal(readAll(t, s, 104), wal) {
		t.Fatal("data mismatch")
	}
	if _, err := s.Read(96, make([]byte, 8)); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("read below start: %v", err)
	}
}

func TestOtherFilesIgnored(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "safekeeper.control"), []byte("x"), 0o644)
	s := mustOpen(t, dir, 64, 0, 0)
	mustWriteSync(t, s, 0, make([]byte, 10))
	s.Close()
	mustOpen(t, dir, 64, 0, 0)
}

func TestClosed(t *testing.T) {
	s := mustOpen(t, t.TempDir(), 64, 0, 0)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(0, []byte{1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
	if err := s.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("sync after close: %v", err)
	}
}

func TestWalRecordEnd(t *testing.T) {
	wal, ends := makeWal(t, 4, 20)
	shifted := shift(ends, 64)
	cases := []struct {
		name string
		data []byte
		want lsn.Lsn
	}{
		{"empty", nil, 64},
		{"whole", wal, shifted[3]},
		{"cut header", wal[:ends[1]+5], shifted[1]},
		{"cut body", wal[:ends[2]-3], shifted[1]},
		{"zeros after", append(append([]byte{}, wal...), make([]byte, 64)...), shifted[3]},
	}
	for _, tc := range cases {
		got, err := WalRecordEnd(bytes.NewReader(tc.data), 64)
		if err != nil || got != tc.want {
			t.Errorf("%s: got %s err=%v, want %s", tc.name, got, err, tc.want)
		}
	}
	if _, err := WalRecordEnd(bytes.NewReader(wal), 3); err == nil {
		t.Error("unaligned start accepted")
	}
}
