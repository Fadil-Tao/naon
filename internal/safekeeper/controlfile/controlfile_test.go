package controlfile

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Fadil-Tao/naon/internal/pageserver/ids"
	"github.com/Fadil-Tao/naon/internal/pageserver/iox"
)

func sample() State {
	return State{
		Tenant:              ids.NewTenantID(),
		Timeline:            ids.NewTimelineID(),
		Term:                5,
		TermHistory:         []TermLsn{{1, 0x100}, {2, 0x400}, {4, 0x400}, {5, 0x900}},
		SegmentSize:         16 << 20,
		TimelineStartLsn:    0x100,
		LocalStartLsn:       0x100,
		CommitLsn:           0x880,
		RemoteConsistentLsn: 0x500,
	}
}

func TestSaveLoad(t *testing.T) {
	dir := t.TempDir()
	want := sample()
	if err := Save(dir, &want); err != nil {
		t.Fatal(err)
	}
	got, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
	want.Term = 6
	want.CommitLsn = 0x900
	if err := Save(dir, &want); err != nil {
		t.Fatal(err)
	}
	got, err = Load(dir)
	if err != nil || got.Term != 6 || got.CommitLsn != 0x900 {
		t.Fatalf("after overwrite: %+v err=%v", got, err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 || entries[0].Name() != FileName {
		t.Fatalf("dir has %v, want only %s", entries, FileName)
	}
}

func TestEmptyHistory(t *testing.T) {
	s := State{SegmentSize: 1 << 20}
	b, err := s.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil || got.Term != 0 || len(got.TermHistory) != 0 {
		t.Fatalf("got %+v err=%v", got, err)
	}
}

func TestLoadMissing(t *testing.T) {
	if _, err := Load(t.TempDir()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
}

func TestDecodeCorrupt(t *testing.T) {
	s := sample()
	b, err := s.Encode()
	if err != nil {
		t.Fatal(err)
	}
	for i := range b {
		c := append([]byte{}, b...)
		c[i] ^= 0x01
		if _, err := Decode(c); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flip byte %d: got %v, want ErrCorrupt", i, err)
		}
	}
	for _, n := range []int{0, 10, fixedSize, len(b) - 1} {
		if _, err := Decode(b[:n]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("truncated to %d: got %v, want ErrCorrupt", n, err)
		}
	}
}

func TestDecodeRejectsBadHeaderWithValidCRC(t *testing.T) {
	s := sample()
	b, _ := s.Encode()
	reseal := func(c []byte) []byte {
		body := c[:len(c)-crcSize]
		return binary.BigEndian.AppendUint32(append([]byte{}, body...), crc32.Checksum(body, castagnoli))
	}
	badMagic := append([]byte{}, b...)
	badMagic[0] ^= 0xFF
	badVersion := append([]byte{}, b...)
	badVersion[7] = 9
	badCount := append([]byte{}, b...)
	badCount[91] = 7
	shortCount := append([]byte{}, b...)
	shortCount[91] = 2
	for name, c := range map[string][]byte{"magic": badMagic, "version": badVersion, "count": badCount, "short count": shortCount} {
		if _, err := Decode(reseal(c)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: got %v, want ErrCorrupt", name, err)
		}
	}
}

func TestValidate(t *testing.T) {
	cases := map[string]func(*State){
		"zero segment size":        func(s *State) { s.SegmentSize = 0 },
		"segment not power of 2":   func(s *State) { s.SegmentSize = 3 << 20 },
		"unaligned timeline start": func(s *State) { s.TimelineStartLsn = 0x101; s.LocalStartLsn = 0x101 },
		"local below timeline":     func(s *State) { s.LocalStartLsn = 0x80 },
		"commit below local":       func(s *State) { s.LocalStartLsn = 0x200; s.CommitLsn = 0x180 },
		"history term zero":        func(s *State) { s.TermHistory[0].Term = 0 },
		"history above term":       func(s *State) { s.Term = 4 },
		"history term repeats":     func(s *State) { s.TermHistory[2].Term = 2 },
		"history term goes down":   func(s *State) { s.TermHistory[1].Term = 1 },
		"history lsn goes down":    func(s *State) { s.TermHistory[3].Lsn = 0x300 },
		"history below timeline":   func(s *State) { s.TermHistory[0].Lsn = 0x80 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := sample()
			s.TermHistory = append([]TermLsn{}, s.TermHistory...)
			mutate(&s)
			if err := s.Validate(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("got %v, want ErrInvalid", err)
			}
			dir := t.TempDir()
			if err := Save(dir, &s); !errors.Is(err, ErrInvalid) {
				t.Fatalf("save: got %v, want ErrInvalid", err)
			}
			if _, err := os.Stat(filepath.Join(dir, FileName)); !os.IsNotExist(err) {
				t.Fatal("invalid state was written")
			}
		})
	}
	s := sample()
	if err := s.Validate(); err != nil {
		t.Fatalf("sample invalid: %v", err)
	}
}

func TestSaveLeavesOldOnFailedWrite(t *testing.T) {
	dir := t.TempDir()
	s := sample()
	if err := Save(dir, &s); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, FileName+iox.TempSuffix), []byte("junk"), 0o644)
	got, err := Load(dir)
	if err != nil || got.Term != s.Term {
		t.Fatalf("got %+v err=%v", got, err)
	}
}
