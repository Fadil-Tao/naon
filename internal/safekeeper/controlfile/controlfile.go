package controlfile

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/Fadil-Tao/naon/internal/pageserver/ids"
	"github.com/Fadil-Tao/naon/internal/pageserver/iox"
	"github.com/Fadil-Tao/naon/internal/pageserver/lsn"
)

const (
	FileName = "safekeeper.control"

	magic     uint32 = 0x534B4354
	version   uint32 = 1
	fixedSize        = 4 + 4 + 16 + 16 + 6*8 + 4
	entrySize        = 16
	crcSize          = 4
)

var (
	ErrNotFound = errors.New("controlfile: not found")
	ErrCorrupt  = errors.New("controlfile: corrupt")
	ErrInvalid  = errors.New("controlfile: invalid state")
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type TermLsn struct {
	Term uint64
	Lsn  lsn.Lsn
}

type State struct {
	Tenant              ids.TenantID
	Timeline            ids.TimelineID
	Term                uint64
	TermHistory         []TermLsn
	SegmentSize         uint64
	TimelineStartLsn    lsn.Lsn
	LocalStartLsn       lsn.Lsn
	CommitLsn           lsn.Lsn
	RemoteConsistentLsn lsn.Lsn
}

func (s *State) Validate() error {
	if s.SegmentSize < 8 || s.SegmentSize&(s.SegmentSize-1) != 0 {
		return fmt.Errorf("%w: segment size %d", ErrInvalid, s.SegmentSize)
	}
	if !s.TimelineStartLsn.IsAligned() {
		return fmt.Errorf("%w: timeline start %s not aligned", ErrInvalid, s.TimelineStartLsn)
	}
	if s.LocalStartLsn < s.TimelineStartLsn {
		return fmt.Errorf("%w: local start %s below timeline start %s", ErrInvalid, s.LocalStartLsn, s.TimelineStartLsn)
	}
	if s.CommitLsn < s.LocalStartLsn {
		return fmt.Errorf("%w: commit %s below local start %s", ErrInvalid, s.CommitLsn, s.LocalStartLsn)
	}
	for i, e := range s.TermHistory {
		if e.Term == 0 || e.Term > s.Term {
			return fmt.Errorf("%w: history term %d, current term %d", ErrInvalid, e.Term, s.Term)
		}
		if e.Lsn < s.TimelineStartLsn {
			return fmt.Errorf("%w: history lsn %s below timeline start", ErrInvalid, e.Lsn)
		}
		if i > 0 && (e.Term <= s.TermHistory[i-1].Term || e.Lsn < s.TermHistory[i-1].Lsn) {
			return fmt.Errorf("%w: history not increasing at entry %d", ErrInvalid, i)
		}
	}
	return nil
}

func (s *State) Encode() ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	b := make([]byte, 0, fixedSize+entrySize*len(s.TermHistory)+crcSize)
	b = binary.BigEndian.AppendUint32(b, magic)
	b = binary.BigEndian.AppendUint32(b, version)
	b = append(b, s.Tenant[:]...)
	b = append(b, s.Timeline[:]...)
	b = binary.BigEndian.AppendUint64(b, s.Term)
	b = binary.BigEndian.AppendUint64(b, s.SegmentSize)
	b = binary.BigEndian.AppendUint64(b, uint64(s.TimelineStartLsn))
	b = binary.BigEndian.AppendUint64(b, uint64(s.LocalStartLsn))
	b = binary.BigEndian.AppendUint64(b, uint64(s.CommitLsn))
	b = binary.BigEndian.AppendUint64(b, uint64(s.RemoteConsistentLsn))
	b = binary.BigEndian.AppendUint32(b, uint32(len(s.TermHistory)))
	for _, e := range s.TermHistory {
		b = binary.BigEndian.AppendUint64(b, e.Term)
		b = binary.BigEndian.AppendUint64(b, uint64(e.Lsn))
	}
	return binary.BigEndian.AppendUint32(b, crc32.Checksum(b, castagnoli)), nil
}

func Decode(b []byte) (State, error) {
	if len(b) < fixedSize+crcSize {
		return State{}, fmt.Errorf("%w: %d bytes", ErrCorrupt, len(b))
	}
	body, sum := b[:len(b)-crcSize], binary.BigEndian.Uint32(b[len(b)-crcSize:])
	if crc32.Checksum(body, castagnoli) != sum {
		return State{}, fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	if binary.BigEndian.Uint32(body[0:]) != magic {
		return State{}, fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	if v := binary.BigEndian.Uint32(body[4:]); v != version {
		return State{}, fmt.Errorf("%w: version %d", ErrCorrupt, v)
	}
	var s State
	copy(s.Tenant[:], body[8:24])
	copy(s.Timeline[:], body[24:40])
	s.Term = binary.BigEndian.Uint64(body[40:])
	s.SegmentSize = binary.BigEndian.Uint64(body[48:])
	s.TimelineStartLsn = lsn.Lsn(binary.BigEndian.Uint64(body[56:]))
	s.LocalStartLsn = lsn.Lsn(binary.BigEndian.Uint64(body[64:]))
	s.CommitLsn = lsn.Lsn(binary.BigEndian.Uint64(body[72:]))
	s.RemoteConsistentLsn = lsn.Lsn(binary.BigEndian.Uint64(body[80:]))
	n := binary.BigEndian.Uint32(body[88:])
	rest := body[fixedSize:]
	if uint64(len(rest)) != uint64(n)*entrySize {
		return State{}, fmt.Errorf("%w: history length %d", ErrCorrupt, n)
	}
	for i := range n {
		e := rest[i*entrySize:]
		s.TermHistory = append(s.TermHistory, TermLsn{
			Term: binary.BigEndian.Uint64(e),
			Lsn:  lsn.Lsn(binary.BigEndian.Uint64(e[8:])),
		})
	}
	if err := s.Validate(); err != nil {
		return State{}, err
	}
	return s, nil
}

func Save(dir string, s *State) error {
	b, err := s.Encode()
	if err != nil {
		return err
	}
	return iox.WriteFile(filepath.Join(dir, FileName), b)
}

func Load(dir string) (State, error) {
	b, err := os.ReadFile(filepath.Join(dir, FileName))
	if errors.Is(err, os.ErrNotExist) {
		return State{}, fmt.Errorf("%w: %s", ErrNotFound, dir)
	}
	if err != nil {
		return State{}, fmt.Errorf("controlfile: %w", err)
	}
	return Decode(b)
}
