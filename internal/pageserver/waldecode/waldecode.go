package waldecode

import (
	"encoding/binary"
	"fmt"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/key"
	"github.com/Fadil-Tao/naon/internal/pageserver/layer/inmemory"
	"github.com/Fadil-Tao/naon/internal/pageserver/value"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

type Batch struct {
	Puts   []inmemory.Put
	EndLsn lsn.Lsn
	Commit bool
}

type Decoder interface {
	Feed(b []byte)
	Next() (Batch, bool, error)
	Lsn() lsn.Lsn
}

func PageKey(page uint32) key.Key { return key.Key{Field6: page} }

// CommitTimeKey holds, at every LSN, the time and LSN of the last commit at
// or before it. Field5 keeps it out of the page range.
var CommitTimeKey = key.Key{Field5: 1}

func commitTimePut(ts int64, at lsn.Lsn) inmemory.Put {
	v := make([]byte, 16)
	binary.BigEndian.PutUint64(v, uint64(ts))
	binary.BigEndian.PutUint64(v[8:], uint64(at))
	return inmemory.Put{Key: CommitTimeKey, Lsn: at, Value: value.Image(v)}
}

func PageOf(k key.Key) (uint32, bool) {
	if k.Field1 != 0 || k.Field2 != 0 || k.Field3 != 0 || k.Field4 != 0 || k.Field5 != 0 {
		return 0, false
	}
	return k.Field6, true
}

type SQLite struct {
	d       *walrecord.Decoder
	pending []walrecord.TxnPart
}

var _ Decoder = (*SQLite)(nil)

func NewSQLite(start lsn.Lsn) (*SQLite, error) {
	d, err := walrecord.NewDecoder(start)
	if err != nil {
		return nil, err
	}
	return &SQLite{d: d}, nil
}

func (s *SQLite) Feed(b []byte) { s.d.Feed(b) }
func (s *SQLite) Lsn() lsn.Lsn  { return s.d.Lsn() }

// Next returns one batch per committed transaction. TxnParts are held until
// their Commit and stamped at the Commit's LSN, so no LSN shows half a
// transaction, and batches only end on commit boundaries: a receiver that
// restarts from its last batch reads the parts again.
func (s *SQLite) Next() (Batch, bool, error) {
	for {
		rec, ok, err := s.d.Next()
		if err != nil || !ok {
			return Batch{}, ok, err
		}
		switch r := rec.Rec.(type) {
		case walrecord.TxnPart:
			s.pending = append(s.pending, r)
		case walrecord.Abort:
			s.pending = nil
			return Batch{EndLsn: rec.End}, true, nil
		case walrecord.Commit:
			b := Batch{EndLsn: rec.End, Commit: true}
			for _, p := range s.pending {
				b.Puts = appendTxn(b.Puts, walrecord.Transaction(p), rec.End)
			}
			if r.Timestamp != 0 {
				b.Puts = append(b.Puts, commitTimePut(r.Timestamp, rec.End))
			}
			s.pending = nil
			return b, true, nil
		case walrecord.Transaction:
			s.pending = nil
			return Batch{EndLsn: rec.End, Commit: true, Puts: appendTxn(nil, r, rec.End)}, true, nil
		case walrecord.PageImage:
			return Batch{EndLsn: rec.End, Puts: []inmemory.Put{imagePut(r, rec.End)}}, true, nil
		case walrecord.PagePatch:
			return Batch{EndLsn: rec.End, Puts: []inmemory.Put{patchPut(r, rec.End)}}, true, nil
		default:
			return Batch{}, false, fmt.Errorf("waldecode: unexpected record %T", r)
		}
	}
}

func appendTxn(puts []inmemory.Put, t walrecord.Transaction, at lsn.Lsn) []inmemory.Put {
	for _, img := range t.Images {
		puts = append(puts, imagePut(img, at))
	}
	for _, p := range t.Patches {
		puts = append(puts, patchPut(p, at))
	}
	return puts
}

func imagePut(r walrecord.PageImage, at lsn.Lsn) inmemory.Put {
	return inmemory.Put{Key: PageKey(r.Page), Lsn: at, Value: value.Image(r.Data)}
}

func patchPut(r walrecord.PagePatch, at lsn.Lsn) inmemory.Put {
	ranges := make([]value.PatchRange, len(r.Ranges))
	for i, rg := range r.Ranges {
		ranges[i] = value.PatchRange{Off: rg.Off, Data: rg.Data}
	}
	return inmemory.Put{Key: PageKey(r.Page), Lsn: at, Value: value.Record(value.PagePatch{Ranges: ranges})}
}
