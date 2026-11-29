package protocol

import (
	"errors"
	"fmt"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/controlfile"
)

var ErrHistoryMismatch = errors.New("protocol: term histories disagree")

type TermLsn = controlfile.TermLsn

type TermHistory []TermLsn

func (h TermHistory) UpTo(l lsn.Lsn) TermHistory {
	for i, e := range h {
		if e.Lsn > l {
			return h[:i]
		}
	}
	return h
}

func (h TermHistory) LastTerm() uint64 {
	if len(h) == 0 {
		return 0
	}
	return h[len(h)-1].Term
}

func HighestCommonPoint(prop, sk TermHistory, skEnd lsn.Lsn) (TermLsn, bool, error) {
	if len(sk) > 0 && sk[len(sk)-1].Lsn > skEnd {
		return TermLsn{}, false, fmt.Errorf("%w: safekeeper history ends at %s beyond WAL end %s", ErrHistoryMismatch, sk[len(sk)-1].Lsn, skEnd)
	}
	last := -1
	for i := 0; i < min(len(prop), len(sk)); i++ {
		if prop[i].Term != sk[i].Term {
			break
		}
		if prop[i].Lsn != sk[i].Lsn {
			return TermLsn{}, false, fmt.Errorf("%w: term %d starts at %s and %s", ErrHistoryMismatch, prop[i].Term, prop[i].Lsn, sk[i].Lsn)
		}
		last = i
	}
	if last < 0 {
		return TermLsn{}, false, nil
	}
	end := skEnd
	if last+1 < len(sk) {
		end = sk[last+1].Lsn
	}
	if last+1 < len(prop) {
		end = min(end, prop[last+1].Lsn)
	}
	return TermLsn{Term: prop[last].Term, Lsn: end}, true, nil
}
