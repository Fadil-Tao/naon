package protocol

import (
	"errors"
	"reflect"
	"testing"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

func tl(term uint64, l lsn.Lsn) TermLsn { return TermLsn{Term: term, Lsn: l} }

func TestUpTo(t *testing.T) {
	h := TermHistory{tl(1, 10), tl(2, 30), tl(4, 30), tl(5, 50)}
	cases := []struct {
		at   lsn.Lsn
		want int
	}{{5, 0}, {10, 1}, {29, 1}, {30, 3}, {49, 3}, {50, 4}, {100, 4}}
	for _, c := range cases {
		if got := h.UpTo(c.at); len(got) != c.want {
			t.Errorf("UpTo(%d) = %v, want %d entries", c.at, got, c.want)
		}
	}
	if got := TermHistory(nil).UpTo(10); len(got) != 0 {
		t.Errorf("empty UpTo = %v", got)
	}
}

func TestLastTerm(t *testing.T) {
	if got := TermHistory(nil).LastTerm(); got != 0 {
		t.Errorf("empty = %d, want 0", got)
	}
	if got := (TermHistory{tl(1, 10), tl(3, 20)}).LastTerm(); got != 3 {
		t.Errorf("got %d, want 3", got)
	}
}

func TestHighestCommonPoint(t *testing.T) {
	cases := []struct {
		name   string
		prop   TermHistory
		sk     TermHistory
		skEnd  lsn.Lsn
		want   TermLsn
		wantOk bool
	}{
		{"identical", TermHistory{tl(1, 10), tl(2, 30)}, TermHistory{tl(1, 10), tl(2, 30)}, 50, tl(2, 50), true},
		{"safekeeper behind, prop moved on", TermHistory{tl(1, 10), tl(2, 30)}, TermHistory{tl(1, 10)}, 40, tl(1, 30), true},
		{"safekeeper short of prop switch", TermHistory{tl(1, 10), tl(2, 30)}, TermHistory{tl(1, 10)}, 20, tl(1, 20), true},
		{"safekeeper ahead in common term", TermHistory{tl(1, 10)}, TermHistory{tl(1, 10)}, 40, tl(1, 40), true},
		{"diverged, safekeeper switch first", TermHistory{tl(1, 10), tl(3, 40)}, TermHistory{tl(1, 10), tl(2, 30)}, 50, tl(1, 30), true},
		{"diverged, prop switch first", TermHistory{tl(1, 10), tl(3, 25)}, TermHistory{tl(1, 10), tl(2, 40)}, 50, tl(1, 25), true},
		{"no common term", TermHistory{tl(1, 10), tl(3, 20)}, TermHistory{tl(2, 10)}, 30, TermLsn{}, false},
		{"safekeeper empty", TermHistory{tl(1, 10)}, nil, 10, TermLsn{}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok, err := HighestCommonPoint(c.prop, c.sk, c.skEnd)
			if err != nil {
				t.Fatal(err)
			}
			if ok != c.wantOk || !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %v %v, want %v %v", got, ok, c.want, c.wantOk)
			}
		})
	}
}

func TestHighestCommonPointMismatch(t *testing.T) {
	cases := map[string]struct {
		prop, sk TermHistory
		skEnd    lsn.Lsn
	}{
		"same term different start": {TermHistory{tl(1, 10), tl(2, 30)}, TermHistory{tl(1, 10), tl(2, 20)}, 50},
		"history beyond wal end":    {TermHistory{tl(1, 10)}, TermHistory{tl(1, 10), tl(2, 40)}, 30},
	}
	for name, c := range cases {
		if _, _, err := HighestCommonPoint(c.prop, c.sk, c.skEnd); !errors.Is(err, ErrHistoryMismatch) {
			t.Errorf("%s: got %v, want ErrHistoryMismatch", name, err)
		}
	}
}
