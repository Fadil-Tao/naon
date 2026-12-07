package waldecode

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

var ErrNoHistory = errors.New("waldecode: no commit at or before that time")

type CommitPoint struct {
	Lsn  lsn.Lsn
	Time time.Time
}

// commitAt returns the last commit at or before LSN at.
func commitAt(ctx context.Context, t *timeline.Timeline, at lsn.Lsn) (CommitPoint, bool, error) {
	v, err := t.Get(ctx, CommitTimeKey, at)
	if errors.Is(err, timeline.ErrNotFound) {
		return CommitPoint{}, false, nil
	}
	if err != nil {
		return CommitPoint{}, false, err
	}
	if len(v) != 16 {
		return CommitPoint{}, false, fmt.Errorf("waldecode: commit time value is %d bytes", len(v))
	}
	return CommitPoint{
		Time: time.Unix(0, int64(binary.BigEndian.Uint64(v))),
		Lsn:  lsn.Lsn(binary.BigEndian.Uint64(v[8:])),
	}, true, nil
}

// Oldest returns the oldest commit whose state is still readable: the one in
// effect at the GC cutoff (a branch starts with its cutoff at its branch
// point), or the first commit after it.
func Oldest(ctx context.Context, t *timeline.Timeline) (CommitPoint, bool, error) {
	lo, hi := t.LatestGCCutoffLsn(), t.LastRecordLsn()
	if p, ok, err := commitAt(ctx, t, lo); err != nil || ok {
		return p, ok, err
	}
	last, ok, err := commitAt(ctx, t, hi)
	if err != nil || !ok {
		return CommitPoint{}, false, err
	}
	// commitAt(lo) is missing, commitAt(hi) is present.
	for hi-lo > lsn.Lsn(walrecord.Align) {
		mid := (lo + (hi-lo)/2) &^ lsn.Lsn(walrecord.Align-1)
		if mid <= lo {
			mid = lo + lsn.Lsn(walrecord.Align)
		}
		p, ok, err := commitAt(ctx, t, mid)
		if err != nil {
			return CommitPoint{}, false, err
		}
		if ok {
			hi, last = mid, p
		} else {
			lo = mid
		}
	}
	return last, true, nil
}

// Latest returns the newest commit.
func Latest(ctx context.Context, t *timeline.Timeline) (CommitPoint, bool, error) {
	return commitAt(ctx, t, t.LastRecordLsn())
}

// LsnByTime returns the last commit at or before ts that is still readable.
// Commit times rise with LSN, so a binary search over LSN finds it with
// about 40 reads of one key.
func LsnByTime(ctx context.Context, t *timeline.Timeline, ts time.Time) (CommitPoint, error) {
	lo, hi := t.LatestGCCutoffLsn(), t.LastRecordLsn()
	last, ok, err := commitAt(ctx, t, hi)
	if err != nil {
		return CommitPoint{}, err
	}
	if !ok {
		return CommitPoint{}, ErrNoHistory
	}
	if !last.Time.After(ts) {
		return last, nil
	}
	best, found, err := commitAt(ctx, t, lo)
	if err != nil {
		return CommitPoint{}, err
	}
	if found && best.Time.After(ts) {
		return CommitPoint{}, fmt.Errorf("%w: oldest kept commit is at %s", ErrNoHistory, best.Time.UTC().Format(time.RFC3339))
	}
	// commitAt(lo) is missing or at or before ts; commitAt(hi) is after ts.
	for hi-lo > lsn.Lsn(walrecord.Align) {
		mid := (lo + (hi-lo)/2) &^ lsn.Lsn(walrecord.Align-1)
		if mid <= lo {
			mid = lo + lsn.Lsn(walrecord.Align)
		}
		p, ok, err := commitAt(ctx, t, mid)
		if err != nil {
			return CommitPoint{}, err
		}
		if ok && p.Time.After(ts) {
			hi = mid
			continue
		}
		lo = mid
		if ok {
			best, found = p, true
		}
	}
	if !found {
		if oldest, ok, err := Oldest(ctx, t); err == nil && ok {
			return CommitPoint{}, fmt.Errorf("%w: oldest kept commit is at %s", ErrNoHistory, oldest.Time.UTC().Format(time.RFC3339))
		}
		return CommitPoint{}, ErrNoHistory
	}
	return best, nil
}

// RetentionLsn is the timeline's RetentionLsn dependency: the last commit at
// or before ts, or ok=false when no kept commit is that old.
func RetentionLsn(ctx context.Context, t *timeline.Timeline, ts time.Time) (lsn.Lsn, bool, error) {
	p, err := LsnByTime(ctx, t, ts)
	if errors.Is(err, ErrNoHistory) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return p.Lsn, true, nil
}
