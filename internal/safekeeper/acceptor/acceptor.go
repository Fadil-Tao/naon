package acceptor

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/iox"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/controlfile"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/walstore"
)

var (
	ErrExists            = errors.New("acceptor: timeline already exists")
	ErrWrongTimeline     = errors.New("acceptor: wrong tenant or timeline")
	ErrNotElected        = errors.New("acceptor: append before ProposerElected for this term")
	ErrBadHistory        = errors.New("acceptor: bad proposer term history")
	ErrStartMismatch     = errors.New("acceptor: start LSN does not match common point")
	ErrTruncateCommitted = errors.New("acceptor: refusing to truncate committed WAL")
)

type Acceptor struct {
	dir     string
	state   controlfile.State
	wal     *walstore.Store
	commit  lsn.Lsn
	remote  lsn.Lsn
	changed chan struct{}
}

func Create(dir string, tenant ids.TenantID, timeline ids.TimelineID, start lsn.Lsn, segSize uint64, findEnd walstore.FindEnd) (*Acceptor, error) {
	if _, err := controlfile.Load(dir); err == nil {
		return nil, fmt.Errorf("%w: %s", ErrExists, dir)
	} else if !errors.Is(err, controlfile.ErrNotFound) {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("acceptor: %w", err)
	}
	st := controlfile.State{
		Tenant:              tenant,
		Timeline:            timeline,
		SegmentSize:         segSize,
		TimelineStartLsn:    start,
		LocalStartLsn:       start,
		CommitLsn:           start,
		RemoteConsistentLsn: start,
	}
	if err := controlfile.Save(dir, &st); err != nil {
		return nil, err
	}
	return Open(dir, findEnd)
}

func Open(dir string, findEnd walstore.FindEnd) (*Acceptor, error) {
	if _, err := iox.CleanupTemp(dir); err != nil {
		return nil, err
	}
	st, err := controlfile.Load(dir)
	if err != nil {
		return nil, err
	}
	wal, err := walstore.Open(dir, st.SegmentSize, st.LocalStartLsn, st.CommitLsn, findEnd)
	if err != nil {
		return nil, err
	}
	return &Acceptor{
		dir:     dir,
		state:   st,
		wal:     wal,
		commit:  st.CommitLsn,
		remote:  st.RemoteConsistentLsn,
		changed: make(chan struct{}),
	}, nil
}

func (a *Acceptor) Term() uint64       { return a.state.Term }
func (a *Acceptor) FlushLsn() lsn.Lsn  { return a.wal.FlushLsn() }
func (a *Acceptor) CommitLsn() lsn.Lsn { return a.commit }

func (a *Acceptor) RemoteConsistentLsn() lsn.Lsn { return a.remote }

func (a *Acceptor) LocalStartLsn() lsn.Lsn { return a.wal.Start() }

func (a *Acceptor) TimelineStartLsn() lsn.Lsn { return a.state.TimelineStartLsn }

func (a *Acceptor) CommitChanged() <-chan struct{} { return a.changed }

func (a *Acceptor) SetRemoteConsistentLsn(l lsn.Lsn) { a.remote = max(a.remote, l) }

func (a *Acceptor) TermHistory() protocol.TermHistory {
	return slices.Clone(protocol.TermHistory(a.state.TermHistory).UpTo(a.wal.FlushLsn()))
}

func (a *Acceptor) LastLogTerm() uint64 { return a.TermHistory().LastTerm() }

func (a *Acceptor) Read(at lsn.Lsn, p []byte) (int, error) { return a.wal.Read(at, p) }

func (a *Acceptor) Greeting(m protocol.Greeting) (protocol.GreetingResponse, error) {
	if m.Tenant != a.state.Tenant || m.Timeline != a.state.Timeline {
		return protocol.GreetingResponse{}, fmt.Errorf("%w: got %s/%s", ErrWrongTimeline, m.Tenant, m.Timeline)
	}
	return protocol.GreetingResponse{Term: a.state.Term}, nil
}

func (a *Acceptor) Vote(m protocol.VoteRequest) (protocol.VoteResponse, error) {
	if err := a.wal.Sync(); err != nil {
		return protocol.VoteResponse{}, err
	}
	resp := protocol.VoteResponse{
		Term:             a.state.Term,
		FlushLsn:         a.wal.FlushLsn(),
		TimelineStartLsn: a.state.TimelineStartLsn,
		LocalStartLsn:    a.wal.Start(),
		TermHistory:      a.TermHistory(),
	}
	if m.Term > a.state.Term {
		if err := a.setTerm(m.Term); err != nil {
			return protocol.VoteResponse{}, err
		}
		resp.Term, resp.Granted = m.Term, true
	}
	return resp, nil
}

func (a *Acceptor) Elected(m protocol.ProposerElected) error {
	if m.Term > a.state.Term {
		if err := a.setTerm(m.Term); err != nil {
			return err
		}
	}
	if m.Term < a.state.Term {
		return nil
	}
	if len(m.TermHistory) == 0 || m.TermHistory.LastTerm() != m.Term {
		return fmt.Errorf("%w: last term %d, want %d", ErrBadHistory, m.TermHistory.LastTerm(), m.Term)
	}
	lcp, ok, err := protocol.HighestCommonPoint(m.TermHistory, a.TermHistory(), a.wal.FlushLsn())
	if err != nil {
		return err
	}
	if !ok {
		lcp = m.TermHistory[0]
	}
	if lcp.Lsn != m.StartLsn {
		return fmt.Errorf("%w: common point %s, start %s", ErrStartMismatch, lcp.Lsn, m.StartLsn)
	}
	if m.StartLsn < a.commit {
		return fmt.Errorf("%w: start %s, commit %s", ErrTruncateCommitted, m.StartLsn, a.commit)
	}
	st := a.state
	st.TermHistory = slices.Clone(m.TermHistory)
	st.CommitLsn = a.commit
	if err := st.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrBadHistory, err)
	}
	if err := a.wal.Truncate(m.StartLsn); err != nil {
		return err
	}
	return a.save(st)
}

func (a *Acceptor) Append(m protocol.AppendRequest) (protocol.AppendResponse, error) {
	if m.Term < a.state.Term {
		return a.appendResponse(), nil
	}
	if m.Term > a.state.Term || protocol.TermHistory(a.state.TermHistory).LastTerm() != a.state.Term {
		return protocol.AppendResponse{}, fmt.Errorf("%w: term %d", ErrNotElected, m.Term)
	}
	if m.BeginLsn != a.wal.WriteLsn() {
		return protocol.AppendResponse{}, fmt.Errorf("%w: begin %s, end %s", walstore.ErrGap, m.BeginLsn, a.wal.WriteLsn())
	}
	if len(m.Data) > 0 {
		if err := a.wal.Write(m.BeginLsn, m.Data); err != nil {
			return protocol.AppendResponse{}, err
		}
		start := time.Now()
		if err := a.wal.Sync(); err != nil {
			return protocol.AppendResponse{}, err
		}
		fsyncSeconds.Observe(time.Since(start).Seconds())
		appendedBytes.Add(float64(len(m.Data)))
	}
	if c := min(m.CommitLsn, a.wal.FlushLsn()); c > a.commit {
		a.commit = c
		close(a.changed)
		a.changed = make(chan struct{})
	}
	return a.appendResponse(), nil
}

func (a *Acceptor) Checkpoint() error {
	if a.commit == a.state.CommitLsn && a.remote == a.state.RemoteConsistentLsn {
		return nil
	}
	st := a.state
	st.CommitLsn, st.RemoteConsistentLsn = a.commit, a.remote
	return a.save(st)
}

func (a *Acceptor) Trim() error {
	floor := a.wal.SegmentFloor(min(a.remote, a.commit, a.wal.FlushLsn()))
	if floor <= a.wal.Start() {
		return nil
	}
	st := a.state
	st.LocalStartLsn, st.CommitLsn, st.RemoteConsistentLsn = floor, a.commit, a.remote
	if err := a.save(st); err != nil {
		return err
	}
	return a.wal.RemoveBefore(floor)
}

func (a *Acceptor) Close() error {
	err := a.Checkpoint()
	return errors.Join(err, a.wal.Close())
}

func (a *Acceptor) appendResponse() protocol.AppendResponse {
	return protocol.AppendResponse{Term: a.state.Term, FlushLsn: a.wal.FlushLsn(), CommitLsn: a.commit}
}

func (a *Acceptor) setTerm(term uint64) error {
	st := a.state
	st.Term = term
	return a.save(st)
}

func (a *Acceptor) save(st controlfile.State) error {
	if err := controlfile.Save(a.dir, &st); err != nil {
		return err
	}
	a.state = st
	return nil
}
