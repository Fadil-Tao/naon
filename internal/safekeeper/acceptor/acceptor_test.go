package acceptor

import (
	"bytes"
	"errors"
	"io"
	"os"
	"reflect"
	"testing"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/controlfile"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/walstore"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const (
	start   = lsn.Lsn(0x100)
	segSize = 1 << 16
)

var recLen = lsn.Lsn(len(recs(nil, 1)))

func recs(t *testing.T, k int) []byte {
	var b []byte
	for i := range k {
		var err error
		b, err = walrecord.Append(b, walrecord.Commit{TxnID: uint64(i + 1)})
		if err != nil {
			t.Fatal(err)
		}
	}
	return b
}

func at(k int) lsn.Lsn { return start + lsn.Lsn(k)*recLen }

func newAcceptor(t *testing.T) (*Acceptor, string) {
	t.Helper()
	dir := t.TempDir()
	a, err := Create(dir, ids.NewTenantID(), ids.NewTimelineID(), start, segSize, walstore.WalRecordEnd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	return a, dir
}

func reopen(t *testing.T, a *Acceptor, dir string) *Acceptor {
	t.Helper()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := Open(dir, walstore.WalRecordEnd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func elect(t *testing.T, a *Acceptor, term uint64, startLsn lsn.Lsn, h protocol.TermHistory) {
	t.Helper()
	if err := a.Elected(protocol.ProposerElected{Term: term, StartLsn: startLsn, TermHistory: h}); err != nil {
		t.Fatal(err)
	}
}

func appendRecs(t *testing.T, a *Acceptor, term uint64, k int, commit lsn.Lsn) protocol.AppendResponse {
	t.Helper()
	resp, err := a.Append(protocol.AppendRequest{Term: term, BeginLsn: a.wal.WriteLsn(), CommitLsn: commit, Data: recs(t, k)})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func h(entries ...protocol.TermLsn) protocol.TermHistory { return entries }

func TestCreateOpen(t *testing.T) {
	a, dir := newAcceptor(t)
	if _, err := Create(dir, ids.NewTenantID(), ids.NewTimelineID(), start, segSize, walstore.WalRecordEnd); !errors.Is(err, ErrExists) {
		t.Fatalf("second create: got %v, want ErrExists", err)
	}
	a = reopen(t, a, dir)
	if a.Term() != 0 || a.FlushLsn() != start || a.CommitLsn() != start || len(a.TermHistory()) != 0 {
		t.Fatalf("term=%d flush=%s commit=%s history=%v", a.Term(), a.FlushLsn(), a.CommitLsn(), a.TermHistory())
	}
}

func TestGreeting(t *testing.T) {
	a, _ := newAcceptor(t)
	ten, tl := a.state.Tenant, a.state.Timeline
	if _, err := a.Vote(protocol.VoteRequest{Term: 4}); err != nil {
		t.Fatal(err)
	}
	resp, err := a.Greeting(protocol.Greeting{Tenant: ten, Timeline: tl})
	if err != nil || resp.Term != 4 {
		t.Fatalf("got %+v err=%v", resp, err)
	}
	if _, err := a.Greeting(protocol.Greeting{Tenant: ids.NewTenantID(), Timeline: tl}); !errors.Is(err, ErrWrongTimeline) {
		t.Fatalf("wrong tenant: got %v", err)
	}
	if _, err := a.Greeting(protocol.Greeting{Tenant: ten, Timeline: ids.NewTimelineID()}); !errors.Is(err, ErrWrongTimeline) {
		t.Fatalf("wrong timeline: got %v", err)
	}
}

func TestVote(t *testing.T) {
	a, dir := newAcceptor(t)
	steps := []struct {
		term     uint64
		granted  bool
		wantTerm uint64
	}{{1, true, 1}, {1, false, 1}, {0, false, 1}, {3, true, 3}, {2, false, 3}}
	for _, s := range steps {
		resp, err := a.Vote(protocol.VoteRequest{Term: s.term})
		if err != nil {
			t.Fatal(err)
		}
		if resp.Granted != s.granted || resp.Term != s.wantTerm || a.Term() != s.wantTerm {
			t.Fatalf("vote %d: got %+v term=%d", s.term, resp, a.Term())
		}
	}
	a = reopen(t, a, dir)
	if a.Term() != 3 {
		t.Fatalf("term after reopen = %d, want 3", a.Term())
	}
}

func TestVoteReportsLog(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	appendRecs(t, a, 1, 2, start)
	resp, err := a.Vote(protocol.VoteRequest{Term: 2})
	if err != nil {
		t.Fatal(err)
	}
	want := protocol.VoteResponse{Term: 2, Granted: true, FlushLsn: at(2), TimelineStartLsn: start, LocalStartLsn: start, TermHistory: h(protocol.TermLsn{Term: 1, Lsn: start})}
	if !reflect.DeepEqual(resp, want) {
		t.Fatalf("got %+v\nwant %+v", resp, want)
	}
	if a.LastLogTerm() != 1 {
		t.Fatalf("last log term = %d, want 1", a.LastLogTerm())
	}
}

func TestElectedAdoptsHigherTerm(t *testing.T) {
	a, dir := newAcceptor(t)
	hist := h(protocol.TermLsn{Term: 2, Lsn: start})
	elect(t, a, 2, start, hist)
	a = reopen(t, a, dir)
	if a.Term() != 2 || !reflect.DeepEqual(a.TermHistory(), hist) {
		t.Fatalf("term=%d history=%v", a.Term(), a.TermHistory())
	}
}

func TestElectedIgnoresLowerTerm(t *testing.T) {
	a, _ := newAcceptor(t)
	if _, err := a.Vote(protocol.VoteRequest{Term: 3}); err != nil {
		t.Fatal(err)
	}
	elect(t, a, 2, start, h(protocol.TermLsn{Term: 2, Lsn: start}))
	if a.Term() != 3 || len(a.TermHistory()) != 0 {
		t.Fatalf("term=%d history=%v", a.Term(), a.TermHistory())
	}
}

func TestElectedBadHistory(t *testing.T) {
	cases := map[string]protocol.ProposerElected{
		"empty":           {Term: 1, StartLsn: start},
		"empty term zero": {Term: 0, StartLsn: start},
		"last term wrong": {Term: 2, StartLsn: start, TermHistory: h(protocol.TermLsn{Term: 1, Lsn: start})},
	}
	for name, m := range cases {
		a, _ := newAcceptor(t)
		if err := a.Elected(m); !errors.Is(err, ErrBadHistory) {
			t.Errorf("%s: got %v, want ErrBadHistory", name, err)
		}
	}
}

func TestElectedValidatesBeforeTruncate(t *testing.T) {
	a, dir := newAcceptor(t)
	h1 := h(protocol.TermLsn{Term: 1, Lsn: start})
	elect(t, a, 1, start, h1)
	appendRecs(t, a, 1, 3, start)
	bad := h(protocol.TermLsn{Term: 1, Lsn: start}, protocol.TermLsn{Term: 2, Lsn: at(2)}, protocol.TermLsn{Term: 3, Lsn: at(1)})
	err := a.Elected(protocol.ProposerElected{Term: 3, StartLsn: at(2), TermHistory: bad})
	if !errors.Is(err, ErrBadHistory) || !errors.Is(err, controlfile.ErrInvalid) {
		t.Fatalf("got %v, want ErrBadHistory wrapping ErrInvalid", err)
	}
	a = reopen(t, a, dir)
	if a.FlushLsn() != at(3) || !reflect.DeepEqual(a.TermHistory(), h1) {
		t.Fatalf("flush=%s history=%v", a.FlushLsn(), a.TermHistory())
	}
}

func TestElectedStartMismatch(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	appendRecs(t, a, 1, 3, start)
	h2 := h(protocol.TermLsn{Term: 1, Lsn: start}, protocol.TermLsn{Term: 2, Lsn: at(3)})
	err := a.Elected(protocol.ProposerElected{Term: 2, StartLsn: at(1), TermHistory: h2})
	if !errors.Is(err, ErrStartMismatch) {
		t.Fatalf("got %v, want ErrStartMismatch", err)
	}
	if a.FlushLsn() != at(3) {
		t.Fatalf("flush = %s, want %s", a.FlushLsn(), at(3))
	}
}

func TestElectedHistoryMismatch(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	appendRecs(t, a, 1, 1, start)
	h2 := h(protocol.TermLsn{Term: 1, Lsn: at(1)}, protocol.TermLsn{Term: 2, Lsn: at(1)})
	if err := a.Elected(protocol.ProposerElected{Term: 2, StartLsn: at(1), TermHistory: h2}); !errors.Is(err, protocol.ErrHistoryMismatch) {
		t.Fatalf("got %v, want ErrHistoryMismatch", err)
	}
}

func TestElectedRefusesTruncateCommitted(t *testing.T) {
	a, dir := newAcceptor(t)
	h1 := h(protocol.TermLsn{Term: 1, Lsn: start})
	elect(t, a, 1, start, h1)
	appendRecs(t, a, 1, 3, at(3))
	h2 := h(protocol.TermLsn{Term: 1, Lsn: start}, protocol.TermLsn{Term: 2, Lsn: at(1)})
	err := a.Elected(protocol.ProposerElected{Term: 2, StartLsn: at(1), TermHistory: h2})
	if !errors.Is(err, ErrTruncateCommitted) {
		t.Fatalf("got %v, want ErrTruncateCommitted", err)
	}
	a = reopen(t, a, dir)
	if a.FlushLsn() != at(3) || !reflect.DeepEqual(a.TermHistory(), h1) {
		t.Fatalf("flush=%s history=%v", a.FlushLsn(), a.TermHistory())
	}
}

func TestElectedNoCommonTerm(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	appendRecs(t, a, 1, 2, start)
	h2 := h(protocol.TermLsn{Term: 2, Lsn: start})
	elect(t, a, 2, start, h2)
	if a.FlushLsn() != start || !reflect.DeepEqual(a.TermHistory(), h2) {
		t.Fatalf("flush=%s history=%v", a.FlushLsn(), a.TermHistory())
	}
}

func TestElectedSameTermAgain(t *testing.T) {
	a, _ := newAcceptor(t)
	h1 := h(protocol.TermLsn{Term: 1, Lsn: start})
	elect(t, a, 1, start, h1)
	appendRecs(t, a, 1, 2, start)
	elect(t, a, 1, at(2), h1)
	if a.FlushLsn() != at(2) {
		t.Fatalf("flush = %s, want %s", a.FlushLsn(), at(2))
	}
}

func TestAppendRules(t *testing.T) {
	a, _ := newAcceptor(t)
	m := protocol.AppendRequest{Term: 1, BeginLsn: start, CommitLsn: start, Data: recs(t, 1)}
	if _, err := a.Vote(protocol.VoteRequest{Term: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(m); !errors.Is(err, ErrNotElected) {
		t.Fatalf("voted only: got %v, want ErrNotElected", err)
	}
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	if _, err := a.Append(protocol.AppendRequest{Term: 2, BeginLsn: start, Data: recs(t, 1)}); !errors.Is(err, ErrNotElected) {
		t.Fatalf("higher term: got %v, want ErrNotElected", err)
	}
	if _, err := a.Append(protocol.AppendRequest{Term: 1, BeginLsn: at(1), Data: recs(t, 1)}); !errors.Is(err, walstore.ErrGap) {
		t.Fatalf("gap: got %v, want ErrGap", err)
	}
	resp, err := a.Append(m)
	if err != nil {
		t.Fatal(err)
	}
	if want := (protocol.AppendResponse{Term: 1, FlushLsn: at(1), CommitLsn: start}); resp != want {
		t.Fatalf("got %+v, want %+v", resp, want)
	}
}

func TestAppendAfterNewVoteNeedsElected(t *testing.T) {
	a, dir := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	if _, err := a.Vote(protocol.VoteRequest{Term: 2}); err != nil {
		t.Fatal(err)
	}
	a = reopen(t, a, dir)
	_, err := a.Append(protocol.AppendRequest{Term: 2, BeginLsn: start, Data: recs(t, 1)})
	if !errors.Is(err, ErrNotElected) {
		t.Fatalf("got %v, want ErrNotElected", err)
	}
}

func TestAppendStaleTerm(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	appendRecs(t, a, 1, 1, start)
	if _, err := a.Vote(protocol.VoteRequest{Term: 2}); err != nil {
		t.Fatal(err)
	}
	resp, err := a.Append(protocol.AppendRequest{Term: 1, BeginLsn: at(1), CommitLsn: at(1), Data: recs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	if want := (protocol.AppendResponse{Term: 2, FlushLsn: at(1), CommitLsn: start}); resp != want {
		t.Fatalf("got %+v, want %+v", resp, want)
	}
}

func TestCommitFormula(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	if got := appendRecs(t, a, 1, 2, at(5)).CommitLsn; got != at(2) {
		t.Fatalf("capped by flush: got %s, want %s", got, at(2))
	}
	if got := appendRecs(t, a, 1, 0, at(1)).CommitLsn; got != at(2) {
		t.Fatalf("monotonic: got %s, want %s", got, at(2))
	}
	if got := appendRecs(t, a, 1, 2, at(3)).CommitLsn; got != at(3) {
		t.Fatalf("advance: got %s, want %s", got, at(3))
	}
}

func TestCheckpoint(t *testing.T) {
	a, dir := newAcceptor(t)
	hist := h(protocol.TermLsn{Term: 1, Lsn: start})
	elect(t, a, 1, start, hist)
	appendRecs(t, a, 1, 3, at(2))
	st, err := controlfile.Load(dir)
	if err != nil || st.CommitLsn != start {
		t.Fatalf("before checkpoint: commit=%s err=%v", st.CommitLsn, err)
	}
	if err := a.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	st, err = controlfile.Load(dir)
	if err != nil || st.CommitLsn != at(2) {
		t.Fatalf("after checkpoint: commit=%s err=%v", st.CommitLsn, err)
	}
	appendRecs(t, a, 1, 0, at(3))
	a = reopen(t, a, dir)
	if a.Term() != 1 || a.FlushLsn() != at(3) || a.CommitLsn() != at(3) || !reflect.DeepEqual(a.TermHistory(), hist) {
		t.Fatalf("term=%d flush=%s commit=%s history=%v", a.Term(), a.FlushLsn(), a.CommitLsn(), a.TermHistory())
	}
}

func TestHistoryBeyondFlushHidden(t *testing.T) {
	a, dir := newAcceptor(t)
	h1 := h(protocol.TermLsn{Term: 1, Lsn: start})
	elect(t, a, 1, start, h1)
	appendRecs(t, a, 1, 1, start)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := controlfile.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.Term = 2
	st.TermHistory = append(st.TermHistory, protocol.TermLsn{Term: 2, Lsn: at(3)})
	if err := controlfile.Save(dir, &st); err != nil {
		t.Fatal(err)
	}
	a, err = Open(dir, walstore.WalRecordEnd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	if !reflect.DeepEqual(a.TermHistory(), h1) || a.LastLogTerm() != 1 {
		t.Fatalf("history=%v last=%d", a.TermHistory(), a.LastLogTerm())
	}
}

func TestRead(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	appendRecs(t, a, 1, 2, start)
	buf := make([]byte, at(2)-start)
	if n, err := a.Read(start, buf); err != nil || n != len(buf) || !bytes.Equal(buf, recs(t, 2)) {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if _, err := a.Read(at(2), buf); !errors.Is(err, io.EOF) {
		t.Fatalf("read at flush: got %v, want io.EOF", err)
	}
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestCommitChanged(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	ch := a.CommitChanged()
	appendRecs(t, a, 1, 2, start)
	if closed(ch) {
		t.Fatal("closed without commit advance")
	}
	appendRecs(t, a, 1, 0, at(1))
	if !closed(ch) {
		t.Fatal("not closed on commit advance")
	}
	ch = a.CommitChanged()
	if closed(ch) {
		t.Fatal("new channel already closed")
	}
	appendRecs(t, a, 1, 0, at(1))
	appendRecs(t, a, 1, 0, start)
	if closed(ch) {
		t.Fatal("closed without commit advance")
	}
	appendRecs(t, a, 1, 0, at(2))
	if !closed(ch) || a.CommitLsn() != at(2) {
		t.Fatalf("closed=%v commit=%s", closed(ch), a.CommitLsn())
	}
}

func TestRemoteConsistentLsn(t *testing.T) {
	a, dir := newAcceptor(t)
	if a.RemoteConsistentLsn() != start {
		t.Fatalf("initial %s, want %s", a.RemoteConsistentLsn(), start)
	}
	a.SetRemoteConsistentLsn(at(2))
	a.SetRemoteConsistentLsn(at(1))
	if a.RemoteConsistentLsn() != at(2) {
		t.Fatalf("monotonic: got %s, want %s", a.RemoteConsistentLsn(), at(2))
	}
	st, err := controlfile.Load(dir)
	if err != nil || st.RemoteConsistentLsn != start {
		t.Fatalf("before checkpoint: remote=%s err=%v", st.RemoteConsistentLsn, err)
	}
	if err := a.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	st, err = controlfile.Load(dir)
	if err != nil || st.RemoteConsistentLsn != at(2) || st.CommitLsn != start {
		t.Fatalf("after checkpoint: remote=%s commit=%s err=%v", st.RemoteConsistentLsn, st.CommitLsn, err)
	}
	a.SetRemoteConsistentLsn(at(3))
	a = reopen(t, a, dir)
	if a.RemoteConsistentLsn() != at(3) {
		t.Fatalf("after reopen: got %s, want %s", a.RemoteConsistentLsn(), at(3))
	}
}

func segments(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if _, err := lsn.ParseFileName(e.Name()); err == nil {
			n++
		}
	}
	return n
}

func filled(t *testing.T, commit lsn.Lsn) (*Acceptor, string) {
	t.Helper()
	a, dir := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	appendRecs(t, a, 1, 7000, commit)
	return a, dir
}

func TestTrim(t *testing.T) {
	a, dir := filled(t, at(7000))
	if segments(t, dir) != 4 {
		t.Fatalf("segments %d, want 4", segments(t, dir))
	}
	if err := a.Trim(); err != nil || a.LocalStartLsn() != start || segments(t, dir) != 4 {
		t.Fatalf("remote at start: local=%s segments=%d err=%v", a.LocalStartLsn(), segments(t, dir), err)
	}
	a.SetRemoteConsistentLsn(at(5000))
	if err := a.Trim(); err != nil {
		t.Fatal(err)
	}
	if a.LocalStartLsn() != 0x20000 || segments(t, dir) != 2 {
		t.Fatalf("local=%s segments=%d, want 0/20000 and 2", a.LocalStartLsn(), segments(t, dir))
	}
	if _, err := a.Read(start, make([]byte, 8)); !errors.Is(err, walstore.ErrOutOfRange) {
		t.Fatalf("read trimmed: %v", err)
	}
	if _, err := a.Read(0x20000, make([]byte, 8)); err != nil {
		t.Fatalf("read kept: %v", err)
	}
	v, err := a.Vote(protocol.VoteRequest{Term: 2})
	if err != nil || v.LocalStartLsn != 0x20000 {
		t.Fatalf("vote local start %s, err %v", v.LocalStartLsn, err)
	}
}

func TestTrimBoundedByCommit(t *testing.T) {
	a, dir := filled(t, at(1000))
	a.SetRemoteConsistentLsn(at(7000))
	if err := a.Trim(); err != nil || a.LocalStartLsn() != start || segments(t, dir) != 4 {
		t.Fatalf("commit %s: local=%s segments=%d err=%v", a.CommitLsn(), a.LocalStartLsn(), segments(t, dir), err)
	}
	appendRecs(t, a, 1, 0, at(5000))
	if err := a.Trim(); err != nil || a.LocalStartLsn() != 0x20000 {
		t.Fatalf("local=%s err=%v, want 0/20000", a.LocalStartLsn(), err)
	}
}

func TestTrimPersists(t *testing.T) {
	a, dir := filled(t, at(7000))
	a.SetRemoteConsistentLsn(at(5000))
	if err := a.Trim(); err != nil {
		t.Fatal(err)
	}
	st, err := controlfile.Load(dir)
	if err != nil || st.LocalStartLsn != 0x20000 || st.CommitLsn != at(7000) || st.RemoteConsistentLsn != at(5000) {
		t.Fatalf("saved local=%s commit=%s remote=%s err=%v", st.LocalStartLsn, st.CommitLsn, st.RemoteConsistentLsn, err)
	}
	a = reopen(t, a, dir)
	if a.LocalStartLsn() != 0x20000 || a.CommitLsn() != at(7000) || a.FlushLsn() != at(7000) {
		t.Fatalf("reopen local=%s commit=%s flush=%s", a.LocalStartLsn(), a.CommitLsn(), a.FlushLsn())
	}
}

func TestTrimCrashBeforeRemove(t *testing.T) {
	a, dir := filled(t, at(7000))
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := controlfile.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.LocalStartLsn = 0x20000
	if err := controlfile.Save(dir, &st); err != nil {
		t.Fatal(err)
	}
	b, err := Open(dir, walstore.WalRecordEnd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	if b.LocalStartLsn() != 0x20000 || b.FlushLsn() != at(7000) || segments(t, dir) != 2 {
		t.Fatalf("local=%s flush=%s segments=%d", b.LocalStartLsn(), b.FlushLsn(), segments(t, dir))
	}
}
