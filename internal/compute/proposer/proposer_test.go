package proposer

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/acceptor"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/walstore"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const start = lsn.Lsn(0x100)

var (
	errDown   = errors.New("down")
	recLen    = lsn.Lsn(len(rec(nil, 1)))
	tenant    = ids.NewTenantID()
	timeline  = ids.NewTimelineID()
	firstTerm = protocol.TermLsn{Term: 1, Lsn: start}
)

type node struct {
	*acceptor.Acceptor
	down       bool
	stall      bool
	appends    int
	voteErr    error
	readLimit  int
	readErr    error
	electedErr error
	beforeVote func()
}

func (n *node) Greeting(m protocol.Greeting) (protocol.GreetingResponse, error) {
	if n.down {
		return protocol.GreetingResponse{}, errDown
	}
	return n.Acceptor.Greeting(m)
}

func (n *node) Vote(m protocol.VoteRequest) (protocol.VoteResponse, error) {
	if n.down {
		return protocol.VoteResponse{}, errDown
	}
	if n.voteErr != nil {
		return protocol.VoteResponse{}, n.voteErr
	}
	if n.beforeVote != nil {
		n.beforeVote()
	}
	return n.Acceptor.Vote(m)
}

func (n *node) Elected(m protocol.ProposerElected) error {
	if n.down {
		return errDown
	}
	if n.electedErr != nil {
		return n.electedErr
	}
	return n.Acceptor.Elected(m)
}

func (n *node) Append(m protocol.AppendRequest) (protocol.AppendResponse, error) {
	if n.down {
		return protocol.AppendResponse{}, errDown
	}
	n.appends++
	if n.stall {
		return protocol.AppendResponse{Term: n.Term(), FlushLsn: n.FlushLsn(), CommitLsn: n.CommitLsn()}, nil
	}
	return n.Acceptor.Append(m)
}

func (n *node) Read(at lsn.Lsn, p []byte) (int, error) {
	if n.down {
		return 0, errDown
	}
	if n.readErr != nil {
		return 0, n.readErr
	}
	if n.readLimit > 0 && len(p) > n.readLimit {
		p = p[:n.readLimit]
	}
	return n.Acceptor.Read(at, p)
}

func rec(t *testing.T, id int) []byte {
	b, err := walrecord.Append(nil, walrecord.Commit{TxnID: uint64(id)})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func at(k int) lsn.Lsn { return start + lsn.Lsn(k)*recLen }

func cluster(t *testing.T) ([]*node, []Safekeeper) {
	t.Helper()
	var nodes []*node
	var sks []Safekeeper
	for range 3 {
		a, err := acceptor.Create(t.TempDir(), tenant, timeline, start, 1<<16, walstore.WalRecordEnd)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { a.Close() })
		n := &node{Acceptor: a}
		nodes = append(nodes, n)
		sks = append(sks, n)
	}
	return nodes, sks
}

func elected(t *testing.T, sks []Safekeeper) *Proposer {
	t.Helper()
	p := New(tenant, timeline, sks)
	if err := p.Elect(); err != nil {
		t.Fatal(err)
	}
	return p
}

func write(t *testing.T, p *Proposer, id int) lsn.Lsn {
	t.Helper()
	end, err := p.Write(rec(t, id))
	if err != nil {
		t.Fatal(err)
	}
	return end
}

func wal(t *testing.T, n *node, to lsn.Lsn) []byte {
	t.Helper()
	buf := make([]byte, to-start)
	if got, err := n.Acceptor.Read(start, buf); err != nil || got != len(buf) {
		t.Fatalf("read: n=%d err=%v", got, err)
	}
	return buf
}

func mustAppend(t *testing.T, a *acceptor.Acceptor, term uint64, ids ...int) {
	t.Helper()
	for _, id := range ids {
		r := rec(t, id)
		end := a.FlushLsn()
		if _, err := a.Append(protocol.AppendRequest{Term: term, BeginLsn: end, CommitLsn: start, Data: r}); err != nil {
			t.Fatal(err)
		}
	}
}

func mustElect(t *testing.T, a *acceptor.Acceptor, term uint64, startLsn lsn.Lsn, h protocol.TermHistory) {
	t.Helper()
	if _, err := a.Vote(protocol.VoteRequest{Term: term}); err != nil {
		t.Fatal(err)
	}
	if err := a.Elected(protocol.ProposerElected{Term: term, StartLsn: startLsn, TermHistory: h}); err != nil {
		t.Fatal(err)
	}
}

func TestElectFresh(t *testing.T) {
	nodes, sks := cluster(t)
	p := elected(t, sks)
	want := protocol.TermHistory{firstTerm}
	if p.Term() != 1 || p.CommitLsn() != start || p.EndLsn() != start || !reflect.DeepEqual(p.TermHistory(), want) {
		t.Fatalf("term=%d commit=%s end=%s history=%v", p.Term(), p.CommitLsn(), p.EndLsn(), p.TermHistory())
	}
	for i, n := range nodes {
		if n.Term() != 1 || !reflect.DeepEqual(n.TermHistory(), want) {
			t.Fatalf("node %d: term=%d history=%v", i, n.Term(), n.TermHistory())
		}
	}
}

func TestWriteCommitsAndPropagates(t *testing.T) {
	nodes, sks := cluster(t)
	p := elected(t, sks)
	write(t, p, 1)
	if end := write(t, p, 2); end != at(2) {
		t.Fatalf("end = %s, want %s", end, at(2))
	}
	if p.CommitLsn() != at(2) {
		t.Fatalf("commit = %s, want %s", p.CommitLsn(), at(2))
	}
	for i, n := range nodes {
		if n.FlushLsn() != at(2) || n.CommitLsn() != at(2) {
			t.Fatalf("node %d: flush=%s commit=%s", i, n.FlushLsn(), n.CommitLsn())
		}
	}
	if len(p.buf) != 0 || p.bufStart != at(2) {
		t.Fatalf("buffer not trimmed: start=%s len=%d", p.bufStart, len(p.buf))
	}
}

func TestWriteBeforeElect(t *testing.T) {
	_, sks := cluster(t)
	if _, err := New(tenant, timeline, sks).Write(rec(t, 1)); !errors.Is(err, ErrNotElected) {
		t.Fatalf("got %v, want ErrNotElected", err)
	}
}

func TestElectNeedsQuorum(t *testing.T) {
	nodes, sks := cluster(t)
	nodes[1].down, nodes[2].down = true, true
	p := New(tenant, timeline, sks)
	if err := p.Elect(); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("got %v, want ErrNoQuorum", err)
	}
	if nodes[0].Term() != 0 {
		t.Fatalf("minority voted: term %d", nodes[0].Term())
	}
	if _, err := p.Write(rec(t, 1)); !errors.Is(err, ErrNotElected) {
		t.Fatalf("write: got %v, want ErrNotElected", err)
	}
}

func TestElectAndWriteWithOneDown(t *testing.T) {
	nodes, sks := cluster(t)
	nodes[2].down = true
	p := elected(t, sks)
	write(t, p, 1)
	if p.CommitLsn() != at(1) || nodes[0].CommitLsn() != at(1) || nodes[2].FlushLsn() != start {
		t.Fatalf("commit=%s node0 commit=%s node2 flush=%s", p.CommitLsn(), nodes[0].CommitLsn(), nodes[2].FlushLsn())
	}
}

func TestElectedRefusedByQuorum(t *testing.T) {
	nodes, sks := cluster(t)
	nodes[1].electedErr = errDown
	nodes[2].electedErr = errDown
	if err := New(tenant, timeline, sks).Elect(); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("got %v, want ErrNoQuorum", err)
	}
	if nodes[0].appends != 0 {
		t.Fatalf("appended without quorum: %d", nodes[0].appends)
	}
}

func TestVotesMissingQuorum(t *testing.T) {
	nodes, sks := cluster(t)
	nodes[1].voteErr = errDown
	nodes[2].voteErr = errDown
	if err := New(tenant, timeline, sks).Elect(); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("got %v, want ErrNoQuorum", err)
	}
	if len(nodes[0].TermHistory()) != 0 {
		t.Fatalf("elected sent without quorum: %v", nodes[0].TermHistory())
	}
}

func TestCommitNeedsQuorumFlush(t *testing.T) {
	nodes, sks := cluster(t)
	p := elected(t, sks)
	nodes[1].stall, nodes[2].stall = true, true
	write(t, p, 1)
	if p.CommitLsn() != start || nodes[0].FlushLsn() != at(1) {
		t.Fatalf("commit=%s node0 flush=%s", p.CommitLsn(), nodes[0].FlushLsn())
	}
	nodes[1].stall = false
	write(t, p, 2)
	if p.CommitLsn() != at(2) || nodes[2].FlushLsn() != start {
		t.Fatalf("commit=%s node2 flush=%s", p.CommitLsn(), nodes[2].FlushLsn())
	}
	nodes[2].stall = false
	write(t, p, 3)
	if nodes[2].FlushLsn() != at(3) || !bytes.Equal(wal(t, nodes[2], at(3)), wal(t, nodes[0], at(3))) {
		t.Fatalf("stalled node not caught up: flush=%s", nodes[2].FlushLsn())
	}
}

func TestWriteLosesQuorum(t *testing.T) {
	nodes, sks := cluster(t)
	p := elected(t, sks)
	write(t, p, 1)
	nodes[1].down, nodes[2].down = true, true
	if _, err := p.Write(rec(t, 2)); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("got %v, want ErrNoQuorum", err)
	}
	if p.CommitLsn() != at(1) {
		t.Fatalf("commit = %s, want %s", p.CommitLsn(), at(1))
	}
	nodes[1].down, nodes[2].down = false, false
	if _, err := p.Write(rec(t, 3)); !errors.Is(err, ErrNotElected) {
		t.Fatalf("after quorum loss: got %v, want ErrNotElected", err)
	}
}

func TestNewerProposerFencesOld(t *testing.T) {
	_, sks := cluster(t)
	p1 := elected(t, sks)
	write(t, p1, 1)
	p2 := elected(t, sks)
	if p2.Term() != 2 {
		t.Fatalf("p2 term = %d, want 2", p2.Term())
	}
	for range 2 {
		if _, err := p1.Write(rec(t, 2)); !errors.Is(err, ErrLostTerm) {
			t.Fatalf("p1 write: got %v, want ErrLostTerm", err)
		}
	}
	if err := p1.Elect(); err != nil || p1.Term() != 3 {
		t.Fatalf("p1 re-elect: term=%d err=%v", p1.Term(), err)
	}
	if _, err := p2.Write(rec(t, 3)); !errors.Is(err, ErrLostTerm) {
		t.Fatalf("p2 write: got %v, want ErrLostTerm", err)
	}
}

func TestVoteRefused(t *testing.T) {
	nodes, sks := cluster(t)
	nodes[0].beforeVote = func() { nodes[0].Acceptor.Vote(protocol.VoteRequest{Term: 1}) }
	p := New(tenant, timeline, sks)
	if err := p.Elect(); !errors.Is(err, ErrLostTerm) {
		t.Fatalf("got %v, want ErrLostTerm", err)
	}
	if _, err := p.Write(rec(t, 1)); !errors.Is(err, ErrLostTerm) {
		t.Fatalf("write: got %v, want ErrLostTerm", err)
	}
}

func TestDonorTailRecovered(t *testing.T) {
	nodes, sks := cluster(t)
	A, B, C := nodes[0], nodes[1], nodes[2]
	p1 := elected(t, sks)
	write(t, p1, 1)
	write(t, p1, 2)
	B.down, C.down = true, true
	if _, err := p1.Write(rec(t, 3)); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("got %v, want ErrNoQuorum", err)
	}
	B.down = false
	p2 := elected(t, sks)
	want := protocol.TermHistory{firstTerm, {Term: 2, Lsn: at(3)}}
	if !reflect.DeepEqual(p2.TermHistory(), want) || p2.CommitLsn() != at(3) {
		t.Fatalf("history=%v commit=%s", p2.TermHistory(), p2.CommitLsn())
	}
	if !bytes.Equal(wal(t, B, at(3)), wal(t, A, at(3))) || B.CommitLsn() != at(3) {
		t.Fatalf("B not caught up: flush=%s commit=%s", B.FlushLsn(), B.CommitLsn())
	}
}

func TestDonorPrefersLastTerm(t *testing.T) {
	nodes, sks := cluster(t)
	A, B, C := nodes[0], nodes[1], nodes[2]
	mustElect(t, A.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, A.Acceptor, 1, 1, 2, 3)
	mustElect(t, B.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, B.Acceptor, 1, 1)
	h2 := protocol.TermHistory{firstTerm, {Term: 2, Lsn: at(1)}}
	mustElect(t, B.Acceptor, 2, at(1), h2)
	mustAppend(t, B.Acceptor, 2, 20)
	C.down = true

	p := elected(t, sks)
	want := append(h2, protocol.TermLsn{Term: 3, Lsn: at(2)})
	if p.Term() != 3 || !reflect.DeepEqual(p.TermHistory(), want) {
		t.Fatalf("term=%d history=%v", p.Term(), p.TermHistory())
	}
	if A.FlushLsn() != at(2) || !bytes.Equal(wal(t, A, at(2)), wal(t, B, at(2))) || p.CommitLsn() != at(2) {
		t.Fatalf("A flush=%s commit=%s", A.FlushLsn(), p.CommitLsn())
	}
	if !reflect.DeepEqual(A.TermHistory(), want) {
		t.Fatalf("A history = %v", A.TermHistory())
	}
}

func TestDonorTieBrokenByFlush(t *testing.T) {
	nodes, sks := cluster(t)
	A, B, C := nodes[0], nodes[1], nodes[2]
	mustElect(t, A.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, A.Acceptor, 1, 1)
	mustElect(t, B.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, B.Acceptor, 1, 1, 2)
	C.down = true
	p := elected(t, sks)
	if p.CommitLsn() != at(2) || A.FlushLsn() != at(2) {
		t.Fatalf("commit=%s A flush=%s", p.CommitLsn(), A.FlushLsn())
	}
}

func TestLaggingSafekeeperCaughtUp(t *testing.T) {
	nodes, sks := cluster(t)
	C := nodes[2]
	C.down = true
	p1 := elected(t, sks)
	write(t, p1, 1)
	write(t, p1, 2)
	C.down = false
	p2 := elected(t, sks)
	if C.FlushLsn() != at(2) || C.CommitLsn() != at(2) || !bytes.Equal(wal(t, C, at(2)), wal(t, nodes[0], at(2))) {
		t.Fatalf("C flush=%s commit=%s", C.FlushLsn(), C.CommitLsn())
	}
	write(t, p2, 3)
	if C.CommitLsn() != at(3) {
		t.Fatalf("C commit = %s, want %s", C.CommitLsn(), at(3))
	}
}

func TestInconsistentMemberSkipped(t *testing.T) {
	nodes, sks := cluster(t)
	A, B, C := nodes[0], nodes[1], nodes[2]
	mustElect(t, A.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, A.Acceptor, 1, 1)
	mustElect(t, B.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, B.Acceptor, 1, 1)
	mustElect(t, B.Acceptor, 2, at(1), protocol.TermHistory{firstTerm, {Term: 2, Lsn: at(1)}})
	mustAppend(t, B.Acceptor, 2, 20, 21)
	mustElect(t, C.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, C.Acceptor, 1, 1, 2)
	mustElect(t, C.Acceptor, 2, at(2), protocol.TermHistory{firstTerm, {Term: 2, Lsn: at(2)}})

	p := elected(t, sks)
	write(t, p, 4)
	if p.CommitLsn() != at(4) || A.FlushLsn() != at(4) {
		t.Fatalf("commit=%s A flush=%s", p.CommitLsn(), A.FlushLsn())
	}
	if C.FlushLsn() != at(2) || C.Term() != 3 || C.LastLogTerm() != 2 {
		t.Fatalf("C touched: flush=%s term=%d last=%d", C.FlushLsn(), C.Term(), C.LastLogTerm())
	}
}

func TestTooFewConsistentVoters(t *testing.T) {
	nodes, sks := cluster(t)
	A, B, C := nodes[0], nodes[1], nodes[2]
	for _, n := range []*node{A, C} {
		mustElect(t, n.Acceptor, 1, start, protocol.TermHistory{firstTerm})
		mustAppend(t, n.Acceptor, 1, 1, 2)
		mustElect(t, n.Acceptor, 2, at(2), protocol.TermHistory{firstTerm, {Term: 2, Lsn: at(2)}})
	}
	mustElect(t, B.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, B.Acceptor, 1, 1)
	mustElect(t, B.Acceptor, 2, at(1), protocol.TermHistory{firstTerm, {Term: 2, Lsn: at(1)}})
	mustAppend(t, B.Acceptor, 2, 20, 21)
	if err := New(tenant, timeline, sks).Elect(); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("got %v, want ErrNoQuorum", err)
	}
	if B.LastLogTerm() != 2 || B.FlushLsn() != at(3) {
		t.Fatalf("B touched: last=%d flush=%s", B.LastLogTerm(), B.FlushLsn())
	}
}

func TestRecoveryReadsInChunks(t *testing.T) {
	nodes, sks := cluster(t)
	A, B, C := nodes[0], nodes[1], nodes[2]
	mustElect(t, A.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, A.Acceptor, 1, 1, 2, 3)
	A.readLimit = 5
	C.down = true
	p := elected(t, sks)
	if B.FlushLsn() != at(3) || !bytes.Equal(wal(t, B, at(3)), wal(t, A, at(3))) || p.CommitLsn() != at(3) {
		t.Fatalf("B flush=%s commit=%s", B.FlushLsn(), p.CommitLsn())
	}
}

func TestRecoveryReadFails(t *testing.T) {
	nodes, sks := cluster(t)
	A, C := nodes[0], nodes[2]
	mustElect(t, A.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	mustAppend(t, A.Acceptor, 1, 1)
	A.readErr = errDown
	C.down = true
	p := New(tenant, timeline, sks)
	if err := p.Elect(); !errors.Is(err, errDown) {
		t.Fatalf("got %v, want errDown", err)
	}
	if _, err := p.Write(rec(t, 2)); !errors.Is(err, ErrNotElected) {
		t.Fatalf("write: got %v, want ErrNotElected", err)
	}
}

func trimmedDonor(t *testing.T, a *acceptor.Acceptor) {
	t.Helper()
	var data []byte
	for i := range 5000 {
		data = append(data, rec(t, i+1)...)
	}
	end := at(5000)
	if _, err := a.Append(protocol.AppendRequest{Term: 1, BeginLsn: start, CommitLsn: end, Data: data}); err != nil {
		t.Fatal(err)
	}
	a.SetRemoteConsistentLsn(end)
	if err := a.Trim(); err != nil {
		t.Fatal(err)
	}
	if a.LocalStartLsn() <= start {
		t.Fatalf("donor not trimmed: local start %s", a.LocalStartLsn())
	}
}

func TestTrimmedLaggardSkipped(t *testing.T) {
	nodes, sks := cluster(t)
	A, B, C := nodes[0], nodes[1], nodes[2]
	C.down = true
	p := elected(t, sks)
	var data []byte
	for i := range 5000 {
		data = append(data, rec(t, i+1)...)
	}
	end, err := p.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []*node{A, B} {
		n.SetRemoteConsistentLsn(end)
		if err := n.Trim(); err != nil {
			t.Fatal(err)
		}
	}
	C.down = false
	p2 := elected(t, sks)
	if got := write(t, p2, 9999); got != end+recLen || p2.CommitLsn() != got {
		t.Fatalf("end=%s commit=%s, want %s", got, p2.CommitLsn(), end+recLen)
	}
	if C.appends != 0 || C.FlushLsn() != start || len(C.TermHistory()) != 0 {
		t.Fatalf("laggard touched: appends=%d flush=%s history=%v", C.appends, C.FlushLsn(), C.TermHistory())
	}
}

func TestTrimmedMajorityNoQuorum(t *testing.T) {
	nodes, sks := cluster(t)
	A := nodes[0]
	mustElect(t, A.Acceptor, 1, start, protocol.TermHistory{firstTerm})
	trimmedDonor(t, A.Acceptor)
	p := New(tenant, timeline, sks)
	if err := p.Elect(); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("got %v, want ErrNoQuorum", err)
	}
}
