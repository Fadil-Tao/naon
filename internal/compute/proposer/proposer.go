package proposer

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
)

var (
	ErrNoQuorum   = errors.New("proposer: no quorum")
	ErrLostTerm   = errors.New("proposer: newer term exists")
	ErrNotElected = errors.New("proposer: not elected")
)

type Safekeeper interface {
	Greeting(protocol.Greeting) (protocol.GreetingResponse, error)
	Vote(protocol.VoteRequest) (protocol.VoteResponse, error)
	Elected(protocol.ProposerElected) error
	Append(protocol.AppendRequest) (protocol.AppendResponse, error)
	Read(at lsn.Lsn, p []byte) (int, error)
}

type member struct {
	sk     Safekeeper
	ok     bool
	term   uint64
	vote   protocol.VoteResponse
	start  lsn.Lsn
	flush  lsn.Lsn
	active bool
}

type Proposer struct {
	tenant   ids.TenantID
	timeline ids.TimelineID
	members  []*member
	quorum   int

	term     uint64
	history  protocol.TermHistory
	elected  bool
	lost     bool
	bufStart lsn.Lsn
	buf      []byte
	commit   lsn.Lsn
}

func New(tenant ids.TenantID, timeline ids.TimelineID, sks []Safekeeper) *Proposer {
	p := &Proposer{tenant: tenant, timeline: timeline, quorum: len(sks)/2 + 1}
	for _, sk := range sks {
		p.members = append(p.members, &member{sk: sk})
	}
	return p
}

func (p *Proposer) Term() uint64       { return p.term }
func (p *Proposer) CommitLsn() lsn.Lsn { return p.commit }
func (p *Proposer) EndLsn() lsn.Lsn    { return p.bufStart + lsn.Lsn(len(p.buf)) }

func (p *Proposer) TermHistory() protocol.TermHistory { return slices.Clone(p.history) }

func (p *Proposer) Elect() error {
	p.elected, p.lost = false, false
	for _, m := range p.members {
		*m = member{sk: m.sk}
	}

	p.each(p.members, func(m *member) {
		resp, err := m.sk.Greeting(protocol.Greeting{Tenant: p.tenant, Timeline: p.timeline})
		m.ok, m.term = err == nil, resp.Term
	})
	greeted := p.okMembers()
	if len(greeted) < p.quorum {
		return fmt.Errorf("%w: %d greeted", ErrNoQuorum, len(greeted))
	}
	term := p.term
	for _, m := range greeted {
		term = max(term, m.term)
	}
	p.term = term + 1

	p.each(greeted, func(m *member) {
		resp, err := m.sk.Vote(protocol.VoteRequest{Term: p.term})
		m.ok, m.vote = err == nil, resp
	})
	voters := p.okMembers()
	for _, m := range voters {
		if !m.vote.Granted {
			p.lost = true
			return fmt.Errorf("%w: safekeeper at term %d", ErrLostTerm, m.vote.Term)
		}
	}
	if len(voters) < p.quorum {
		return fmt.Errorf("%w: %d votes", ErrNoQuorum, len(voters))
	}

	donor := voters[0]
	for _, m := range voters[1:] {
		if better(m.vote, donor.vote) {
			donor = m
		}
	}
	termStart := donor.vote.FlushLsn
	p.history = append(slices.Clone(donor.vote.TermHistory), protocol.TermLsn{Term: p.term, Lsn: termStart})

	var synced []*member
	for _, m := range voters {
		lcp, ok, err := protocol.HighestCommonPoint(p.history, m.vote.TermHistory, m.vote.FlushLsn)
		if err != nil {
			continue
		}
		if !ok {
			lcp = p.history[0]
		}
		m.start = lcp.Lsn
		if m.start < donor.vote.LocalStartLsn {
			continue
		}
		synced = append(synced, m)
	}
	if len(synced) < p.quorum {
		return fmt.Errorf("%w: %d consistent voters", ErrNoQuorum, len(synced))
	}
	from := termStart
	for _, m := range synced {
		from = min(from, m.start)
	}
	buf, err := readFull(donor.sk, from, termStart)
	if err != nil {
		return err
	}
	p.bufStart, p.buf, p.commit = from, buf, 0

	p.each(synced, func(m *member) {
		err := m.sk.Elected(protocol.ProposerElected{Term: p.term, StartLsn: m.start, TermHistory: p.history})
		m.active, m.flush = err == nil, m.start
	})
	if p.activeCount() < p.quorum {
		return fmt.Errorf("%w: %d accepted election", ErrNoQuorum, p.activeCount())
	}
	p.elected = true
	return p.replicate()
}

func (p *Proposer) Write(data []byte) (lsn.Lsn, error) {
	if p.lost {
		return 0, ErrLostTerm
	}
	if !p.elected {
		return 0, ErrNotElected
	}
	p.buf = append(p.buf, data...)
	if err := p.replicate(); err != nil {
		return 0, err
	}
	return p.EndLsn(), nil
}

func (p *Proposer) replicate() error {
	for {
		sentCommit := p.commit
		var active []*member
		for _, m := range p.members {
			if m.active {
				active = append(active, m)
			}
		}
		p.each(active, func(m *member) {
			resp, err := m.sk.Append(protocol.AppendRequest{
				Term:      p.term,
				BeginLsn:  m.flush,
				CommitLsn: sentCommit,
				Data:      p.buf[m.flush-p.bufStart:],
			})
			switch {
			case err != nil:
				m.active = false
			case resp.Term > p.term:
				m.term, m.active = resp.Term, false
			default:
				m.flush = resp.FlushLsn
			}
		})
		for _, m := range active {
			if m.term > p.term {
				p.lost, p.elected = true, false
				return fmt.Errorf("%w: safekeeper at term %d", ErrLostTerm, m.term)
			}
		}
		if p.activeCount() < p.quorum {
			p.elected = false
			return fmt.Errorf("%w: %d active", ErrNoQuorum, p.activeCount())
		}
		p.commit = p.quorumFlush()
		p.trim()
		if p.commit == sentCommit {
			return nil
		}
	}
}

func (p *Proposer) quorumFlush() lsn.Lsn {
	var fs []lsn.Lsn
	for _, m := range p.members {
		if m.active {
			fs = append(fs, m.flush)
		}
	}
	if len(fs) < p.quorum {
		return p.commit
	}
	slices.Sort(fs)
	return max(p.commit, fs[len(fs)-p.quorum])
}

func (p *Proposer) trim() {
	low := p.EndLsn()
	for _, m := range p.members {
		if m.active {
			low = min(low, m.flush)
		}
	}
	if n := int(low - p.bufStart); n > 0 {
		p.buf = append([]byte(nil), p.buf[n:]...)
		p.bufStart = low
	}
}

func (p *Proposer) each(ms []*member, f func(*member)) {
	var wg sync.WaitGroup
	for _, m := range ms {
		wg.Go(func() { f(m) })
	}
	wg.Wait()
}

func (p *Proposer) okMembers() []*member {
	var out []*member
	for _, m := range p.members {
		if m.ok {
			out = append(out, m)
		}
	}
	return out
}

func (p *Proposer) activeCount() int {
	n := 0
	for _, m := range p.members {
		if m.active {
			n++
		}
	}
	return n
}

func better(a, b protocol.VoteResponse) bool {
	if at, bt := a.TermHistory.LastTerm(), b.TermHistory.LastTerm(); at != bt {
		return at > bt
	}
	return a.FlushLsn > b.FlushLsn
}

func readFull(sk Safekeeper, from, to lsn.Lsn) ([]byte, error) {
	buf := make([]byte, to-from)
	for off := 0; off < len(buf); {
		n, err := sk.Read(from+lsn.Lsn(off), buf[off:])
		off += n
		if off == len(buf) {
			break
		}
		if err == nil && n == 0 {
			err = io.ErrNoProgress
		}
		if err != nil {
			return nil, fmt.Errorf("proposer: recovery read at %s: %w", from+lsn.Lsn(off), err)
		}
	}
	return buf, nil
}
