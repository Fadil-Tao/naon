package protocol

import (
	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

type Greeting struct {
	Tenant   ids.TenantID
	Timeline ids.TimelineID
}

type GreetingResponse struct {
	Term uint64
}

type VoteRequest struct {
	Term uint64
}

type VoteResponse struct {
	Term             uint64
	Granted          bool
	FlushLsn         lsn.Lsn
	TimelineStartLsn lsn.Lsn
	LocalStartLsn    lsn.Lsn
	TermHistory      TermHistory
}

type ProposerElected struct {
	Term        uint64
	StartLsn    lsn.Lsn
	TermHistory TermHistory
}

type AppendRequest struct {
	Term      uint64
	BeginLsn  lsn.Lsn
	CommitLsn lsn.Lsn
	Data      []byte
}

type AppendResponse struct {
	Term      uint64
	FlushLsn  lsn.Lsn
	CommitLsn lsn.Lsn
}

type ElectedResponse struct{}

type ReadRequest struct {
	At  lsn.Lsn
	Max uint32
}

type ReadResponse struct {
	Data []byte
	EOF  bool
}

type StartStream struct {
	From lsn.Lsn
}

type WalData struct {
	BeginLsn  lsn.Lsn
	CommitLsn lsn.Lsn
	Data      []byte
}

type Feedback struct {
	LastReceivedLsn     lsn.Lsn
	DiskConsistentLsn   lsn.Lsn
	RemoteConsistentLsn lsn.Lsn
}

type Error struct {
	Msg string
}

func (e Error) Error() string { return "safekeeper: " + e.Msg }
