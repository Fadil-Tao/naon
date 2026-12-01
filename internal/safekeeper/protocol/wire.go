package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

const (
	MaxFrameSize = 64 << 20
	headerSize   = 5
)

var ErrBadFrame = errors.New("protocol: bad frame")

type Message any

type Tag uint8

const (
	TagGreeting Tag = iota + 1
	TagGreetingResponse
	TagVoteRequest
	TagVoteResponse
	TagProposerElected
	TagElectedResponse
	TagAppendRequest
	TagAppendResponse
	TagReadRequest
	TagReadResponse
	TagError
	TagStartStream
	TagWalData
	TagFeedback
)

func WriteFrame(w io.Writer, m Message) error {
	b, err := Encode(m)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

func ReadFrame(r io.Reader) (Message, error) {
	var h [headerSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(h[:4])
	if n < 1 || n > MaxFrameSize {
		return nil, fmt.Errorf("%w: length %d", ErrBadFrame, n)
	}
	body := make([]byte, n-1)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return Decode(Tag(h[4]), body)
}

func Encode(m Message) ([]byte, error) {
	e := &encoder{b: make([]byte, 4, 64)}
	switch m := m.(type) {
	case Greeting:
		e.tag(TagGreeting)
		e.raw(m.Tenant[:])
		e.raw(m.Timeline[:])
	case GreetingResponse:
		e.tag(TagGreetingResponse)
		e.u64(m.Term)
	case VoteRequest:
		e.tag(TagVoteRequest)
		e.u64(m.Term)
	case VoteResponse:
		e.tag(TagVoteResponse)
		e.u64(m.Term)
		e.bool(m.Granted)
		e.lsn(m.FlushLsn)
		e.lsn(m.TimelineStartLsn)
		e.lsn(m.LocalStartLsn)
		e.history(m.TermHistory)
	case ProposerElected:
		e.tag(TagProposerElected)
		e.u64(m.Term)
		e.lsn(m.StartLsn)
		e.history(m.TermHistory)
	case ElectedResponse:
		e.tag(TagElectedResponse)
	case AppendRequest:
		e.tag(TagAppendRequest)
		e.u64(m.Term)
		e.lsn(m.BeginLsn)
		e.lsn(m.CommitLsn)
		e.blob(m.Data)
	case AppendResponse:
		e.tag(TagAppendResponse)
		e.u64(m.Term)
		e.lsn(m.FlushLsn)
		e.lsn(m.CommitLsn)
	case ReadRequest:
		e.tag(TagReadRequest)
		e.lsn(m.At)
		e.u32(m.Max)
	case ReadResponse:
		e.tag(TagReadResponse)
		e.bool(m.EOF)
		e.blob(m.Data)
	case Error:
		e.tag(TagError)
		e.blob([]byte(m.Msg))
	case StartStream:
		e.tag(TagStartStream)
		e.lsn(m.From)
	case WalData:
		e.tag(TagWalData)
		e.lsn(m.BeginLsn)
		e.lsn(m.CommitLsn)
		e.blob(m.Data)
	case Feedback:
		e.tag(TagFeedback)
		e.lsn(m.LastReceivedLsn)
		e.lsn(m.DiskConsistentLsn)
		e.lsn(m.RemoteConsistentLsn)
	default:
		return nil, fmt.Errorf("%w: cannot encode %T", ErrBadFrame, m)
	}
	n := len(e.b) - 4
	if n > MaxFrameSize {
		return nil, fmt.Errorf("%w: %d bytes", ErrBadFrame, n)
	}
	binary.BigEndian.PutUint32(e.b, uint32(n))
	return e.b, nil
}

func Decode(tag Tag, body []byte) (Message, error) {
	d := &decoder{b: body}
	var m Message
	switch tag {
	case TagGreeting:
		var v Greeting
		d.raw(v.Tenant[:])
		d.raw(v.Timeline[:])
		m = v
	case TagGreetingResponse:
		var v GreetingResponse
		v.Term = d.u64()
		m = v
	case TagVoteRequest:
		var v VoteRequest
		v.Term = d.u64()
		m = v
	case TagVoteResponse:
		var v VoteResponse
		v.Term = d.u64()
		v.Granted = d.bool()
		v.FlushLsn = d.lsn()
		v.TimelineStartLsn = d.lsn()
		v.LocalStartLsn = d.lsn()
		v.TermHistory = d.history()
		m = v
	case TagProposerElected:
		var v ProposerElected
		v.Term = d.u64()
		v.StartLsn = d.lsn()
		v.TermHistory = d.history()
		m = v
	case TagElectedResponse:
		m = ElectedResponse{}
	case TagAppendRequest:
		var v AppendRequest
		v.Term = d.u64()
		v.BeginLsn = d.lsn()
		v.CommitLsn = d.lsn()
		v.Data = d.blob()
		m = v
	case TagAppendResponse:
		var v AppendResponse
		v.Term = d.u64()
		v.FlushLsn = d.lsn()
		v.CommitLsn = d.lsn()
		m = v
	case TagReadRequest:
		var v ReadRequest
		v.At = d.lsn()
		v.Max = d.u32()
		m = v
	case TagReadResponse:
		var v ReadResponse
		v.EOF = d.bool()
		v.Data = d.blob()
		m = v
	case TagError:
		var v Error
		v.Msg = string(d.blob())
		m = v
	case TagStartStream:
		var v StartStream
		v.From = d.lsn()
		m = v
	case TagWalData:
		var v WalData
		v.BeginLsn = d.lsn()
		v.CommitLsn = d.lsn()
		v.Data = d.blob()
		m = v
	case TagFeedback:
		var v Feedback
		v.LastReceivedLsn = d.lsn()
		v.DiskConsistentLsn = d.lsn()
		v.RemoteConsistentLsn = d.lsn()
		m = v
	default:
		return nil, fmt.Errorf("%w: unknown tag %d", ErrBadFrame, tag)
	}
	if d.err == nil && len(d.b) != 0 {
		d.err = fmt.Errorf("%d trailing bytes", len(d.b))
	}
	if d.err != nil {
		return nil, fmt.Errorf("%w: tag %d: %w", ErrBadFrame, tag, d.err)
	}
	return m, nil
}

type encoder struct {
	b []byte
}

func (e *encoder) tag(t Tag)     { e.b = append(e.b, byte(t)) }
func (e *encoder) raw(p []byte)  { e.b = append(e.b, p...) }
func (e *encoder) u32(v uint32)  { e.b = binary.BigEndian.AppendUint32(e.b, v) }
func (e *encoder) u64(v uint64)  { e.b = binary.BigEndian.AppendUint64(e.b, v) }
func (e *encoder) lsn(v lsn.Lsn) { e.u64(uint64(v)) }
func (e *encoder) blob(p []byte) {
	e.u32(uint32(len(p)))
	e.raw(p)
}

func (e *encoder) bool(v bool) {
	if v {
		e.b = append(e.b, 1)
	} else {
		e.b = append(e.b, 0)
	}
}

func (e *encoder) history(h TermHistory) {
	e.u32(uint32(len(h)))
	for _, x := range h {
		e.u64(x.Term)
		e.lsn(x.Lsn)
	}
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if len(d.b) < n {
		d.err = errors.New("short body")
		return nil
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}

func (d *decoder) raw(dst []byte) { copy(dst, d.take(len(dst))) }

func (d *decoder) u32() uint32 {
	if p := d.take(4); p != nil {
		return binary.BigEndian.Uint32(p)
	}
	return 0
}

func (d *decoder) u64() uint64 {
	if p := d.take(8); p != nil {
		return binary.BigEndian.Uint64(p)
	}
	return 0
}

func (d *decoder) lsn() lsn.Lsn { return lsn.Lsn(d.u64()) }

func (d *decoder) bool() bool {
	p := d.take(1)
	if p == nil {
		return false
	}
	if p[0] > 1 {
		d.err = fmt.Errorf("bad bool %d", p[0])
	}
	return p[0] == 1
}

func (d *decoder) blob() []byte {
	p := d.take(int(d.u32()))
	if p == nil {
		return nil
	}
	return append([]byte(nil), p...)
}

func (d *decoder) history() TermHistory {
	n := d.u32()
	if d.err == nil && uint64(n)*16 > uint64(len(d.b)) {
		d.err = fmt.Errorf("history count %d too large", n)
	}
	if d.err != nil || n == 0 {
		return nil
	}
	h := make(TermHistory, n)
	for i := range h {
		h[i] = TermLsn{Term: d.u64(), Lsn: d.lsn()}
	}
	return h
}
