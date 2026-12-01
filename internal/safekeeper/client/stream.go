package client

import (
	"bufio"
	"fmt"
	"net"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
)

type Stream struct {
	conn    net.Conn
	r       *bufio.Reader
	timeout time.Duration
}

func OpenStream(addr string, timeout time.Duration, tenant ids.TenantID, timeline ids.TimelineID, from lsn.Lsn) (*Stream, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, fmt.Errorf("client %s: %w", addr, err)
	}
	s := &Stream{conn: conn, r: bufio.NewReader(conn), timeout: timeout}
	if err := s.start(protocol.Greeting{Tenant: tenant, Timeline: timeline}, from); err != nil {
		conn.Close()
		return nil, fmt.Errorf("client %s: %w", addr, err)
	}
	return s, nil
}

func (s *Stream) Recv() (protocol.WalData, error) {
	if err := s.conn.SetReadDeadline(time.Now().Add(s.timeout)); err != nil {
		return protocol.WalData{}, err
	}
	m, err := protocol.ReadFrame(s.r)
	if err != nil {
		return protocol.WalData{}, err
	}
	switch m := m.(type) {
	case protocol.WalData:
		return m, nil
	case protocol.Error:
		return protocol.WalData{}, m
	default:
		return protocol.WalData{}, fmt.Errorf("%w: got %T in stream", protocol.ErrBadFrame, m)
	}
}

func (s *Stream) SendFeedback(f protocol.Feedback) error {
	if err := s.conn.SetWriteDeadline(time.Now().Add(s.timeout)); err != nil {
		return err
	}
	return protocol.WriteFrame(s.conn, f)
}

func (s *Stream) Close() error { return s.conn.Close() }

func (s *Stream) start(g protocol.Greeting, from lsn.Lsn) error {
	if err := s.conn.SetDeadline(time.Now().Add(s.timeout)); err != nil {
		return err
	}
	if err := protocol.WriteFrame(s.conn, g); err != nil {
		return err
	}
	resp, err := protocol.ReadFrame(s.r)
	if err != nil {
		return err
	}
	switch m := resp.(type) {
	case protocol.GreetingResponse:
	case protocol.Error:
		return m
	default:
		return fmt.Errorf("%w: got %T for %T", protocol.ErrBadFrame, resp, g)
	}
	return protocol.WriteFrame(s.conn, protocol.StartStream{From: from})
}
