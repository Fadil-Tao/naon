package client

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
)

var (
	ErrClosed     = errors.New("client: closed")
	ErrNotGreeted = errors.New("client: greeting required first")
)

type Client struct {
	addr     string
	timeout  time.Duration
	greeting *protocol.Greeting
	conn     net.Conn
	r        *bufio.Reader
	closed   bool
}

func New(addr string, timeout time.Duration) *Client {
	return &Client{addr: addr, timeout: timeout}
}

func (c *Client) Greeting(m protocol.Greeting) (protocol.GreetingResponse, error) {
	c.greeting = &m
	return call[protocol.GreetingResponse](c, m)
}

func (c *Client) Vote(m protocol.VoteRequest) (protocol.VoteResponse, error) {
	return call[protocol.VoteResponse](c, m)
}

func (c *Client) Elected(m protocol.ProposerElected) error {
	_, err := call[protocol.ElectedResponse](c, m)
	return err
}

func (c *Client) Append(m protocol.AppendRequest) (protocol.AppendResponse, error) {
	return call[protocol.AppendResponse](c, m)
}

func (c *Client) Read(at lsn.Lsn, p []byte) (int, error) {
	resp, err := call[protocol.ReadResponse](c, protocol.ReadRequest{At: at, Max: uint32(min(len(p), protocol.MaxFrameSize/2))})
	if err != nil {
		return 0, err
	}
	n := copy(p, resp.Data)
	if resp.EOF {
		return n, io.EOF
	}
	return n, nil
}

func (c *Client) Close() error {
	c.closed = true
	return c.drop()
}

func call[T protocol.Message](c *Client, req protocol.Message) (T, error) {
	var zero T
	resp, err := c.roundTrip(req)
	if err != nil {
		return zero, err
	}
	switch m := resp.(type) {
	case T:
		return m, nil
	case protocol.Error:
		return zero, m
	default:
		c.drop()
		return zero, fmt.Errorf("%w: got %T for %T", protocol.ErrBadFrame, resp, req)
	}
}

func (c *Client) roundTrip(req protocol.Message) (protocol.Message, error) {
	if c.closed {
		return nil, ErrClosed
	}
	if c.conn == nil {
		if err := c.connect(req); err != nil {
			return nil, err
		}
	}
	resp, err := c.exchange(req)
	if err != nil {
		c.drop()
		return nil, fmt.Errorf("client %s: %w", c.addr, err)
	}
	return resp, nil
}

func (c *Client) connect(req protocol.Message) error {
	if _, isGreeting := req.(protocol.Greeting); !isGreeting && c.greeting == nil {
		return ErrNotGreeted
	}
	conn, err := net.DialTimeout("tcp", c.addr, c.timeout)
	if err != nil {
		return fmt.Errorf("client %s: %w", c.addr, err)
	}
	c.conn, c.r = conn, bufio.NewReader(conn)
	if _, isGreeting := req.(protocol.Greeting); isGreeting {
		return nil
	}
	resp, err := c.exchange(*c.greeting)
	if err == nil {
		if e, ok := resp.(protocol.Error); ok {
			err = e
		}
	}
	if err != nil {
		c.drop()
		return fmt.Errorf("client %s: re-greet: %w", c.addr, err)
	}
	return nil
}

func (c *Client) exchange(req protocol.Message) (protocol.Message, error) {
	if err := c.conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return nil, err
	}
	if err := protocol.WriteFrame(c.conn, req); err != nil {
		return nil, err
	}
	return protocol.ReadFrame(c.r)
}

func (c *Client) drop() error {
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn, c.r = nil, nil
	return err
}
