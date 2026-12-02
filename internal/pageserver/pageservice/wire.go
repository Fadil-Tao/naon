package pageservice

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

const (
	MaxFrameSize = 1 << 20
	headerSize   = 5
)

var ErrBadFrame = errors.New("pageservice: bad frame")

type Message any

type Hello struct {
	Tenant   ids.TenantID
	Timeline ids.TimelineID
}

type HelloResponse struct{}

type GetPage struct {
	Page uint32
	Lsn  lsn.Lsn
}

type Page struct {
	Data []byte
}

type NotFound struct{}

type Error struct {
	Msg string
}

func (e Error) Error() string { return "pageserver: " + e.Msg }

const (
	tagHello byte = iota + 1
	tagHelloResponse
	tagGetPage
	tagPage
	tagNotFound
	tagError
)

func WriteFrame(w io.Writer, m Message) error {
	var tag byte
	var body []byte
	switch m := m.(type) {
	case Hello:
		tag = tagHello
		body = append(append(body, m.Tenant[:]...), m.Timeline[:]...)
	case HelloResponse:
		tag = tagHelloResponse
	case GetPage:
		tag = tagGetPage
		body = binary.BigEndian.AppendUint32(body, m.Page)
		body = binary.BigEndian.AppendUint64(body, uint64(m.Lsn))
	case Page:
		tag = tagPage
		body = m.Data
	case NotFound:
		tag = tagNotFound
	case Error:
		tag = tagError
		body = []byte(m.Msg)
	default:
		return fmt.Errorf("%w: cannot encode %T", ErrBadFrame, m)
	}
	if len(body)+1 > MaxFrameSize {
		return fmt.Errorf("%w: %d bytes", ErrBadFrame, len(body)+1)
	}
	b := make([]byte, headerSize, headerSize+len(body))
	binary.BigEndian.PutUint32(b, uint32(len(body)+1))
	b[4] = tag
	_, err := w.Write(append(b, body...))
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
	switch h[4] {
	case tagHello:
		if len(body) != 32 {
			return nil, fmt.Errorf("%w: hello is %d bytes", ErrBadFrame, len(body))
		}
		var m Hello
		copy(m.Tenant[:], body[:16])
		copy(m.Timeline[:], body[16:])
		return m, nil
	case tagHelloResponse:
		return empty(body, HelloResponse{})
	case tagGetPage:
		if len(body) != 12 {
			return nil, fmt.Errorf("%w: get page is %d bytes", ErrBadFrame, len(body))
		}
		return GetPage{Page: binary.BigEndian.Uint32(body), Lsn: lsn.Lsn(binary.BigEndian.Uint64(body[4:]))}, nil
	case tagPage:
		return Page{Data: body}, nil
	case tagNotFound:
		return empty(body, NotFound{})
	case tagError:
		return Error{Msg: string(body)}, nil
	default:
		return nil, fmt.Errorf("%w: unknown tag %d", ErrBadFrame, h[4])
	}
}

func empty(body []byte, m Message) (Message, error) {
	if len(body) != 0 {
		return nil, fmt.Errorf("%w: %d unexpected bytes", ErrBadFrame, len(body))
	}
	return m, nil
}
