package pageservice

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/Fadil-Tao/naon/internal/ids"
)

func TestRoundTrip(t *testing.T) {
	msgs := []Message{
		Hello{Tenant: ids.NewTenantID(), Timeline: ids.NewTimelineID()},
		HelloResponse{},
		GetPage{Page: 1<<32 - 1, Lsn: 0x1_0000_0160},
		Page{Data: []byte("page bytes")},
		NotFound{},
		Error{Msg: "boom"},
	}
	for _, m := range msgs {
		var buf bytes.Buffer
		if err := WriteFrame(&buf, m); err != nil {
			t.Fatalf("%T: %v", m, err)
		}
		got, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("%T: %v", m, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Errorf("got %#v, want %#v", got, m)
		}
		if buf.Len() != 0 {
			t.Errorf("%T: %d bytes left", m, buf.Len())
		}
	}
}

func TestEmptyPage(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, Page{}); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(&buf)
	if p, ok := got.(Page); err != nil || !ok || len(p.Data) != 0 {
		t.Fatalf("got %#v %v", got, err)
	}
}

func TestFrameLayout(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, GetPage{Page: 3, Lsn: 0x160}); err != nil {
		t.Fatal(err)
	}
	want := []byte{0, 0, 0, 13, 3, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 1, 0x60}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("got % x, want % x", buf.Bytes(), want)
	}
}

func frame(tag byte, body []byte) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(body)+1))
	return append(append(b, tag), body...)
}

func TestReadFrameErrors(t *testing.T) {
	cases := map[string][]byte{
		"zero length":         {0, 0, 0, 0, tagPage},
		"too long":            append(binary.BigEndian.AppendUint32(nil, MaxFrameSize+1), tagPage),
		"unknown tag":         frame(99, nil),
		"short hello":         frame(tagHello, make([]byte, 31)),
		"long hello":          frame(tagHello, make([]byte, 33)),
		"short get page":      frame(tagGetPage, make([]byte, 11)),
		"long get page":       frame(tagGetPage, make([]byte, 13)),
		"hello response body": frame(tagHelloResponse, []byte{1}),
		"not found body":      frame(tagNotFound, []byte{1}),
	}
	for name, b := range cases {
		if _, err := ReadFrame(bytes.NewReader(b)); !errors.Is(err, ErrBadFrame) {
			t.Errorf("%s: got %v, want ErrBadFrame", name, err)
		}
	}
	if _, err := ReadFrame(bytes.NewReader(frame(tagPage, []byte("abc"))[:6])); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated: got %v", err)
	}
}

func TestWriteFrameErrors(t *testing.T) {
	if err := WriteFrame(io.Discard, struct{}{}); !errors.Is(err, ErrBadFrame) {
		t.Errorf("unknown type: %v", err)
	}
	if err := WriteFrame(io.Discard, Page{Data: make([]byte, MaxFrameSize)}); !errors.Is(err, ErrBadFrame) {
		t.Errorf("oversize: %v", err)
	}
	if err := WriteFrame(io.Discard, Page{Data: make([]byte, MaxFrameSize-1)}); err != nil {
		t.Errorf("max size: %v", err)
	}
}
