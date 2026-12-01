package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/Fadil-Tao/naon/internal/ids"
)

func messages() []struct {
	tag Tag
	m   Message
} {
	hist := TermHistory{tl(1, 0x100), tl(4, 0x2000)}
	return []struct {
		tag Tag
		m   Message
	}{
		{TagGreeting, Greeting{Tenant: ids.NewTenantID(), Timeline: ids.NewTimelineID()}},
		{TagGreetingResponse, GreetingResponse{Term: 7}},
		{TagVoteRequest, VoteRequest{Term: 1<<63 + 5}},
		{TagVoteResponse, VoteResponse{Term: 4, Granted: true, FlushLsn: 0x3000, TimelineStartLsn: 0x100, LocalStartLsn: 0x1000, TermHistory: hist}},
		{TagProposerElected, ProposerElected{Term: 4, StartLsn: 0x2000, TermHistory: hist}},
		{TagElectedResponse, ElectedResponse{}},
		{TagAppendRequest, AppendRequest{Term: 4, BeginLsn: 0x2000, CommitLsn: 0x1800, Data: []byte("records")}},
		{TagAppendResponse, AppendResponse{Term: 4, FlushLsn: 0x2007, CommitLsn: 0x1800}},
		{TagReadRequest, ReadRequest{At: 0x2000, Max: 4096}},
		{TagReadResponse, ReadResponse{Data: []byte{0, 1, 2}, EOF: true}},
		{TagError, Error{Msg: "boom"}},
		{TagStartStream, StartStream{From: 0x2000}},
		{TagWalData, WalData{BeginLsn: 0x2000, CommitLsn: 0x2007, Data: []byte("records")}},
		{TagFeedback, Feedback{LastReceivedLsn: 0x2007, DiskConsistentLsn: 0x1800, RemoteConsistentLsn: 0x1000}},
	}
}

func TestRoundTrip(t *testing.T) {
	for _, c := range messages() {
		var buf bytes.Buffer
		if err := WriteFrame(&buf, c.m); err != nil {
			t.Fatalf("%T: %v", c.m, err)
		}
		if got := Tag(buf.Bytes()[4]); got != c.tag {
			t.Errorf("%T: tag %d, want %d", c.m, got, c.tag)
		}
		if n := binary.BigEndian.Uint32(buf.Bytes()); int(n) != buf.Len()-4 {
			t.Errorf("%T: length %d, frame %d", c.m, n, buf.Len())
		}
		got, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("%T: %v", c.m, err)
		}
		if !reflect.DeepEqual(got, c.m) {
			t.Errorf("got %#v, want %#v", got, c.m)
		}
		if buf.Len() != 0 {
			t.Errorf("%T: %d bytes left", c.m, buf.Len())
		}
	}
}

func TestRoundTripZero(t *testing.T) {
	for _, c := range messages() {
		zero := reflect.Zero(reflect.TypeOf(c.m)).Interface()
		b, err := Encode(zero)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ReadFrame(bytes.NewReader(b))
		if err != nil {
			t.Fatalf("%T: %v", zero, err)
		}
		if !reflect.DeepEqual(got, zero) {
			t.Errorf("got %#v, want %#v", got, zero)
		}
	}
}

func TestTagValues(t *testing.T) {
	tags := []Tag{TagGreeting, TagGreetingResponse, TagVoteRequest, TagVoteResponse, TagProposerElected,
		TagElectedResponse, TagAppendRequest, TagAppendResponse, TagReadRequest, TagReadResponse, TagError,
		TagStartStream, TagWalData, TagFeedback}
	for i, tag := range tags {
		if tag != Tag(i+1) {
			t.Errorf("tag %d is %d, want %d", i, tag, i+1)
		}
	}
}

func TestFrameLayout(t *testing.T) {
	b, err := Encode(VoteRequest{Term: 4})
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{0, 0, 0, 9, 3, 0, 0, 0, 0, 0, 0, 0, 4}
	if !bytes.Equal(b, want) {
		t.Fatalf("got % x, want % x", b, want)
	}
}

func TestDecodeCopiesBlob(t *testing.T) {
	b, err := Encode(AppendRequest{Data: []byte("abc")})
	if err != nil {
		t.Fatal(err)
	}
	body := b[headerSize:]
	m, err := Decode(TagAppendRequest, body)
	if err != nil {
		t.Fatal(err)
	}
	for i := range body {
		body[i] = 0xff
	}
	if got := m.(AppendRequest).Data; string(got) != "abc" {
		t.Fatalf("data %q changed with buffer", got)
	}
}

func body(t *testing.T, m Message) []byte {
	t.Helper()
	b, err := Encode(m)
	if err != nil {
		t.Fatal(err)
	}
	return b[headerSize:]
}

func TestDecodeErrors(t *testing.T) {
	vote := body(t, VoteResponse{Term: 1, TermHistory: TermHistory{tl(1, 0x100)}})
	hugeCount := append([]byte(nil), vote...)
	binary.BigEndian.PutUint32(hugeCount[len(hugeCount)-20:], 0xffffffff)
	badBool := body(t, ReadResponse{EOF: true})
	badBool[0] = 2
	blob := body(t, Error{Msg: "abc"})
	binary.BigEndian.PutUint32(blob, 4)

	cases := []struct {
		name string
		tag  Tag
		body []byte
	}{
		{"tag zero", 0, nil},
		{"unknown tag", TagError + 1, nil},
		{"empty body", TagVoteRequest, nil},
		{"short body", TagVoteResponse, vote[:len(vote)-1]},
		{"trailing bytes", TagVoteRequest, append(body(t, VoteRequest{Term: 1}), 0)},
		{"trailing on empty message", TagElectedResponse, []byte{0}},
		{"bad bool", TagReadResponse, badBool},
		{"huge history count", TagVoteResponse, hugeCount},
		{"blob past end", TagError, blob},
		{"short greeting", TagGreeting, make([]byte, 31)},
	}
	for _, c := range cases {
		if _, err := Decode(c.tag, c.body); !errors.Is(err, ErrBadFrame) {
			t.Errorf("%s: got %v, want ErrBadFrame", c.name, err)
		}
	}
}

func TestReadFrameErrors(t *testing.T) {
	frame := func(n uint32, rest ...byte) []byte {
		return append(binary.BigEndian.AppendUint32(nil, n), rest...)
	}
	cases := []struct {
		name string
		in   []byte
		want error
	}{
		{"empty", nil, io.EOF},
		{"short header", []byte{0, 0, 0}, io.ErrUnexpectedEOF},
		{"zero length", frame(0, 3), ErrBadFrame},
		{"too long", frame(MaxFrameSize+1, 3), ErrBadFrame},
		{"short body", frame(9, 3, 0, 0), io.ErrUnexpectedEOF},
	}
	for _, c := range cases {
		if _, err := ReadFrame(bytes.NewReader(c.in)); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
}

func TestReadFrameMaxSize(t *testing.T) {
	data := make([]byte, MaxFrameSize-1-8-8-8-4)
	b, err := Encode(AppendRequest{Data: data})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFrame(bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
}

func TestEncodeErrors(t *testing.T) {
	if _, err := Encode(struct{}{}); !errors.Is(err, ErrBadFrame) {
		t.Errorf("unknown type: got %v", err)
	}
	if _, err := Encode(AppendRequest{Data: make([]byte, MaxFrameSize)}); !errors.Is(err, ErrBadFrame) {
		t.Errorf("oversize: got %v", err)
	}
	if err := WriteFrame(io.Discard, struct{}{}); !errors.Is(err, ErrBadFrame) {
		t.Errorf("WriteFrame: got %v", err)
	}
}
