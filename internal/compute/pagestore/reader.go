package pagestore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/pageservice"
)

const headerSize = 100

var (
	ErrBadHeader = errors.New("pagestore: bad database header")
	ErrPageSize  = errors.New("pagestore: page has wrong size")
)

var magic = []byte("SQLite format 3\x00")

type Pageserver interface {
	GetPage(page uint32, at lsn.Lsn) ([]byte, error)
}

type Reader struct {
	pageserver Pageserver
	at         lsn.Lsn

	mu     sync.Mutex
	loaded bool
	first  []byte
}

func NewReader(pageserver Pageserver, at lsn.Lsn) *Reader {
	return &Reader{pageserver: pageserver, at: at}
}

func (r *Reader) Size() (int64, error) {
	first, err := r.firstPage()
	if err != nil || first == nil {
		return 0, err
	}
	count := binary.BigEndian.Uint32(first[28:32])
	return int64(count) * int64(len(first)), nil
}

func (r *Reader) PageSize() (int, error) {
	first, err := r.firstPage()
	return len(first), err
}

func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	first, err := r.firstPage()
	if err != nil {
		return 0, err
	}
	if first == nil {
		return 0, io.EOF
	}
	size := int64(len(first))
	n := 0
	for n < len(p) {
		pos := off + int64(n)
		no := pos/size + 1
		if no > math.MaxUint32 {
			return n, io.EOF
		}
		data, err := r.page(uint32(no))
		if errors.Is(err, pageservice.ErrNotFound) {
			return n, io.EOF
		}
		if err != nil {
			return n, err
		}
		if int64(len(data)) != size {
			return n, fmt.Errorf("%w: page %d is %d bytes, want %d", ErrPageSize, no, len(data), size)
		}
		n += copy(p[n:], data[pos%size:])
	}
	return n, nil
}

func (r *Reader) page(no uint32) ([]byte, error) {
	if no == 1 {
		return r.firstPage()
	}
	return r.pageserver.GetPage(no, r.at)
}

func (r *Reader) firstPage() ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loaded {
		return r.first, nil
	}
	data, err := r.pageserver.GetPage(1, r.at)
	if errors.Is(err, pageservice.ErrNotFound) {
		r.loaded = true
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := checkHeader(data); err != nil {
		return nil, err
	}
	r.loaded, r.first = true, rollbackHeader(data)
	return r.first, nil
}

// rollbackHeader undoes the WAL file format a client could once set with
// PRAGMA journal_mode = WAL: naon has no WAL file, so SQLite could no longer
// open the database. It is applied on every read of page 1, so a branch
// marked that way opens again, now and at any past LSN.
func rollbackHeader(page []byte) []byte {
	if page[18] == 1 && page[19] == 1 {
		return page
	}
	page = bytes.Clone(page)
	page[18], page[19] = 1, 1
	return page
}

func checkHeader(page []byte) error {
	if len(page) < headerSize {
		return fmt.Errorf("%w: page 1 is %d bytes", ErrBadHeader, len(page))
	}
	if !bytes.Equal(page[:len(magic)], magic) {
		return fmt.Errorf("%w: missing magic string", ErrBadHeader)
	}
	size := int(binary.BigEndian.Uint16(page[16:18]))
	if size == 1 {
		size = 65536
	}
	if size != len(page) {
		return fmt.Errorf("%w: header page size %d, page 1 is %d bytes", ErrBadHeader, size, len(page))
	}
	if !bytes.Equal(page[24:28], page[92:96]) {
		return fmt.Errorf("%w: in-header page count is stale", ErrBadHeader)
	}
	return nil
}
