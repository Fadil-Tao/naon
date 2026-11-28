package walstore

import (
	"io"

	"github.com/Fadil-Tao/naon/internal/pageserver/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/walrecord"
)

func WalRecordEnd(r io.Reader, start lsn.Lsn) (lsn.Lsn, error) {
	d, err := walrecord.NewDecoder(start)
	if err != nil {
		return 0, err
	}
	buf := make([]byte, 64<<10)
	end := start
	for {
		n, rerr := r.Read(buf)
		d.Feed(buf[:n])
		for {
			rec, ok, err := d.Next()
			if err != nil {
				return end, nil
			}
			if !ok {
				break
			}
			end = rec.End
		}
		if rerr == io.EOF {
			return end, nil
		}
		if rerr != nil {
			return 0, rerr
		}
	}
}
