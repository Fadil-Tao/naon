package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/Fadil-Tao/naon/internal/controlplane/httpapi"
)

const shellHelp = `.lsn    show the LSN of the last statement
.help   show this help
.quit   leave the shell
`

type session struct {
	client              *httpapi.Client
	db, branch, at, lsn string
}

func openSession(ctx context.Context, client *httpapi.Client, db, branch, at string) (*session, error) {
	s := &session{client: client, db: db, branch: branch, at: at}
	if _, err := s.query(ctx, "SELECT 1"); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *session) query(ctx context.Context, stmt string) (httpapi.Result, error) {
	resp, err := s.client.Query(ctx, s.db, s.branch, s.at, httpapi.Statement{SQL: stmt})
	if err != nil {
		return httpapi.Result{}, err
	}
	s.lsn = resp.Lsn
	return resp.Result, nil
}

func shell(ctx context.Context, in io.Reader, out io.Writer, s *session, interactive bool) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	pending := ""
	for {
		if interactive {
			if pending == "" {
				fmt.Fprint(out, "naon> ")
			} else {
				fmt.Fprint(out, "  ...> ")
			}
		}
		if !sc.Scan() {
			break
		}
		line := sc.Text()
		if pending == "" && strings.HasPrefix(strings.TrimSpace(line), ".") {
			switch strings.TrimSpace(line) {
			case ".quit", ".exit":
				return nil
			case ".lsn":
				fmt.Fprintln(out, s.lsn)
			case ".help":
				fmt.Fprint(out, shellHelp)
			default:
				fmt.Fprintf(out, "unknown command %s, try .help\n", strings.TrimSpace(line))
			}
			continue
		}
		var stmts []string
		stmts, pending = splitStatements(pending + line + "\n")
		for _, stmt := range stmts {
			if err := execute(ctx, out, s, stmt); err != nil {
				if !interactive {
					return err
				}
				fmt.Fprintln(out, "error:", err)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(pending) != "" {
		return execute(ctx, out, s, strings.TrimSpace(pending))
	}
	return nil
}

func splitStatements(s string) ([]string, string) {
	var stmts []string
	start := 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'' || c == '"' || c == '`' || c == '[':
			end := c
			if c == '[' {
				end = ']'
			}
			j := strings.IndexByte(s[i+1:], end)
			if j < 0 {
				return stmts, s[start:]
			}
			i += j + 1
		case c == '-' && strings.HasPrefix(s[i:], "--"):
			j := strings.IndexByte(s[i:], '\n')
			if j < 0 {
				return stmts, s[start:]
			}
			i += j
		case c == '/' && strings.HasPrefix(s[i:], "/*"):
			j := strings.Index(s[i+2:], "*/")
			if j < 0 {
				return stmts, s[start:]
			}
			i += j + 3
		case c == ';':
			if stmt := strings.TrimSpace(s[start:i]); stmt != "" {
				stmts = append(stmts, stmt)
			}
			start = i + 1
		}
	}
	if strings.TrimSpace(s[start:]) == "" {
		return stmts, ""
	}
	return stmts, s[start:]
}

func execute(ctx context.Context, out io.Writer, s *session, stmt string) error {
	res, err := s.query(ctx, stmt)
	if err != nil {
		return err
	}
	if len(res.Columns) > 0 {
		fmt.Fprintln(out, strings.Join(res.Columns, " | "))
	}
	for _, row := range res.Rows {
		fields := make([]string, len(row))
		for i, v := range row {
			fields[i] = format(v)
		}
		fmt.Fprintln(out, strings.Join(fields, " | "))
	}
	return nil
}

func format(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case httpapi.Blob:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}
