package main

import (
	"bufio"
	"database/sql"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

const shellHelp = `.lsn    show this session's LSN
.help   show this help
.quit   leave the shell
`

func shell(in io.Reader, out io.Writer, db *sql.DB, at func() lsn.Lsn, interactive bool) error {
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
				fmt.Fprintln(out, at())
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
			if err := execute(out, db, stmt); err != nil {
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
		return execute(out, db, strings.TrimSpace(pending))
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

func execute(out io.Writer, db *sql.DB, stmt string) error {
	rows, err := db.Query(stmt)
	if err != nil {
		return err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	if len(cols) > 0 {
		fmt.Fprintln(out, strings.Join(cols, " | "))
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		fields := make([]string, len(vals))
		for i, v := range vals {
			fields[i] = format(v)
		}
		fmt.Fprintln(out, strings.Join(fields, " | "))
	}
	return rows.Err()
}

func format(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func sorted(s []string) []string {
	slices.Sort(s)
	return s
}
