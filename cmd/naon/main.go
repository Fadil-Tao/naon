package main

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Fadil-Tao/naon/internal/controlplane/httpapi"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

const (
	defaultHost   = "http://localhost:8080"
	defaultBranch = "main"
)

const usage = `usage: naon [-host url] [-token t] <command>

  db create <name>
  db branch <name> <branch> [-from main] [-at when]
  db branch <name> <branch> -delete
  db list
  db show <name>
  db url <name> [-branch main]
  db gc <name> [-branch main] [-horizon bytes]
  db token <name>
  db drop <name> [-yes]
  db shell <name> [-branch main] [-at when]
  shell <url> [-at when]
  login [url]       check the admin token and save it with the url
  logout

-at takes an LSN (0/4220), a time ("2026-12-07 10:30", RFC 3339) or "15m ago";
a time means the last commit at or before it.
-token (or NAON_TOKEN) is the admin token, or a database token for shell.
Without either, the token saved by login is used for its own host only.
-host defaults to NAON_HOST, then the host saved by login, then
` + defaultHost + `. It must be a
hostname, not an IP: database URLs put the branch and name in front of it,
like http://preview--shop.localhost:8080.
`

var errUsage = errors.New("bad usage")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, os.Args[1:], os.Stdin, os.Stdout)
	if errors.Is(err, errUsage) {
		fmt.Fprint(os.Stderr, usage)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "naon:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	global := flag.NewFlagSet("naon", flag.ContinueOnError)
	global.SetOutput(io.Discard)
	hostFlag := global.String("host", "", "control plane URL")
	tokenFlag := global.String("token", "", "admin or database token")
	if err := global.Parse(args); err != nil {
		return fmt.Errorf("%w: %w", errUsage, err)
	}
	saved, err := loadLogin()
	if err != nil {
		return err
	}
	host := cmp.Or(*hostFlag, os.Getenv("NAON_HOST"), saved.Host, defaultHost)
	explicit := cmp.Or(*tokenFlag, os.Getenv("NAON_TOKEN"))
	token := cmp.Or(explicit, saved.tokenFor(host))

	rest := global.Args()
	if len(rest) >= 1 {
		switch rest[0] {
		case "login":
			return cmdLogin(ctx, host, explicit, rest[1:], in, out)
		case "logout":
			return cmdLogout(rest[1:], out)
		case "shell":
			return cmdShellURL(ctx, explicit, saved, rest[1:], in, out)
		}
	}
	if len(rest) < 2 || rest[0] != "db" {
		return errUsage
	}
	client := httpapi.NewClient(host, token)
	switch rest[1] {
	case "create":
		return cmdCreate(ctx, client, rest[2:], out)
	case "branch":
		return cmdBranch(ctx, client, rest[2:], out)
	case "list":
		return cmdList(ctx, client, rest[2:], out)
	case "show":
		return cmdShow(ctx, client, rest[2:], out)
	case "url":
		return cmdURL(host, rest[2:], out)
	case "gc":
		return cmdGC(ctx, client, rest[2:], out)
	case "shell":
		return cmdShell(ctx, host, token, rest[2:], in, out)
	case "token":
		return cmdToken(ctx, client, rest[2:], out)
	case "drop":
		return cmdDrop(ctx, client, rest[2:], in, out)
	}
	return errUsage
}

func cmdCreate(ctx context.Context, client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("create", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	d, err := client.CreateDatabase(ctx, pos[0])
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "created %s (tenant %s), branch %s at %s\n", d.Name, d.Tenant, d.Branches[0].Name, d.Branches[0].Lsn)
	if d.Token != "" {
		fmt.Fprintf(out, "token: %s (shown once, save it; naon db token %s makes a new one)\n", d.Token, d.Name)
	}
	return nil
}

func cmdDrop(ctx context.Context, client *httpapi.Client, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("drop", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	yes := fs.Bool("yes", false, "skip confirmation")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	name := pos[0]
	if !*yes {
		fmt.Fprintf(out, "drop %s and all its branches? this deletes the data. type the name to confirm: ", name)
		line, _ := bufio.NewReader(in).ReadString('\n')
		if strings.TrimSpace(line) != name {
			return errors.New("naon: not confirmed, nothing dropped")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := client.DropDatabase(ctx, name); err != nil {
		return err
	}
	fmt.Fprintf(out, "dropped %s\n", name)
	return nil
}

func cmdToken(ctx context.Context, client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("token", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	token, err := client.RotateToken(ctx, pos[0])
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "token: %s (the old token for %s no longer works)\n", token, pos[0])
	return nil
}

func cmdBranch(ctx context.Context, client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("branch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	from := fs.String("from", defaultBranch, "parent branch")
	at := fs.String("at", "", "branch point: LSN, time or \"15m ago\"; default: parent's latest")
	del := fs.Bool("delete", false, "delete the branch instead of creating it")
	pos, err := positional(fs, args, 2)
	if err != nil {
		return err
	}
	if *del {
		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		if err := client.DeleteBranch(ctx, pos[0], pos[1]); err != nil {
			return err
		}
		fmt.Fprintf(out, "deleted branch %s of %s\n", pos[1], pos[0])
		return nil
	}
	point, err := parseAt(*at, time.Now())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	b, err := client.CreateBranch(ctx, pos[0], httpapi.CreateBranchRequest{Name: pos[1], From: *from, At: point})
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "created branch %s from %s at %s", b.Name, b.Parent, b.Lsn)
	if point != "" && !strings.Contains(point, "/") {
		fmt.Fprintf(out, " (last commit at or before %s)", localTime(point))
	}
	fmt.Fprintln(out)
	return nil
}

func cmdList(ctx context.Context, client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if _, err := positional(fs, args, 0); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	dbs, err := client.Databases(ctx)
	if err != nil {
		return err
	}
	for _, d := range dbs {
		var branches []string
		for _, b := range d.Branches {
			name := b.Name
			if b.Deleting {
				name += " (deleting)"
			}
			branches = append(branches, name)
		}
		name := d.Name
		if d.Deleting {
			name += " (dropping)"
		}
		fmt.Fprintf(out, "%s\t%s\n", name, strings.Join(branches, ", "))
	}
	return nil
}

func cmdGC(ctx context.Context, client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("gc", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	branch := fs.String("branch", defaultBranch, "branch")
	horizon := fs.Int64("horizon", -1, "bytes of WAL history to keep, default: the pageserver's gc_horizon")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	var h *uint64
	if *horizon >= 0 {
		v := uint64(*horizon)
		h = &v
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	res, err := client.GC(ctx, pos[0], *branch, h)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "gc cutoff %s, removed %d layers\n", res.Cutoff, len(res.Removed))
	for _, name := range res.Removed {
		fmt.Fprintln(out, "  "+name)
	}
	return nil
}

func cmdShow(ctx context.Context, client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("show", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	sts, err := client.Status(ctx, pos[0])
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "BRANCH\tPARENT\tFROM\tLAST RECORD\tON DISK\tIN S3\tCOMMITTED\tSAFEKEEPERS\tHISTORY FROM\tLAST COMMIT")
	for _, st := range sts {
		name := st.Name
		if st.Deleting {
			name += " (deleting)"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d/%d\t%s\t%s\n", name, dash(st.Parent), st.BranchLsn,
			dash(st.LastRecordLsn), dash(st.DiskConsistentLsn), dash(st.RemoteConsistentLsn), dash(st.CommitLsn),
			st.SafekeepersUp, st.Safekeepers, dash(shortTime(st.OldestCommitTime)), dash(shortTime(st.LastCommitTime)))
	}
	return tw.Flush()
}

func databaseURL(host, db, branch string) (string, error) {
	u, err := url.Parse(host)
	if err != nil || u.Hostname() == "" {
		return "", fmt.Errorf("%w: bad host %q", errUsage, host)
	}
	if net.ParseIP(u.Hostname()) != nil {
		return "", fmt.Errorf("%w: host %q is an IP; database URLs need a hostname such as localhost or naon.internal", errUsage, host)
	}
	label := db
	if branch != defaultBranch {
		label = branch + "--" + db
	}
	u.Host = label + "." + u.Host
	u.Path, u.RawQuery = "", ""
	return u.String(), nil
}

func cmdURL(host string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("url", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	branch := fs.String("branch", defaultBranch, "branch")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	u, err := databaseURL(host, pos[0], *branch)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, u)
	return nil
}

func cmdShell(ctx context.Context, host, token string, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("shell", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	branch := fs.String("branch", defaultBranch, "branch")
	at := fs.String("at", "", "read-only at an LSN, time or \"15m ago\"")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	u, err := databaseURL(host, pos[0], *branch)
	if err != nil {
		return err
	}
	return startShell(ctx, u, *at, token, in, out)
}

func cmdShellURL(ctx context.Context, token string, saved savedLogin, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("shell", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	at := fs.String("at", "", "read-only at an LSN, time or \"15m ago\"")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	return startShell(ctx, pos[0], *at, cmp.Or(token, saved.tokenFor(pos[0])), in, out)
}

func startShell(ctx context.Context, u, at, token string, in io.Reader, out io.Writer) error {
	at, err := parseAt(at, time.Now())
	if err != nil {
		return err
	}
	s, err := openSession(ctx, u, at, token)
	if err != nil {
		return err
	}
	interactive := isTerminal(in)
	if interactive {
		signal.Reset(os.Interrupt)
		mode := "read-write"
		if at != "" {
			mode = "read-only"
		}
		point := s.Lsn()
		if ct := s.CommitTime(); ct != "" {
			point += " (commit at " + localTime(ct) + ")"
		}
		fmt.Fprintf(out, "%s %s at %s, end statements with ; (.help for commands)\n", u, mode, point)
	}
	return shell(ctx, in, out, s, interactive)
}

func positional(fs *flag.FlagSet, args []string, n int) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, fmt.Errorf("%w: %w", errUsage, err)
		}
		args = fs.Args()
		if len(args) == 0 {
			break
		}
		pos, args = append(pos, args[0]), args[1:]
	}
	if len(pos) != n {
		return nil, fmt.Errorf("%w: %s wants %d arguments, got %d", errUsage, fs.Name(), n, len(pos))
	}
	return pos, nil
}

// parseAt turns -at into what the server takes: an LSN as is, or a time as
// RFC 3339 in UTC. It accepts 0/4220, 2026-12-07T10:30:00+07:00,
// "2026-12-07 10:30" and "2026-12-07 10:30:05" in local time, and "15m ago".
func parseAt(s string, now time.Time) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", nil
	}
	if _, err := lsn.Parse(s); err == nil {
		return s, nil
	}
	if d, ok := strings.CutSuffix(s, " ago"); ok {
		dur, err := time.ParseDuration(strings.TrimSpace(d))
		if err != nil || dur < 0 {
			return "", fmt.Errorf("%w: -at %q: want a duration like 15m or 2h30m before \"ago\"", errUsage, s)
		}
		return now.Add(-dur).UTC().Format(time.RFC3339Nano), nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC().Format(time.RFC3339Nano), nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04:05", "2006-01-02T15:04"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.UTC().Format(time.RFC3339Nano), nil
		}
	}
	return "", fmt.Errorf("%w: -at %q: want an LSN (0/4220), a time (2026-12-07 10:30, RFC 3339) or \"15m ago\"", errUsage, s)
}

// localTime shows an RFC 3339 time in the local zone, to the second.
func localTime(s string) string {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return s
	}
	return t.Local().Format("2006-01-02 15:04:05 MST")
}

// shortTime shows an RFC 3339 time in the local zone, to the second, or "".
func shortTime(s string) string {
	if s == "" {
		return ""
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return s
	}
	return t.Local().Format("2006-01-02 15:04:05")
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func isTerminal(r io.Reader) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
