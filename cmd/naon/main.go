package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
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

const usage = `usage: naon [-host url] <command>

  db create <name>
  db branch <name> <branch> [-from main] [-at lsn]
  db list
  db show <name>
  db url <name> [-branch main]
  db shell <name> [-branch main] [-at lsn]

-host defaults to NAON_HOST, or ` + defaultHost + ` when unset.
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
	host := global.String("host", envOr("NAON_HOST", defaultHost), "control plane URL")
	if err := global.Parse(args); err != nil {
		return fmt.Errorf("%w: %w", errUsage, err)
	}
	rest := global.Args()
	if len(rest) < 2 || rest[0] != "db" {
		return errUsage
	}
	client := httpapi.NewClient(*host)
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
		return cmdURL(client, rest[2:], out)
	case "shell":
		return cmdShell(ctx, client, rest[2:], in, out)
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
	return nil
}

func cmdBranch(ctx context.Context, client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("branch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	from := fs.String("from", defaultBranch, "parent branch")
	at := fs.String("at", "", "branch point LSN, default: parent's latest")
	pos, err := positional(fs, args, 2)
	if err != nil {
		return err
	}
	if err := checkLsn(*at); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	b, err := client.CreateBranch(ctx, pos[0], httpapi.CreateBranchRequest{Name: pos[1], From: *from, At: *at})
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "created branch %s from %s at %s\n", b.Name, b.Parent, b.Lsn)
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
			branches = append(branches, b.Name)
		}
		fmt.Fprintf(out, "%s\t%s\n", d.Name, strings.Join(branches, ", "))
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
	fmt.Fprintln(tw, "BRANCH\tPARENT\tFROM\tLAST RECORD\tON DISK\tIN S3\tCOMMITTED\tSAFEKEEPERS")
	for _, st := range sts {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d/%d\n", st.Name, dash(st.Parent), st.BranchLsn,
			dash(st.LastRecordLsn), dash(st.DiskConsistentLsn), dash(st.RemoteConsistentLsn), dash(st.CommitLsn),
			st.SafekeepersUp, st.Safekeepers)
	}
	return tw.Flush()
}

func cmdURL(client *httpapi.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("url", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	branch := fs.String("branch", defaultBranch, "branch")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, client.BranchURL(pos[0], *branch))
	return nil
}

func cmdShell(ctx context.Context, client *httpapi.Client, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("shell", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	branch := fs.String("branch", defaultBranch, "branch")
	at := fs.String("at", "", "read-only at this LSN")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	if err := checkLsn(*at); err != nil {
		return err
	}
	s, err := openSession(ctx, client, pos[0], *branch, *at)
	if err != nil {
		return err
	}
	interactive := isTerminal(in)
	if interactive {
		mode := "read-write"
		if *at != "" {
			mode = "read-only"
		}
		fmt.Fprintf(out, "%s/%s %s at %s, end statements with ; (.help for commands)\n", pos[0], *branch, mode, s.lsn)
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

func checkLsn(s string) error {
	if s == "" {
		return nil
	}
	if _, err := lsn.Parse(s); err != nil {
		return fmt.Errorf("%w: -at: %w", errUsage, err)
	}
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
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
