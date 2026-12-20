package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/iotopo/etsdb"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if e := run(ctx, os.Args[1:], os.Stdout); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: etsdb serve|backup|restore|token|auth|version; backup inspect|verify <path>; token generate; auth init|status|recover-admin")
	}
	printInfo := func(v any) error { enc := json.NewEncoder(out); enc.SetIndent("", "  "); return enc.Encode(v) }
	switch args[0] {
	case "version", "--version":
		return runVersion(args[1:], out)
	case "auth":
		return runAuth(ctx, args[1:], out)
	case "token":
		return runToken(args[1:], out)
	case "serve":
		return runServe(ctx, args[1:], out)
	case "backup":
		if len(args) > 1 && (args[1] == "inspect" || args[1] == "verify") {
			if len(args) != 3 {
				return fmt.Errorf("usage: etsdb backup %s <path>", args[1])
			}
			if args[1] == "verify" {
				if e := etsdb.VerifyBackup(ctx, args[2]); e != nil {
					return e
				}
				return printInfo(map[string]bool{"valid": true})
			}
			info, e := etsdb.InspectBackup(ctx, args[2])
			if e != nil {
				return e
			}
			return printInfo(info)
		}
		flags := flag.NewFlagSet("backup", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("data-dir", "", "database directory (must not be open by another process)")
		target := flags.String("out", "", "new backup file")
		database := flags.String("database", "", "database name")
		since := flags.String("since", "", "inclusive sampling-time bound (RFC3339)")
		until := flags.String("until", "", "exclusive sampling-time bound (RFC3339)")
		if e := flags.Parse(args[1:]); e != nil {
			return e
		}
		if flags.NArg() != 0 || *source == "" || *target == "" || *database == "" {
			return fmt.Errorf("backup requires --data-dir, --out and --database")
		}
		opts := etsdb.BackupOptions{}
		for _, bound := range []struct {
			name, value string
			target      **time.Time
		}{{"since", *since, &opts.Since}, {"until", *until, &opts.Until}} {
			if bound.value == "" {
				continue
			}
			t, err := time.Parse(time.RFC3339Nano, bound.value)
			if err != nil {
				return fmt.Errorf("--%s: %w", bound.name, err)
			}
			*bound.target = &t
		}
		info, e := etsdb.BackupOffline(ctx, *source, *target, *database, opts)
		if e != nil {
			return e
		}
		return printInfo(info)
	case "restore":
		flags := flag.NewFlagSet("restore", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("from", "", "backup file")
		target := flags.String("data-dir", "", "Store directory")
		database := flags.String("database", "", "name for the new database")
		rate := flags.Int64("bytes-per-second", 0, "import rate in bytes per second (default 64 MiB/s)")
		unlimited := flags.Bool("unlimited", false, "skip import rate limiting")
		if e := flags.Parse(args[1:]); e != nil {
			return e
		}
		if flags.NArg() != 0 || *source == "" || *target == "" || *database == "" {
			return fmt.Errorf("restore requires --from, --data-dir and --database")
		}
		store, e := etsdb.Open(*target, etsdb.Options{})
		if e != nil {
			return e
		}
		info, e := store.Restore(ctx, *source, *database, etsdb.RestoreOptions{
			BytesPerSecond: *rate,
			Unlimited:      *unlimited,
		})
		closeErr := store.Close(context.Background())
		if e == nil {
			e = closeErr
		}
		if e != nil {
			return e
		}
		return printInfo(info)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
