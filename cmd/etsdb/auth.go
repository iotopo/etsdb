package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/identity"
)

func runToken(args []string, out io.Writer) error {
	if len(args) != 1 || args[0] != "generate" {
		return fmt.Errorf("usage: etsdb token generate")
	}
	secret, _, err := identity.GenerateToken()
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, secret)
	return err
}
func runAuth(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: etsdb auth init|status|recover-admin --data-dir <path>")
	}
	command := args[0]
	if command != "init" && command != "status" && command != "recover-admin" {
		return fmt.Errorf("unknown auth command")
	}
	flags := flag.NewFlagSet("auth "+command, flag.ContinueOnError)
	flags.SetOutput(out)
	dir := flags.String("data-dir", "./data/etsdb", "Store directory (exclusive access required)")
	var name *string
	if command == "init" {
		name = flags.String("name", "admin", "Initial administrator name")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *dir == "" {
		return fmt.Errorf("auth requires a data directory and no positional arguments")
	}
	var store etsdb.Store
	var err error
	if command == "init" {
		store, err = etsdb.OpenOrCreate(*dir, etsdb.Options{})
	} else {
		store, err = etsdb.Open(*dir, etsdb.Options{})
	}
	if err != nil {
		return err
	}
	return func() (failure error) {
		defer func() { failure = errors.Join(failure, store.Close(context.Background())) }()
		manager, err := identity.Open(store)
		if err != nil {
			return err
		}
		switch command {
		case "status":
			required, err := manager.Required(ctx)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(out, "Authentication required: %t\n", required)
			return err
		default:
			var user identity.User
			var token identity.Token
			var secret string
			if command == "init" {
				secret, _, err = identity.GenerateToken()
				if err == nil {
					user, token, err = manager.Initialize(ctx, *name, secret)
				}
			} else {
				user, token, secret, err = manager.Recover(ctx)
			}
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(out, "User:       %s\nUser ID:    %s\nToken ID:   %s\nToken:      %s\n", user.Name, user.ID, token.ID, secret)
			return err
		}
	}()
}
