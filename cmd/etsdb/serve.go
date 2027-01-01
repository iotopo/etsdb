package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/httpapi"
	"github.com/iotopo/etsdb/logger"
)

func runServe(ctx context.Context, args []string, out io.Writer) (err error) {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.SetOutput(out)
	dataDir := flags.String("data-dir", "./data/etsdb", "Store directory (created if missing)")
	addr := flags.String("addr", "127.0.0.1:8381", "HTTP listen address")
	stagingDir := flags.String("staging-dir", "", "HTTP backup/restore staging root (default: user cache, then system temporary directory)")
	shutdownTimeout := flags.Duration("shutdown-timeout", 30*time.Second, "Maximum wait for HTTP requests to finish on shutdown")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *dataDir == "" || *addr == "" || *shutdownTimeout <= 0 {
		return fmt.Errorf("serve requires non-empty --data-dir and --addr, a positive --shutdown-timeout, and no positional arguments")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()
	store, err := etsdb.OpenOrCreate(*dataDir, etsdb.Options{Logger: logger.SlogLogger{Logger: slog.Default()}})
	if err != nil {
		return fmt.Errorf("open Store: %w", err)
	}
	// Close storage only after the HTTP server has stopped accepting requests
	// and its graceful shutdown has finished. Use a fresh context on cancellation.
	defer func() { err = errors.Join(err, store.Close(context.Background())) }()
	handler, err := httpapi.NewHandler(store, httpapi.Options{UseBuiltinAuth: true, StagingDir: *stagingDir})
	if err != nil {
		return fmt.Errorf("create HTTP handler: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle(httpapi.PathPrefix, handler)
	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	if _, err := fmt.Fprintf(out, "ETSDB listening on http://%s%s\n", listener.Addr(), httpapi.PathPrefix); err != nil {
		return err
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	select {
	case err = <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()
	if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
		err = errors.Join(err, fmt.Errorf("shutdown HTTP server: %w", shutdownErr), server.Close())
	}
	return err
}
