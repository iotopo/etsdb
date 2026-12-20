package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/httpapi"
	"github.com/iotopo/etsdb/logger"
)

func main() {
	// Create a context that cancels on SIGINT or SIGTERM
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		dataDir   = flag.String("data-dir", "./data/http", "Database directory")
		precision = flag.String("precision", "ms", "Timestamp precision: ns, us, ms, or s")
		addr      = flag.String("addr", ":8080", "HTTP listen address")
	)
	flag.Parse()

	// The HTTP host owns configuration and logging; the database reads no files.
	engine, err := etsdb.OpenOrCreate(*dataDir, etsdb.Options{Logger: logger.SlogLogger{Logger: slog.Default()}})
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close(context.Background())
	_, err = engine.CreateDatabaseIfNotExist(ctx, "http", etsdb.DatabaseOptions{Precision: etsdb.TimestampPrecision(*precision)})
	if err != nil {
		log.Fatalf("failed to create point store: %v", err)
	}

	// The host owns networking and middleware; ETSDB provides the handler.
	mux := http.NewServeMux()
	handler, err := httpapi.NewHandler(engine, httpapi.Options{})
	if err != nil {
		log.Fatal(err)
	}
	mux.Handle(httpapi.PathPrefix, handler)
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	serverErr := make(chan error, 1)
	go func() {
		log.Printf("ETSDB HTTP example listening on %s", *addr)
		serverErr <- srv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("server error: %v", err)
		}
	}
	log.Println("shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown error: %v", err)
	}

	log.Println("shutdown complete")
}
