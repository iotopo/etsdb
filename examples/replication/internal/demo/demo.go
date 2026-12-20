// Package demo hosts the two executable nodes in the local replication example.
package demo

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/replication"
)

// Config gives each executable its own stable identity and bootstrap role.
// Persisted roles take precedence on restart, including after the switch.
type Config struct {
	NodeID       string
	InitialRole  replication.Role
	Data         string
	Listen       string
	AdvertiseURL string
	PrimaryURL   string
	SwitchAfter  time.Duration
	WriteEvery   time.Duration
}

func Main(cfg Config) {
	flag.StringVar(&cfg.Data, "data", cfg.Data, "node's independent data directory")
	flag.StringVar(&cfg.Listen, "listen", cfg.Listen, "management HTTP listen address")
	flag.StringVar(&cfg.AdvertiseURL, "advertise", cfg.AdvertiseURL, "node base URL reachable by its peer")
	if cfg.InitialRole == replication.RoleReplica {
		flag.StringVar(&cfg.PrimaryURL, "primary", cfg.PrimaryURL, "initial primary's base URL")
		flag.DurationVar(&cfg.SwitchAfter, "switch-after", cfg.SwitchAfter, "delay after first complete sync before planned promotion; 0 disables")
	}
	flag.DurationVar(&cfg.WriteEvery, "write-every", time.Second, "sample write interval while this node is serving")
	flag.Parse()
	logger := log.New(os.Stdout, "["+cfg.NodeID+"] ", log.LstdFlags|log.Lmicroseconds)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := Run(ctx, cfg, logger); err != nil {
		logger.Printf("stopped: %v", err)
		os.Exit(1)
	}
}

// Run keeps one Store and one Manager alive through both replication roles.
func Run(ctx context.Context, cfg Config, logger *log.Logger) error {
	if cfg.WriteEvery <= 0 || cfg.SwitchAfter < 0 {
		return fmt.Errorf("write-every must be positive and switch-after must not be negative")
	}
	// Bind synchronously so address conflicts are reported before starting workers.
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	return runNode(ctx, cfg, logger, listener)
}

func runNode(ctx context.Context, cfg Config, logger *log.Logger, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	db, err := etsdb.OpenOrCreate(cfg.Data, etsdb.Options{})
	if err != nil {
		return err
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			logger.Printf("close store: %v", err)
		}
	}()
	manager, err := replication.Start(ctx, db, replication.Options{
		NodeID: cfg.NodeID, InitialRole: cfg.InitialRole,
		InitialPrimaryURL: cfg.PrimaryURL, AdvertiseURL: cfg.AdvertiseURL,
		MaxPackageBytes: 8 << 20, StagingBudgetBytes: 256 << 20,
		RebuildBudgetBytes: 64 << 30, HistoryBudgetBytes: 8 << 30,
		HistoryIdleTimeout: 2 * time.Hour, MinFreeBytes: 512 << 20,
	})
	if err != nil {
		return err
	}
	defer func() {
		cancel()
		if err := manager.Close(); err != nil {
			logger.Printf("close replication manager: %v", err)
		}
	}()
	mux := http.NewServeMux()
	mux.Handle(replication.HTTPPathPrefix, manager.Handler())
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.Serve(listener) }()
	defer func() {
		shutdown, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
		}
	}()
	logger.Printf("started: listen=%s advertise=%s data=%s role=%s", listener.Addr(), cfg.AdvertiseURL, cfg.Data, manager.Status().Role)
	return runDemo(ctx, db, manager, cfg, logger, serverErrors)
}

func runDemo(ctx context.Context, db etsdb.Store, manager *replication.Manager, cfg Config, logger *log.Logger, serverErrors <-chan error) error {
	writes := time.NewTicker(cfg.WriteEvery)
	defer writes.Stop()
	observe := time.NewTicker(time.Second)
	defer observe.Stop()
	var switchAt time.Time
	var operationID, lastOperation, lastRole string
	// Only node2 schedules promotion. Once primary, restarting never switches again.
	autoSwitch := cfg.SwitchAfter > 0 && manager.Status().Role == replication.RoleReplica
	for {
		select {
		case <-ctx.Done():
			logger.Print("stopping")
			return nil
		case err := <-serverErrors:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case now := <-writes.C:
			// This check selects the active writer; Store still enforces fencing if
			// the role changes between checking status and writing a sample.
			if manager.Status().Serving {
				if err := writeSample(ctx, db, cfg.NodeID, now, logger); err != nil && !transitional(err) {
					return fmt.Errorf("write sample: %w", err)
				}
			}
		case now := <-observe.C:
			st := manager.Status()
			role := fmt.Sprintf("%s serving=%t primary=%s", st.Role, st.Serving, st.PrimaryURL)
			if role != lastRole {
				logger.Printf("role=%s", role)
				lastRole = role
			}
			logger.Printf("sync: position=%d history=%s can_promote=%t applying=%t full_required=%t last_sync=%s error=%q",
				st.Position, st.HistoryID, st.CanPromote, st.Applying, st.FullRequired, st.LastSyncAt.Format(time.RFC3339), st.LastError)
			if autoSwitch && st.Role == replication.RolePrimary {
				autoSwitch = false
			}
			if autoSwitch && st.CanPromote && st.Bound && !st.LastSyncAt.IsZero() {
				if switchAt.IsZero() {
					switchAt = now.Add(cfg.SwitchAfter)
					logger.Printf("initial sync complete; planned switch in %s", cfg.SwitchAfter)
				}
				if !now.Before(switchAt) {
					op, err := manager.ChangeRole(ctx, replication.RoleChange{
						Target: replication.RolePrimary, Mode: replication.Planned,
						RequestID: "demo-node1-to-node2:" + st.HistoryID, ExpectedHistory: st.HistoryID,
					})
					if err != nil {
						return fmt.Errorf("submit planned switch: %w", err)
					}
					operationID, autoSwitch = op.ID, false
					logger.Printf("planned switch submitted: operation=%s", op.ID)
				}
			}
			if operationID != "" {
				op, err := manager.Operation(operationID)
				if err != nil {
					return err
				}
				progress := fmt.Sprintf("state=%s phase=%s error=%q", op.State, op.Phase, op.Error)
				if progress != lastOperation {
					logger.Printf("planned switch: %s", progress)
					lastOperation = progress
				}
				if op.State == "completed" && op.Phase == "serving" && st.Serving {
					logger.Print("planned switch complete; node2 is serving, node1 repairs and follows automatically")
					operationID = ""
				}
			}
		}
	}
}

func transitional(err error) bool {
	return errors.Is(err, etsdb.ErrReplicaAccess) || errors.Is(err, etsdb.ErrStaleGeneration) || errors.Is(err, context.Canceled)
}

func writeSample(ctx context.Context, db etsdb.Store, node string, at time.Time, logger *log.Logger) error {
	// Reopen through the stable Store each time: a full rebuild replaces its
	// generation, which invalidates cached Database handles.
	app, err := db.CreateDatabaseIfNotExist(ctx, "replication_demo", etsdb.DatabaseOptions{})
	if err != nil {
		return err
	}
	if err := app.Write(ctx, "samples", map[string]string{"writer": node}, at,
		map[string]any{"value": at.UnixMilli()}); err != nil {
		return err
	}
	// After promotion node2's first log includes node1's replicated samples.
	var counts [2]int64
	for i, writer := range []string{"node1", "node2"} {
		counts[i], err = app.Count(ctx, &etsdb.Query{Table: "samples", Tags: map[string]string{"writer": writer}})
		if err != nil {
			return err
		}
	}
	logger.Printf("write: writer=%s at=%s rows(node1=%d node2=%d)", node, at.Format(time.RFC3339Nano), counts[0], counts[1])
	return nil
}
