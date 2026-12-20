package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iotopo/etsdb/replication"
)

// Exercise the example's real hosts, scheduled promotion, business writers,
// automatic old-primary repair, and restart using the same persisted roots.
func TestDemoPlannedSwitchAndRestart(t *testing.T) {
	root := t.TempDir()
	listen1, listen2 := demoListener(t, "127.0.0.1:0"), demoListener(t, "127.0.0.1:0")
	url1, url2 := "http://"+listen1.Addr().String(), "http://"+listen2.Addr().String()
	cfg1 := Config{
		NodeID: "node1", InitialRole: replication.RolePrimary, Data: filepath.Join(root, "node1"),
		AdvertiseURL: url1, WriteEvery: 100 * time.Millisecond,
	}
	cfg2 := Config{
		NodeID: "node2", InitialRole: replication.RoleReplica, Data: filepath.Join(root, "node2"),
		AdvertiseURL: url2, PrimaryURL: url1, WriteEvery: 100 * time.Millisecond, SwitchAfter: 2 * time.Second,
	}
	client := &http.Client{Timeout: time.Second}
	// The replica may start first; an unavailable primary must not trigger promotion.
	logs2, stop2 := startDemo(t, cfg2, listen2)
	waitDemo(t, func() bool {
		st, err := demoStatus(client, url2)
		return err == nil && st.Role == replication.RoleReplica && !st.Bound && !st.Serving
	})
	logs1, stop1 := startDemo(t, cfg1, listen1)
	waitDemo(t, func() bool {
		return strings.Contains(logs2.String(), "initial sync complete; planned switch in 2s")
	})
	if st, err := demoStatus(client, url2); err != nil || st.Role != replication.RoleReplica {
		t.Fatalf("promotion did not wait for delay: status=%+v err=%v", st, err)
	}
	var promoted replication.Status
	waitDemo(t, func() bool {
		st, err := demoStatus(client, url2)
		promoted = st
		return err == nil && st.Role == replication.RolePrimary && st.Serving
	})
	// New-primary writes must see both the old primary's replicated samples and
	// new samples; checking only role labels would miss an empty replacement DB.
	writesBoth := regexp.MustCompile(`write: writer=node2 .*rows\(node1=[1-9][0-9]* node2=[1-9][0-9]*\)`)
	waitDemo(t, func() bool {
		return writesBoth.MatchString(logs2.String()) && strings.Contains(logs2.String(), "planned switch complete;")
	})
	waitDemo(t, func() bool {
		st, err := demoStatus(client, url1)
		return err == nil && st.Role == replication.RoleReplica && !st.Serving && st.CanPromote &&
			st.PrimaryURL == url2 && st.HistoryID == promoted.HistoryID && st.Position > promoted.Position
	})
	stop1()
	stop2()
	if strings.Contains(logs1.String(), "write: writer=node2") {
		t.Fatal("node1 used the wrong writer identity")
	}

	// Bootstrap options still say primary/replica; persisted roles must win.
	_, stop1 = startDemo(t, cfg1, demoListener(t, strings.TrimPrefix(url1, "http://")))
	logs2, stop2 = startDemo(t, cfg2, demoListener(t, strings.TrimPrefix(url2, "http://")))
	waitDemo(t, func() bool {
		a, ea := demoStatus(client, url1)
		b, eb := demoStatus(client, url2)
		return ea == nil && eb == nil && a.Role == replication.RoleReplica && !a.Serving &&
			b.Role == replication.RolePrimary && b.Serving && b.HistoryID == promoted.HistoryID && writesBoth.MatchString(logs2.String())
	})
	stop1()
	stop2()
	if strings.Contains(logs2.String(), "planned switch submitted:") {
		t.Fatal("restarted primary scheduled a second switch")
	}
}

type demoLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *demoLog) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *demoLog) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func demoListener(t *testing.T, addr string) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func startDemo(t *testing.T, cfg Config, listener net.Listener) (*demoLog, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	logs := &demoLog{}
	finished := make(chan error, 1)
	go func() { finished <- runNode(ctx, cfg, log.New(logs, "", 0), listener) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-finished:
				if err != nil {
					t.Errorf("%s stopped: %v", cfg.NodeID, err)
				}
			case <-time.After(15 * time.Second):
				t.Errorf("%s did not stop", cfg.NodeID)
			}
		})
	}
	t.Cleanup(func() {
		stop()
		if t.Failed() {
			t.Logf("%s logs:\n%s", cfg.NodeID, logs.String())
		}
	})
	return logs, stop
}

func demoStatus(client *http.Client, url string) (replication.Status, error) {
	var status replication.Status
	resp, err := client.Get(url + replication.HTTPPathPrefix + "status")
	if err != nil {
		return status, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return status, fmt.Errorf("status: %s", resp.Status)
	}
	err = json.NewDecoder(resp.Body).Decode(&status)
	return status, err
}

func waitDemo(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for demo")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
