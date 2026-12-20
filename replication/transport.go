package replication

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

// Native frames may travel over slow links. Bound inactivity, connection setup,
// and response headers, rather than imposing a total-copy/request duration.
func defaultHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = 10 * time.Second
	transport.ResponseHeaderTimeout = 30 * time.Second
	transport.IdleConnTimeout = 90 * time.Second
	return &http.Client{Transport: idleTransport{base: transport, idle: time.Minute}}
}

type idleTransport struct {
	base http.RoundTripper
	idle time.Duration
}

func (t idleTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(request.Context())
	timer := time.AfterFunc(t.idle, cancel)
	response, err := t.base.RoundTrip(request.Clone(ctx))
	if err != nil {
		timer.Stop()
		cancel()
		return nil, err
	}
	response.Body = &idleBody{ReadCloser: response.Body, timer: timer, cancel: cancel, idle: t.idle}
	return response, nil
}

type idleBody struct {
	io.ReadCloser
	mu     sync.Mutex
	closed bool
	timer  *time.Timer
	cancel context.CancelFunc
	idle   time.Duration
}

func (b *idleBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.mu.Lock()
		if !b.closed {
			b.timer.Reset(b.idle)
		}
		b.mu.Unlock()
	}
	return n, err
}
func (b *idleBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.timer.Stop()
	b.cancel()
	b.mu.Unlock()
	return b.ReadCloser.Close()
}
