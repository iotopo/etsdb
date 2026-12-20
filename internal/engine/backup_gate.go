package engine

import (
	"context"
	"sync"
)

// changeGate is a writer-preferring, cancellable Database-level read/write gate.
// Shared admission covers a complete logical mutation, never nested helpers.
type changeGate struct {
	parent *changeGate

	mu               sync.Mutex
	readers, waiting int
	exclusive        bool
	changed          chan struct{}
}

func (g *changeGate) signal() {
	if g.changed != nil {
		close(g.changed)
	}
	g.changed = make(chan struct{})
}
func (g *changeGate) enter(ctx context.Context, exclusive bool) (func(), error) {
	if g.parent == nil {
		return g.enterLocal(ctx, exclusive)
	}
	leaveParent, err := g.parent.enter(ctx, false)
	if err != nil {
		return nil, err
	}
	leave, err := g.enterLocal(ctx, exclusive)
	if err != nil {
		leaveParent()
		return nil, err
	}
	return func() { leave(); leaveParent() }, nil
}
func (g *changeGate) enterLocal(ctx context.Context, exclusive bool) (func(), error) {
	g.mu.Lock()
	if exclusive {
		g.waiting++
	}
	for {
		if e := ctx.Err(); e != nil {
			if exclusive {
				g.waiting--
				g.signal()
			}
			g.mu.Unlock()
			return nil, e
		}
		if !g.exclusive && ((exclusive && g.readers == 0) || (!exclusive && g.waiting == 0)) {
			if exclusive {
				g.waiting--
				g.exclusive = true
			} else {
				g.readers++
			}
			g.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					g.mu.Lock()
					if exclusive {
						g.exclusive = false
					} else {
						g.readers--
					}
					g.signal()
					g.mu.Unlock()
				})
			}, nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		ch := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-ch:
		}
		g.mu.Lock()
	}
}
