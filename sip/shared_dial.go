package sip

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// dialGroup opens one connection for everybody who asks for it at the same time.
// It is singleflight.Group whose dial belongs to all of them and not to whoever has
// come first.
//
// With singleflight the dial ran with the context of the first request, and ended
// with it: a caller hanging up, or running out of his time, took down every call
// that had joined — each failed or went to the next route with its own time far from
// over. A new peer, and every peer of a node that has just taken over, starts with
// exactly this queue.
//
// The dial has a context of its own now. Everyone waits by his, and when the last
// one has left, the dial is given up: a request that comes later must not join it —
// the SYN is waiting out its back-off by then, seconds long, while a new one goes
// out at once.
type dialGroup struct {
	mu sync.Mutex
	m  map[string]*sharedDial
}

type sharedDial struct {
	done    chan struct{} // closed once conn and err are there
	conn    Connection
	err     error
	waiting int // under dialGroup.mu
	cancel  context.CancelCauseFunc
}

// do returns what dial returns; dial runs once for all who ask for key meanwhile.
// The error of a caller that leaves by its own context is that of the context.
func (g *dialGroup) do(ctx context.Context, key string, dial func(context.Context) (Connection, error)) (Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g.mu.Lock()
	d := g.m[key]
	if d == nil {
		own, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
		d = &sharedDial{done: make(chan struct{}), cancel: cancel}
		if g.m == nil {
			g.m = make(map[string]*sharedDial)
		}
		g.m[key] = d
		go func() {
			defer cancel(nil)
			d.conn, d.err = dial(own)
			if cause := context.Cause(own); cause != nil && d.err != nil && !errors.Is(d.err, cause) {
				d.err = fmt.Errorf("%w: %w", cause, d.err)
			}
			g.mu.Lock()
			g.forget(key, d)
			g.mu.Unlock()
			close(d.done)
		}()
	}
	d.waiting++
	g.mu.Unlock()

	select {
	case <-d.done:
		return d.conn, d.err
	case <-ctx.Done():
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if d.waiting--; d.waiting == 0 {
		g.forget(key, d)
		d.cancel(nil)
	}
	return nil, ctx.Err()
}

// forget takes d off its key, unless another dial is there by now. Under g.mu.
func (g *dialGroup) forget(key string, d *sharedDial) {
	if g.m[key] == d {
		delete(g.m, key)
	}
}

// drop gives up every dial in progress; those who wait for one get cause.
func (g *dialGroup) drop(cause error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for key, d := range g.m {
		delete(g.m, key)
		d.cancel(cause)
	}
}
