package failpoint

import (
	"context"
	"slices"
	"sync"
)

// Gate holds executions of a failpoint and releases them under the control of a test, one at a time
// or all at once. An execution is held from the moment it arrives until it is released, its context
// ends, or the failpoint is disabled or reconfigured.
type Gate struct {
	mu      sync.Mutex
	pending []*gateWaiter
	// changed is closed and replaced when an execution arrives or the gate closes. It wakes WaitN.
	changed chan struct{}
	// held is closed when the gate holds an execution or closes. It is nil until HeldCh needs it.
	held   chan struct{}
	closed bool
}

type gateWaiter struct {
	ctx    context.Context
	result chan error
}

// Wait waits until the gate holds an execution. It is WaitN with 1.
func (g *Gate) Wait(ctx context.Context) error {
	return g.WaitN(ctx, 1)
}

// WaitN waits until the gate holds at least n executions at the same time. Executions that were
// already released do not count. It returns ErrNotBlocking if the failpoint was disabled or
// reconfigured first, and ctx.Err() if ctx ends.
func (g *Gate) WaitN(ctx context.Context, n int) error {
	for {
		g.mu.Lock()
		switch {
		case len(g.pending) >= n:
			g.mu.Unlock()
			return nil
		case g.closed:
			g.mu.Unlock()
			return ErrNotBlocking
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()

		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Held returns how many executions the gate holds now.
func (g *Gate) Held() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.pending)
}

// HeldCh returns a channel for a select. It is closed once the gate holds an execution: at once if it
// holds one now or has closed, otherwise when the next execution arrives. Call HeldCh again to wait for
// another arrival after releasing.
func (g *Gate) HeldCh() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.pending) > 0 || g.closed {
		return closedChannel
	}
	if g.held == nil {
		g.held = make(chan struct{})
	}
	return g.held
}

var closedChannel = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// ReleaseOne releases the longest-waiting execution with err, or does nothing if none are waiting.
func (g *Gate) ReleaseOne(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.release(1, err)
}

// ReleaseAll releases all currently waiting executions with err. Future arrivals still block.
func (g *Gate) ReleaseAll(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.release(len(g.pending), err)
}

func (g *Gate) arrive(ctx context.Context) *gateWaiter {
	g.mu.Lock()
	defer g.mu.Unlock()
	w := &gateWaiter{
		ctx:    ctx,
		result: make(chan error, 1),
	}
	g.pending = append(g.pending, w)
	g.notify()
	return w
}

func (g *Gate) wait(w *gateWaiter) error {
	select {
	case err := <-w.result:
		return err
	case <-w.ctx.Done():
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if i := slices.Index(g.pending, w); i >= 0 {
		g.pending = slices.Delete(g.pending, i, i+1)
		return w.ctx.Err()
	}
	// Release published the result before removing the waiter from the queue.
	return <-w.result
}

func (g *Gate) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	g.notify()
	g.release(len(g.pending), nil)
}

func (g *Gate) notify() {
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
	if g.held != nil && (len(g.pending) > 0 || g.closed) {
		close(g.held)
		g.held = nil
	}
}

func (g *Gate) release(n int, err error) {
	for n > 0 && len(g.pending) > 0 {
		w := g.pending[0]
		if canceled := w.ctx.Err(); canceled != nil {
			w.result <- canceled
		} else {
			w.result <- err
			n--
		}
		g.pending[0] = nil
		g.pending = g.pending[1:]
	}
}
