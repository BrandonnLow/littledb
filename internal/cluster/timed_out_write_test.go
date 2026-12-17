package cluster

import (
	"sync/atomic"
	"testing"

	"github.com/BrandonnLow/littledb/internal/lincheck"
)

// TestTimedOutWriteIsNotRetried checks the test client itself. A write that times
// out may still commit later. If the client tried it again, the write could happen
// twice while the history shows it once.
func TestTimedOutWriteIsNotRetried(t *testing.T) {
	c := newCluster(t, 3)
	defer c.Close()

	stuck := make(chan struct{}) // nothing arrives on it, so every try waits here
	defer close(stuck)

	h := &history{}
	cl := &client{c: c, h: h}
	var tries atomic.Int32
	cl.write(lincheck.Put, "k", "v", func(*Node) error {
		tries.Add(1)
		<-stuck
		return nil
	})

	if got := tries.Load(); got != 1 {
		t.Errorf("the write was tried %d times, want 1", got)
	}
	ops := h.snapshot()
	if len(ops) != 1 || ops[0].Return != lincheck.Infinity {
		t.Errorf("history = %+v, want one write with an unknown outcome", ops)
	}
}
