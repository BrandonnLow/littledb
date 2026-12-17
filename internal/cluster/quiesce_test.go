package cluster

import (
	"testing"
	"time"
)

// TestQuiesceWithoutLeader checks that Quiesce notices a node that is behind even
// when there is no leader at that moment, for example during an election.
func TestQuiesceWithoutLeader(t *testing.T) {
	const n = 3
	pt := newPartitionTransport()
	c, err := NewWithTransportConfig(n, dirs(t, n), testOpts(), pt, stableConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Node 1 leads and commits a write that node 0 does not receive.
	if err := c.TransferLeadership(1); err != nil {
		t.Fatal(err)
	}
	pt.disconnect(0)
	if err := c.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}

	// Now nobody leads.
	nd := c.Node(1)
	nd.raftMu.Lock()
	nd.role = Follower
	nd.raftMu.Unlock()

	if err := c.Quiesce(200 * time.Millisecond); err == nil {
		t.Fatal("Quiesce returned while node 0 was still behind")
	}
}
