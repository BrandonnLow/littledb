package cluster

import (
	"testing"
	"time"
)

// TestLateRepliesDoNotBlockNode sends a follower replies that it isn't waiting
// for. This happens when a leader steps down while replies from a slow node are
// still on the way. The node must carry on handling messages.
func TestLateRepliesDoNotBlockNode(t *testing.T) {
	c := newCluster(t, 3)
	defer c.Close()

	for i := 0; i < 3; i++ {
		reply := Message{Type: MsgAppendResponse, From: 2, Term: 1, Success: true}
		if err := c.transport.Send(1, reply); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := c.Quiesce(3 * time.Second); err != nil {
		t.Fatalf("node 1 stopped handling messages: %v", err)
	}
}
