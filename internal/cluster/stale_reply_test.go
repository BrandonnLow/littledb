package cluster

import "testing"

// A slow reply can arrive after the leader has already sent a newer message.
// The leader must trust what the reply says, not assume it answers the newest
// message. Otherwise it counts entries the follower never stored and can commit
// a write without a majority.

// TestSendLoopIgnoresLateReplies sends entries 1-2 to follower 1, but the only
// reply waiting is an old one.
func TestSendLoopIgnoresLateReplies(t *testing.T) {
	tests := []struct {
		name  string
		late  Message
		match uint64 // how far the leader should believe follower 1 has stored
	}{
		{
			name:  "reply to an earlier, shorter message",
			late:  Message{Type: MsgAppendResponse, From: 1, Term: 2, Success: true, MatchIndex: 1},
			match: 1,
		},
		{
			name:  "reply from an older term",
			late:  Message{Type: MsgAppendResponse, From: 1, Term: 1, Success: true, MatchIndex: 2},
			match: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := NewChannelTransport()
			tr.Register(1) // nothing reads this inbox, so no new reply ever comes
			l := NewRaftLog()
			l.append(2, EntryData, []byte("a"))
			l.append(2, EntryData, []byte("b"))
			n := &Node{
				id:          0,
				peers:       []NodeID{1, 2},
				role:        Leader,
				currentTerm: 2,
				log:         l,
				transport:   tr,
				nextIndex:   map[NodeID]uint64{1: 1, 2: 1},
				matchIndex:  map[NodeID]uint64{1: 0, 2: 0},
			}
			replies := make(chan Message, 1)
			replies <- tt.late

			n.sendLoop(1, replies)

			if got := n.matchIndex[1]; got != tt.match {
				t.Errorf("matchIndex = %d, want %d", got, tt.match)
			}
			if n.commitIndex != tt.match {
				t.Errorf("commitIndex = %d, want %d", n.commitIndex, tt.match)
			}
		})
	}
}

// TestSendSnapshotIgnoresLateReplies is the same check for the snapshot path.
func TestSendSnapshotIgnoresLateReplies(t *testing.T) {
	tr := NewChannelTransport()
	c, err := NewWithTransportConfig(1, dirs(t, 1), testOpts(), tr, stableConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, k := range []string{"a", "b", "c"} {
		if err := c.Put([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	ld := c.Node(0)
	term := ld.termValue()

	tests := []struct {
		name  string
		peer  NodeID
		late  Message
		match uint64
	}{
		{
			name:  "reply to an earlier, smaller snapshot",
			peer:  8,
			late:  Message{Type: MsgInstallSnapshotResponse, From: 8, Term: term, Success: true, MatchIndex: 1},
			match: 1,
		},
		{
			name:  "reply to AppendEntries, not a snapshot",
			peer:  9,
			late:  Message{Type: MsgAppendResponse, From: 9, Term: term, Success: true, MatchIndex: 1},
			match: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr.Register(tt.peer)
			replies := make(chan Message, 1)
			replies <- tt.late

			ld.sendSnapshot(tt.peer, term, replies)

			ld.raftMu.Lock()
			got := ld.matchIndex[tt.peer]
			ld.raftMu.Unlock()
			if got != tt.match {
				t.Errorf("matchIndex = %d, want %d", got, tt.match)
			}
		})
	}
}
