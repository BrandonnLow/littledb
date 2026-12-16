package cluster

import (
	"errors"
	"testing"
)

// directTransport connects a leader to one follower by calling it directly. It
// gives up after 10 messages, so a pair that never agrees can't loop forever.
type directTransport struct {
	follower *Node
	replies  chan Message
	sent     int
}

func (d *directTransport) Register(NodeID)             {}
func (d *directTransport) Inbox(NodeID) <-chan Message { return nil }

func (d *directTransport) Send(to NodeID, m Message) error {
	if to != d.follower.id {
		d.replies <- m
		return nil
	}
	if d.sent++; d.sent > 10 {
		return errors.New("too many messages")
	}
	d.follower.handleAppendEntries(m)
	return nil
}

// TestFollowerWithWrongEntriesCatchesUp checks that a follower holding entries
// from an old leader ends up with the same log as the new leader.
func TestFollowerWithWrongEntriesCatchesUp(t *testing.T) {
	// Each number is the term of one log entry.
	leaderTerms := []uint64{1, 1, 3}
	tests := []struct {
		name     string
		follower []uint64
	}{
		{"follower log is shorter", []uint64{1}},
		{"same length, last entry wrong", []uint64{1, 1, 2}},
		{"same length, several entries wrong", []uint64{2, 2, 2}},
		{"follower log is longer", []uint64{1, 1, 2, 2, 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			newLog := func(terms []uint64) *RaftLog {
				l := NewRaftLog()
				for _, term := range terms {
					l.append(term, EntryData, []byte("x"))
				}
				return l
			}
			follower := &Node{id: 1, currentTerm: 3, log: newLog(tt.follower)}
			tr := &directTransport{follower: follower, replies: make(chan Message, 1)}
			follower.transport = tr
			leader := &Node{
				id:          0,
				peers:       []NodeID{1},
				role:        Leader,
				currentTerm: 3,
				log:         newLog(leaderTerms),
				transport:   tr,
				nextIndex:   map[NodeID]uint64{1: uint64(len(leaderTerms)) + 1},
				matchIndex:  map[NodeID]uint64{1: 0},
			}

			leader.sendLoop(1, tr.replies)

			if got, want := follower.log.lastIndex(), leader.log.lastIndex(); got != want {
				t.Fatalf("follower has %d entries, want %d", got, want)
			}
			for i, want := range leaderTerms {
				if got := follower.log.term(uint64(i) + 1); got != want {
					t.Errorf("entry %d is from term %d, want %d", i+1, got, want)
				}
			}
		})
	}
}
