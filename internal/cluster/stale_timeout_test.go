package cluster

import "testing"

// TestStaleElectionTimeoutIsIgnored checks that a node does not start an election
// when its timer went off but was reset before it could act. This happens when
// the node votes for a candidate, or hears from the leader, at the same moment
// its timer goes off.
func TestStaleElectionTimeoutIsIgnored(t *testing.T) {
	nd, _ := makeVoter(t, nil) // a follower at term 2

	// The timer is reset, as it is when the node votes or hears from a leader.
	nd.resetElectionTimer()

	// The timer had already gone off and now gets its turn. It is out of date.
	nd.maybeStartElection(false)
	if nd.role != Follower || nd.currentTerm != 2 {
		t.Fatalf("started an election after the timer was reset: role=%v term=%d", nd.role, nd.currentTerm)
	}

	// A timeout with no reset still starts an election.
	nd.maybeStartElection(false)
	if nd.role != Candidate || nd.currentTerm != 3 {
		t.Fatalf("did not start an election on a real timeout: role=%v term=%d", nd.role, nd.currentTerm)
	}
}
