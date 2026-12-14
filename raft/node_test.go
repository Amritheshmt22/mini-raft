package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// captureTransport records messages instead of delivering them, for the
// single-node unit tests where the exchange should be exact.
type captureTransport struct {
	mu   sync.Mutex
	msgs []Message
}

func (c *captureTransport) Send(m Message) {
	c.mu.Lock()
	c.msgs = append(c.msgs, m)
	c.mu.Unlock()
}

func (c *captureTransport) take() []Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.msgs
	c.msgs = nil
	return out
}

func testConfig(id string, peers []string, transport Transport, seed int64) Config {
	return Config{
		ID:                 id,
		Peers:              peers,
		Transport:          transport,
		HeartbeatTicks:     2,
		ElectionTimeoutMin: 10,
		ElectionTimeoutMax: 20,
		Rand:               rand.New(rand.NewSource(seed)),
	}
}

// cluster builds n connected nodes on an in-memory network.
func cluster(t *testing.T, n int) ([]*Node, *Network) {
	t.Helper()
	net := NewNetwork()
	nodes := make([]*Node, 0, n)
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}
	for i, id := range ids {
		peers := make([]string, 0, n-1)
		for j, other := range ids {
			if j != i {
				peers = append(peers, other)
			}
		}
		node := New(testConfig(id, peers, net, int64(i+1)))
		net.Add(node)
		nodes = append(nodes, node)
	}
	return nodes, net
}

// runTicks drives the cluster's clocks for a while.
func runTicks(nodes []*Node, ticks int) {
	for i := 0; i < ticks; i++ {
		for _, node := range nodes {
			node.Tick()
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func leaderOf(nodes []*Node) *Node {
	for _, node := range nodes {
		if node.State() == Leader {
			return node
		}
	}
	return nil
}

func countLeaders(nodes []*Node) int {
	count := 0
	for _, node := range nodes {
		if node.State() == Leader {
			count++
		}
	}
	return count
}

func TestSingleNodeBecomesLeader(t *testing.T) {
	net := NewNetwork()
	node := New(testConfig("solo", nil, net, 1))
	net.Add(node)

	for i := 0; i < 30 && node.State() != Leader; i++ {
		node.Tick()
	}
	if node.State() != Leader {
		t.Fatalf("single node did not become leader, state = %s", node.State())
	}
	if node.Term() != 1 {
		t.Fatalf("term = %d, want 1", node.Term())
	}
}

func TestClusterElectsExactlyOneLeader(t *testing.T) {
	nodes, net := cluster(t, 3)
	runTicks(nodes, 40)

	waitFor(t, "a leader", func() bool { return leaderOf(nodes) != nil })
	if got := countLeaders(nodes); got != 1 {
		t.Fatalf("%d leaders at once, want exactly 1", got)
	}
	if net.Sent() == 0 {
		t.Fatal("no messages were exchanged")
	}

	leader := leaderOf(nodes)
	for _, node := range nodes {
		if node.Leader() != leader.ID() && node.State() != Leader {
			// A follower may briefly not know the leader yet; ticking settles it.
			runTicks(nodes, 10)
			break
		}
	}
	for _, node := range nodes {
		if node.Term() != leader.Term() {
			t.Fatalf("%s is on term %d, leader on %d", node.ID(), node.Term(), leader.Term())
		}
	}
}

func TestLogReplication(t *testing.T) {
	nodes, _ := cluster(t, 3)
	runTicks(nodes, 40)
	waitFor(t, "a leader", func() bool { return leaderOf(nodes) != nil })
	leader := leaderOf(nodes)

	commands := []string{"set x=1", "set y=2", "set z=3"}
	for _, command := range commands {
		if _, ok := leader.Propose(command); !ok {
			t.Fatalf("leader %s rejected a proposal", leader.ID())
		}
	}
	runTicks(nodes, 30)

	for _, node := range nodes {
		applied := node.Applied()
		if len(applied) != len(commands) {
			t.Fatalf("%s applied %v, want %v", node.ID(), applied, commands)
		}
		for i := range commands {
			if applied[i] != commands[i] {
				t.Fatalf("%s applied %v, want %v", node.ID(), applied, commands)
			}
		}
		if node.CommitIndex() < len(commands) {
			t.Fatalf("%s commit index = %d, want at least %d", node.ID(), node.CommitIndex(), len(commands))
		}
	}
}

func TestFollowerRejectsStaleTerm(t *testing.T) {
	capture := &captureTransport{}
	node := New(testConfig("n1", []string{"n2"}, capture, 1))
	node.currentTerm = 5

	node.HandleMessage(Message{Type: RequestVote, From: "n2", To: "n1", Term: 3})
	replies := capture.take()
	if len(replies) != 1 {
		t.Fatalf("got %d replies, want 1", len(replies))
	}
	if replies[0].Granted {
		t.Fatal("a vote was granted to a candidate from an older term")
	}
	if replies[0].Term != 5 {
		t.Fatalf("reply term = %d, want 5 (the higher term)", replies[0].Term)
	}
}

func TestOneVotePerTerm(t *testing.T) {
	capture := &captureTransport{}
	node := New(testConfig("n1", []string{"n2", "n3"}, capture, 1))

	node.HandleMessage(Message{Type: RequestVote, From: "n2", To: "n1", Term: 1})
	node.HandleMessage(Message{Type: RequestVote, From: "n3", To: "n1", Term: 1})
	replies := capture.take()

	if len(replies) != 2 {
		t.Fatalf("got %d replies, want 2", len(replies))
	}
	if !replies[0].Granted {
		t.Error("the first candidate should get the vote")
	}
	if replies[1].Granted {
		t.Error("the second candidate in the same term must not get a vote")
	}
}

func TestStaleCandidateIsRefused(t *testing.T) {
	capture := &captureTransport{}
	node := New(testConfig("n1", []string{"n2"}, capture, 1))
	// Give the voter a log the candidate cannot match.
	node.log = append(node.log, Entry{Term: 3, Command: "committed-work"})

	node.HandleMessage(Message{
		Type: RequestVote, From: "n2", To: "n1", Term: 4,
		LastLogIndex: 0, LastLogTerm: 0, // an empty, stale log
	})
	replies := capture.take()
	if len(replies) != 1 || replies[0].Granted {
		t.Fatal("a candidate with a stale log must not get a vote")
	}
}

func TestConflictingEntryIsReplaced(t *testing.T) {
	capture := &captureTransport{}
	node := New(testConfig("n1", []string{"n2"}, capture, 1))

	// Leader term 1 writes "old" at index 1.
	node.HandleMessage(Message{
		Type: AppendEntries, From: "n2", To: "n1", Term: 1,
		PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []Entry{{Term: 1, Command: "old"}},
	})
	if got := node.Log()[1].Command; got != "old" {
		t.Fatalf("index 1 = %q, want old", got)
	}

	// A leader from term 2 replaces it.
	node.HandleMessage(Message{
		Type: AppendEntries, From: "n2", To: "n1", Term: 2,
		PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []Entry{{Term: 2, Command: "new"}},
	})
	log := node.Log()
	if len(log) != 2 {
		t.Fatalf("log length = %d, want 2", len(log))
	}
	if log[1].Command != "new" || log[1].Term != 2 {
		t.Fatalf("index 1 = %+v, want the term-2 entry", log[1])
	}
}

func TestHigherTermForcesStepDown(t *testing.T) {
	nodes, _ := cluster(t, 3)
	runTicks(nodes, 40)
	waitFor(t, "a leader", func() bool { return leaderOf(nodes) != nil })
	leader := leaderOf(nodes)

	// A message from a higher term arrives (a new election happened elsewhere).
	termBefore := leader.Term()
	leader.HandleMessage(Message{Type: RequestVote, From: "n99", To: leader.ID(), Term: termBefore + 7})

	if leader.State() == Leader {
		t.Fatal("the leader did not step down on seeing a higher term")
	}
	if leader.Term() != termBefore+7 {
		t.Fatalf("term = %d, want %d", leader.Term(), termBefore+7)
	}
}

func TestPartitionedNodeCannotBecomeLeader(t *testing.T) {
	nodes, net := cluster(t, 5)
	// Cut n5 off from everyone: it can campaign forever but never win.
	for _, node := range nodes[:4] {
		net.Block("n5", node.ID())
	}

	runTicks(nodes, 60)
	waitFor(t, "a leader", func() bool { return leaderOf(nodes) != nil })

	leader := leaderOf(nodes)
	if leader.ID() == "n5" {
		t.Fatal("the isolated node became leader, which should be impossible")
	}
	if got := countLeaders(nodes); got != 1 {
		t.Fatalf("%d leaders, want 1", got)
	}
}

func TestNonLeaderRejectsProposal(t *testing.T) {
	nodes, _ := cluster(t, 3)
	runTicks(nodes, 40)
	waitFor(t, "a leader", func() bool { return leaderOf(nodes) != nil })
	leader := leaderOf(nodes)

	for _, node := range nodes {
		if node == leader {
			continue
		}
		if _, ok := node.Propose("nope"); ok {
			t.Fatalf("%s accepted a proposal while it is %s", node.ID(), node.State())
		}
	}
}

func TestLeaderFailureTriggersNewElection(t *testing.T) {
	nodes, net := cluster(t, 5)
	runTicks(nodes, 40)
	waitFor(t, "a leader", func() bool { return leaderOf(nodes) != nil })
	first := leaderOf(nodes)
	firstTerm := first.Term()

	// The leader disappears: block it from everyone and stop its clock.
	for _, node := range nodes {
		if node != first {
			net.Block(first.ID(), node.ID())
		}
	}
	survivors := make([]*Node, 0, len(nodes)-1)
	for _, node := range nodes {
		if node != first {
			survivors = append(survivors, node)
		}
	}

	runTicks(survivors, 60)
	waitFor(t, "a new leader", func() bool { return leaderOf(survivors) != nil })

	second := leaderOf(survivors)
	if second.Term() <= firstTerm {
		t.Fatalf("new leader term %d is not above the old term %d", second.Term(), firstTerm)
	}

	// The survivors must still accept writes.
	if _, ok := second.Propose("after-failover"); !ok {
		t.Fatal("the new leader rejected a proposal")
	}
	runTicks(survivors, 30)
	waitFor(t, "replication after failover", func() bool {
		for _, node := range survivors {
			applied := node.Applied()
			if len(applied) == 0 || applied[len(applied)-1] != "after-failover" {
				return false
			}
		}
		return true
	})
}
