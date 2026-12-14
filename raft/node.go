// Package raft implements the Raft consensus algorithm: leader election and
// log replication, with an in-memory transport so it can be tested and watched
// without a network.
//
// Raft's promise is that a cluster of 2f+1 nodes keeps working while any f
// nodes are down, and that every node applies the same commands in the same
// order. It gets there with three rules:
//
//  1. Terms are logical time. Every message carries a term; a node that sees a
//     higher term immediately becomes a follower. Two leaders cannot exist in
//     the same term because a node votes at most once per term.
//  2. A candidate needs a majority of votes, and only a node whose log is at
//     least as up to date as the voter's can get one. That is what stops a
//     node with stale data from becoming leader and overwriting committed work.
//  3. A leader replicates by sending the entries that follow a known-good
//     prefix (prevLogIndex/prevLogTerm). A follower that disagrees rejects, and
//     the leader steps back one entry and retries until the logs line up.
//
// The implementation is deliberately small: one file for the state machine, one
// for the fake network, no persistence and no snapshots. Those are the two
// pieces a real deployment adds, and leaving them out keeps the consensus logic
// readable.
package raft

import (
	"math/rand"
	"sync"
)

// State is a node's role.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Leader:
		return "leader"
	case Candidate:
		return "candidate"
	default:
		return "follower"
	}
}

// Entry is one command in the replicated log.
type Entry struct {
	Term    int
	Command string
}

// MessageType identifies an RPC.
type MessageType int

const (
	RequestVote MessageType = iota
	RequestVoteResponse
	AppendEntries
	AppendEntriesResponse
)

// Message is any RPC between two nodes. One struct with a type tag keeps the
// transport trivial; a real system would use protobuf and separate messages.
type Message struct {
	Type MessageType
	From string
	To   string
	Term int

	// RequestVote
	LastLogIndex int
	LastLogTerm  int
	Granted      bool

	// AppendEntries
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Entry
	LeaderCommit int
	Success      bool
	MatchIndex   int
}

// Transport delivers a message. Implementations must not block.
type Transport interface {
	Send(Message)
}

// Config builds a node.
type Config struct {
	ID        string
	Peers     []string // the other nodes, excluding ID
	Transport Transport

	HeartbeatTicks     int
	ElectionTimeoutMin int
	ElectionTimeoutMax int
	Rand               *rand.Rand
}

// Node is one Raft participant.
type Node struct {
	mu        sync.Mutex
	id        string
	peers     []string
	transport Transport
	rng       *rand.Rand

	state       State
	currentTerm int
	votedFor    string
	leaderID    string

	log         []Entry // log[0] is a sentinel: Term 0, empty command
	commitIndex int
	lastApplied int
	applied     []string

	nextIndex  map[string]int
	matchIndex map[string]int

	votes           int
	ticks           int
	heartbeatTicks  int
	electionTimeout int
	electionMin     int
	electionMax     int
}

// New creates a node in the follower state.
func New(cfg Config) *Node {
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 2
	}
	if cfg.ElectionTimeoutMin <= 0 {
		cfg.ElectionTimeoutMin = 10
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = cfg.ElectionTimeoutMin * 2
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewSource(1))
	}

	n := &Node{
		id:             cfg.ID,
		peers:          append([]string{}, cfg.Peers...),
		transport:      cfg.Transport,
		rng:            cfg.Rand,
		state:          Follower,
		log:            []Entry{{Term: 0}}, // sentinel keeps index arithmetic honest
		nextIndex:      map[string]int{},
		matchIndex:     map[string]int{},
		heartbeatTicks: cfg.HeartbeatTicks,
		electionMin:    cfg.ElectionTimeoutMin,
		electionMax:    cfg.ElectionTimeoutMax,
	}
	n.resetElectionTimeout()
	return n
}

// --- read-only accessors (safe to call from tests and the demo) -----------

func (n *Node) ID() string { return n.id }

func (n *Node) State() State {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state
}

func (n *Node) Term() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

func (n *Node) Leader() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

func (n *Node) CommitIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

func (n *Node) LastLogIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.log) - 1
}

// Log returns a copy of the log, sentinel included.
func (n *Node) Log() []Entry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]Entry{}, n.log...)
}

// Applied returns the commands this node has committed, in order.
func (n *Node) Applied() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string{}, n.applied...)
}

// --- the clock -------------------------------------------------------------

// Tick advances logical time by one. Tests and the demo drive it; a real node
// would call it from a timer.
func (n *Node) Tick() {
	n.mu.Lock()
	n.ticks++

	// A leader sends heartbeats and never times out.
	if n.state == Leader {
		if n.ticks < n.heartbeatTicks {
			n.mu.Unlock()
			return
		}
		n.ticks = 0
		messages := n.appendEntriesToAll()
		n.mu.Unlock()
		n.sendAll(messages)
		return
	}

	if n.ticks < n.electionTimeout {
		n.mu.Unlock()
		return
	}
	messages := n.becomeCandidate()
	n.mu.Unlock()
	n.sendAll(messages)
}

// --- message handling ------------------------------------------------------

// HandleMessage processes one RPC and sends any replies.
func (n *Node) HandleMessage(m Message) {
	n.mu.Lock()
	var out []Message
	switch m.Type {
	case RequestVote:
		out = append(out, n.handleRequestVote(m))
	case RequestVoteResponse:
		out = append(out, n.handleRequestVoteResponse(m)...)
	case AppendEntries:
		out = append(out, n.handleAppendEntries(m))
	case AppendEntriesResponse:
		out = append(out, n.handleAppendEntriesResponse(m)...)
	}
	n.mu.Unlock()
	n.sendAll(out)
}

func (n *Node) handleRequestVote(m Message) Message {
	reply := Message{Type: RequestVoteResponse, From: n.id, To: m.From, Term: n.currentTerm}

	if m.Term > n.currentTerm {
		n.becomeFollower(m.Term)
		reply.Term = n.currentTerm
	}
	if m.Term < n.currentTerm {
		return reply // a candidate from an older term gets nothing
	}
	// One vote per term: either nobody yet, or the same candidate asking again.
	if n.votedFor != "" && n.votedFor != m.From {
		return reply
	}
	// The voter's own log must not be ahead of the candidate's, or the
	// candidate could become leader and lose committed entries.
	if !n.logIsUpToDate(m.LastLogIndex, m.LastLogTerm) {
		return reply
	}

	n.votedFor = m.From
	n.ticks = 0 // somebody is trying to lead: give them time
	reply.Granted = true
	return reply
}

func (n *Node) handleRequestVoteResponse(m Message) []Message {
	if m.Term > n.currentTerm {
		n.becomeFollower(m.Term)
		return nil
	}
	if n.state != Candidate || m.Term != n.currentTerm || !m.Granted {
		return nil
	}

	n.votes++
	if n.votes <= len(n.peers)/2 {
		return nil // not a majority yet
	}
	n.becomeLeader()
	return n.appendEntriesToAll()
}

func (n *Node) handleAppendEntries(m Message) Message {
	reply := Message{Type: AppendEntriesResponse, From: n.id, To: m.From, Term: n.currentTerm}

	if m.Term < n.currentTerm {
		return reply // stale leader
	}
	n.becomeFollower(m.Term)
	n.leaderID = m.From
	n.ticks = 0 // heard from the leader: reset the election timer
	reply.Term = n.currentTerm

	// Does the entry before the new ones match ours?
	if m.PrevLogIndex > len(n.log)-1 {
		reply.MatchIndex = len(n.log) - 1
		return reply
	}
	if n.log[m.PrevLogIndex].Term != m.PrevLogTerm {
		reply.MatchIndex = m.PrevLogIndex - 1
		return reply
	}

	// Append, truncating any conflicting suffix. A conflict means our entry at
	// that index came from a different term, so it was never committed.
	for i, entry := range m.Entries {
		index := m.PrevLogIndex + 1 + i
		if index < len(n.log) {
			if n.log[index].Term != entry.Term {
				n.log = n.log[:index]
				n.log = append(n.log, entry)
			}
			continue
		}
		n.log = append(n.log, entry)
	}

	if m.LeaderCommit > n.commitIndex {
		last := m.PrevLogIndex + len(m.Entries)
		if m.LeaderCommit < last {
			last = m.LeaderCommit
		}
		if last > n.commitIndex {
			n.commitIndex = last
			n.applyCommitted()
		}
	}

	reply.Success = true
	reply.MatchIndex = len(n.log) - 1
	return reply
}

func (n *Node) handleAppendEntriesResponse(m Message) []Message {
	if m.Term > n.currentTerm {
		n.becomeFollower(m.Term)
		return nil
	}
	if n.state != Leader || m.Term != n.currentTerm {
		return nil
	}

	if m.Success {
		if m.MatchIndex > n.matchIndex[m.From] {
			n.matchIndex[m.From] = m.MatchIndex
		}
		n.nextIndex[m.From] = n.matchIndex[m.From] + 1
		n.advanceCommit()
		return nil
	}

	// The follower rejected: walk back one entry and try again. Using the
	// follower's own hint when it sends one would skip several rounds.
	if hint := m.MatchIndex + 1; hint > 0 && hint < n.nextIndex[m.From] {
		n.nextIndex[m.From] = hint
	} else if n.nextIndex[m.From] > 1 {
		n.nextIndex[m.From]--
	}
	return []Message{n.appendEntriesMessage(m.From)}
}

// --- proposing -------------------------------------------------------------

// Propose appends a command if this node is the leader. It returns the index the
// command was written at, and false when this node is not the leader (the caller
// should retry against the current leader).
func (n *Node) Propose(command string) (int, bool) {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return 0, false
	}
	entry := Entry{Term: n.currentTerm, Command: command}
	n.log = append(n.log, entry)
	index := len(n.log) - 1
	messages := n.appendEntriesToAll()
	n.mu.Unlock()
	n.sendAll(messages)
	return index, true
}

// --- state transitions -----------------------------------------------------

func (n *Node) becomeFollower(term int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
	}
	n.state = Follower
	n.votes = 0
}

func (n *Node) becomeCandidate() []Message {
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.votes = 1
	n.leaderID = ""
	n.resetElectionTimeout()

	// A cluster of one (or a node that already has a majority of one) wins its
	// own election immediately: there is nobody to wait for.
	if n.votes > len(n.peers)/2 {
		n.becomeLeader()
		return n.appendEntriesToAll()
	}

	messages := make([]Message, 0, len(n.peers))
	for _, peer := range n.peers {
		messages = append(messages, Message{
			Type:         RequestVote,
			From:         n.id,
			To:           peer,
			Term:         n.currentTerm,
			LastLogIndex: len(n.log) - 1,
			LastLogTerm:  n.log[len(n.log)-1].Term,
		})
	}
	return messages
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.id
	n.ticks = 0
	for _, peer := range n.peers {
		n.nextIndex[peer] = len(n.log)
		n.matchIndex[peer] = 0
	}
	// A leader commits an entry from its own term to prove it is current.
	n.log = append(n.log, Entry{Term: n.currentTerm, Command: ""})
	n.advanceCommit()
}

// advanceCommit moves commitIndex forward once a majority has replicated an
// entry from the current term.
func (n *Node) advanceCommit() {
	quorum := (len(n.peers)+1)/2 + 1
	for index := len(n.log) - 1; index > n.commitIndex; index-- {
		if n.log[index].Term != n.currentTerm {
			continue // only entries from this term may be committed by counting
		}
		replicated := 1 // the leader itself
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= index {
				replicated++
			}
		}
		if replicated >= quorum {
			n.commitIndex = index
			n.applyCommitted()
			return
		}
	}
}

func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		if n.lastApplied < len(n.log) && n.log[n.lastApplied].Command != "" {
			n.applied = append(n.applied, n.log[n.lastApplied].Command)
		}
	}
}

// --- helpers ---------------------------------------------------------------

func (n *Node) logIsUpToDate(index, term int) bool {
	lastIndex := len(n.log) - 1
	lastTerm := n.log[lastIndex].Term
	if term != lastTerm {
		return term > lastTerm
	}
	return index >= lastIndex
}

func (n *Node) resetElectionTimeout() {
	span := n.electionMax - n.electionMin
	n.electionTimeout = n.electionMin
	if span > 0 {
		n.electionTimeout += n.rng.Intn(span)
	}
	n.ticks = 0
}

func (n *Node) appendEntriesToAll() []Message {
	messages := make([]Message, 0, len(n.peers))
	for _, peer := range n.peers {
		messages = append(messages, n.appendEntriesMessage(peer))
	}
	return messages
}

// appendEntriesMessage builds the entries a peer is missing, starting from what
// we believe it already has.
func (n *Node) appendEntriesMessage(peer string) Message {
	next, ok := n.nextIndex[peer]
	if !ok || next < 1 {
		next = len(n.log)
	}
	if next > len(n.log) {
		next = len(n.log)
	}
	prevIndex := next - 1
	entries := append([]Entry{}, n.log[next:]...)

	return Message{
		Type:         AppendEntries,
		From:         n.id,
		To:           peer,
		Term:         n.currentTerm,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  n.log[prevIndex].Term,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
}

func (n *Node) sendAll(messages []Message) {
	for _, message := range messages {
		if n.transport != nil {
			n.transport.Send(message)
		}
	}
}
