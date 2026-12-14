package raft

import (
	"sync"
)

// Network is an in-memory transport: a registry of nodes plus a delivery
// method. Delivery happens on its own goroutine so a node handling a message
// never blocks the sender - the same shape as a real network, and it means a
// slow node cannot deadlock the cluster.
//
// It also counts deliveries, which the tests use to prove messages were
// actually exchanged rather than the test passing by accident.
type Network struct {
	mu    sync.Mutex
	nodes map[string]*Node
	sent  int
	// Dropped lets a test simulate a partition by refusing traffic between
	// pairs of nodes.
	blocked map[[2]string]bool
}

// NewNetwork builds an empty network.
func NewNetwork() *Network {
	return &Network{nodes: map[string]*Node{}, blocked: map[[2]string]bool{}}
}

// Add registers a node so messages can reach it.
func (net *Network) Add(node *Node) {
	net.mu.Lock()
	net.nodes[node.ID()] = node
	net.mu.Unlock()
}

// Block makes delivery between a and b fail in both directions.
func (net *Network) Block(a, b string) {
	net.mu.Lock()
	net.blocked[[2]string{a, b}] = true
	net.blocked[[2]string{b, a}] = true
	net.mu.Unlock()
}

// Unblock restores delivery between a and b.
func (net *Network) Unblock(a, b string) {
	net.mu.Lock()
	delete(net.blocked, [2]string{a, b})
	delete(net.blocked, [2]string{b, a})
	net.mu.Unlock()
}

// Send implements Transport.
func (net *Network) Send(message Message) {
	net.mu.Lock()
	target, ok := net.nodes[message.To]
	partitioned := net.blocked[[2]string{message.From, message.To}]
	net.sent++
	net.mu.Unlock()

	if !ok || partitioned {
		return
	}
	go target.HandleMessage(message)
}

// Sent reports how many messages have been handed to the network.
func (net *Network) Sent() int {
	net.mu.Lock()
	defer net.mu.Unlock()
	return net.sent
}
