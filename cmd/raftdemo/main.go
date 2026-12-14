// Command raftdemo runs a five-node Raft cluster in memory and shows what the
// algorithm actually does: elect a leader, replicate commands, then survive the
// leader disappearing.
//
//	go run ./cmd/raftdemo
package main

import (
	"fmt"
	"math/rand"
	"time"

	"miniraft/raft"
)

func main() {
	const size = 5
	net := raft.NewNetwork()
	nodes := make([]*raft.Node, 0, size)

	ids := make([]string, size)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}
	for i, id := range ids {
		peers := make([]string, 0, size-1)
		for j, other := range ids {
			if j != i {
				peers = append(peers, other)
			}
		}
		node := raft.New(raft.Config{
			ID:                 id,
			Peers:              peers,
			Transport:          net,
			HeartbeatTicks:     2,
			ElectionTimeoutMin: 10,
			ElectionTimeoutMax: 20,
			Rand:               rand.New(rand.NewSource(int64(i + 1))),
		})
		net.Add(node)
		nodes = append(nodes, node)
	}

	fmt.Printf("started %d nodes: %v\n\n", size, ids)

	leader := tickUntilLeader(nodes, 300)
	if leader == nil {
		fmt.Println("no leader elected - this should not happen")
		return
	}
	fmt.Printf("elected %s on term %d\n", leader.ID(), leader.Term())
	showState(nodes)

	commands := []string{"set x=1", "set y=2", "set z=3"}
	fmt.Printf("\nproposing %v to %s\n", commands, leader.ID())
	for _, command := range commands {
		index, ok := leader.Propose(command)
		if !ok {
			fmt.Printf("  proposal %q rejected: not the leader\n", command)
			continue
		}
		fmt.Printf("  %q written at log index %d\n", command, index)
	}
	runTicks(nodes, 40)
	fmt.Println("\nafter replication:")
	showState(nodes)

	fmt.Printf("\ncrashing %s\n", leader.ID())
	for _, node := range nodes {
		if node != leader {
			net.Block(leader.ID(), node.ID())
		}
	}
	survivors := make([]*raft.Node, 0, size-1)
	for _, node := range nodes {
		if node != leader {
			survivors = append(survivors, node)
		}
	}

	newLeader := tickUntilLeader(survivors, 400)
	if newLeader == nil {
		fmt.Println("no new leader - the cluster lost its majority")
		return
	}
	fmt.Printf("elected %s on term %d\n", newLeader.ID(), newLeader.Term())

	if _, ok := newLeader.Propose("set w=4"); !ok {
		fmt.Println("new leader rejected the proposal")
	}
	runTicks(survivors, 40)
	fmt.Println("\nfinal state (the crashed node still shows its last known view):")
	showState(nodes)
}

func runTicks(nodes []*raft.Node, ticks int) {
	for i := 0; i < ticks; i++ {
		for _, node := range nodes {
			node.Tick()
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func tickUntilLeader(nodes []*raft.Node, maxTicks int) *raft.Node {
	for i := 0; i < maxTicks; i++ {
		runTicks(nodes, 1)
		for _, node := range nodes {
			if node.State() == raft.Leader {
				return node
			}
		}
	}
	return nil
}

func showState(nodes []*raft.Node) {
	fmt.Printf("  %-4s %-10s %-5s %-8s %s\n", "node", "state", "term", "commit", "applied")
	for _, node := range nodes {
		fmt.Printf("  %-4s %-10s %-5d %-8d %v\n",
			node.ID(), node.State(), node.Term(), node.CommitIndex(), node.Applied())
	}
}
