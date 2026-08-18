package main

import (
	"fmt"
	"math/rand"
	"sort"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

type Entry struct {
	Term int
	Cmd  string
}

type Message struct {
	From, To, Term int
	Kind           string
	VoteGranted    bool
	PrevIndex      int
	PrevTerm       int
	Entries        []Entry
	LeaderCommit   int
	Success        bool
	MatchIndex     int
}

type Node struct {
	id          int
	role        Role
	term        int
	votedFor    int
	log         []Entry
	commitIndex int
	votes       map[int]bool
	nextIndex   []int
	matchIndex  []int
	timeout     int
	alive       bool
}

type Network struct {
	nodes     []*Node
	queue     []Message
	dropRate  float64
	delayMax  int
	delayed   map[int][]Message
	time      int
	rng       *rand.Rand
	leaderLog []string
}
func NewNetwork(n int, drop float64, seed int64) *Network {
	net := &Network{dropRate: drop, delayMax: 5, delayed: map[int][]Message{}, rng: rand.New(rand.NewSource(seed))}
	for i := 0; i < n; i++ {
		nd := &Node{id: i, votedFor: -1, votes: map[int]bool{}, alive: true}
		nd.timeout = 10 + net.rng.Intn(10)
		nd.nextIndex = make([]int, n)
		nd.matchIndex = make([]int, n)
		net.nodes = append(net.nodes, nd)
	}
	return net
}

func (net *Network) send(m Message) {
	if net.rng.Float64() < net.dropRate {
		return
	}
	d := net.time + 1 + net.rng.Intn(net.delayMax)
	net.delayed[d] = append(net.delayed[d], m)
}

func (net *Network) broadcast(from int, make_ func(to int) Message) {
	for _, nd := range net.nodes {
		if nd.id != from {
			net.send(make_(nd.id))
		}
	}
}

func (net *Network) startElection(nd *Node) {
	nd.role = Candidate
	nd.term++
	nd.votedFor = nd.id
	nd.votes = map[int]bool{nd.id: true}
	nd.timeout = 10 + net.rng.Intn(10)
	lastIdx := len(nd.log) - 1
	lastTerm := 0
	if lastIdx >= 0 {
		lastTerm = nd.log[lastIdx].Term
	}
	net.broadcast(nd.id, func(to int) Message {
		return Message{From: nd.id, To: to, Term: nd.term, Kind: "RequestVote", PrevIndex: lastIdx, PrevTerm: lastTerm}
	})
}

func (net *Network) handleVoteReq(nd *Node, m Message) {
	if m.Term > nd.term {
		nd.term, nd.role, nd.votedFor = m.Term, Follower, -1
	}
	granted := false
	lastIdx := len(nd.log) - 1
	lastTerm := 0
	if lastIdx >= 0 {
		lastTerm = nd.log[lastIdx].Term
	}
	upToDate := m.PrevTerm > lastTerm || (m.PrevTerm == lastTerm && m.PrevIndex >= lastIdx)
	if m.Term == nd.term && (nd.votedFor == -1 || nd.votedFor == m.From) && upToDate {
		granted = true
		nd.votedFor = m.From
		nd.timeout = 10 + net.rng.Intn(10)
	}
	net.send(Message{From: nd.id, To: m.From, Term: nd.term, Kind: "Vote", VoteGranted: granted})
}

func (net *Network) handleVote(nd *Node, m Message) {
	if nd.role != Candidate || m.Term != nd.term || !m.VoteGranted {
		return
	}
	nd.votes[m.From] = true
	if len(nd.votes)*2 > len(net.nodes) {
		nd.role = Leader
		net.leaderLog = append(net.leaderLog, fmt.Sprintf("t=%d node %d becomes leader term %d", net.time, nd.id, nd.term))
		for i := range nd.nextIndex {
			nd.nextIndex[i] = len(nd.log)
			nd.matchIndex[i] = -1
		}
	}
}

func (net *Network) heartbeat(nd *Node) {
	for _, peer := range net.nodes {
		if peer.id == nd.id {
			continue
		}
		ni := nd.nextIndex[peer.id]
		prevIdx := ni - 1
		prevTerm := 0
		if prevIdx >= 0 && prevIdx < len(nd.log) {
			prevTerm = nd.log[prevIdx].Term
		}
		ents := []Entry{}
		if ni < len(nd.log) {
			ents = append(ents, nd.log[ni:]...)
		}
		net.send(Message{From: nd.id, To: peer.id, Term: nd.term, Kind: "Append", PrevIndex: prevIdx, PrevTerm: prevTerm, Entries: ents, LeaderCommit: nd.commitIndex})
	}
}

func (net *Network) handleAppend(nd *Node, m Message) {
	if m.Term < nd.term {
		net.send(Message{From: nd.id, To: m.From, Term: nd.term, Kind: "AppendReply", Success: false})
		return
	}
	nd.term = m.Term
	nd.role = Follower
	nd.timeout = 10 + net.rng.Intn(10)
	ok := m.PrevIndex < 0 || (m.PrevIndex < len(nd.log) && nd.log[m.PrevIndex].Term == m.PrevTerm)
	if ok {
		nd.log = append(nd.log[:m.PrevIndex+1], m.Entries...)
		if m.LeaderCommit > nd.commitIndex {
			nd.commitIndex = min(m.LeaderCommit, len(nd.log)-1)
		}
	}
	net.send(Message{From: nd.id, To: m.From, Term: nd.term, Kind: "AppendReply", Success: ok, MatchIndex: len(nd.log) - 1})
}

func (net *Network) handleAppendReply(nd *Node, m Message) {
	if nd.role != Leader {
		return
	}
	if m.Term > nd.term {
		nd.term, nd.role, nd.votedFor = m.Term, Follower, -1
		return
	}
	if m.Success {
		nd.matchIndex[m.From] = m.MatchIndex
		nd.nextIndex[m.From] = m.MatchIndex + 1
		net.advanceCommit(nd)
	} else if nd.nextIndex[m.From] > 0 {
		nd.nextIndex[m.From]--
	}
}

func (net *Network) advanceCommit(nd *Node) {
	matches := append([]int{}, nd.matchIndex...)
	matches[nd.id] = len(nd.log) - 1
	sort.Ints(matches)
	majority := matches[(len(matches)-1)/2]
	if majority > nd.commitIndex && majority < len(nd.log) && nd.log[majority].Term == nd.term {
		nd.commitIndex = majority
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (net *Network) Tick(clientCmd string) {
	net.time++
	for _, m := range net.delayed[net.time] {
		nd := net.nodes[m.To]
		if !nd.alive {
			continue
		}
		switch m.Kind {
		case "RequestVote":
			net.handleVoteReq(nd, m)
		case "Vote":
			net.handleVote(nd, m)
		case "Append":
			net.handleAppend(nd, m)
		case "AppendReply":
			net.handleAppendReply(nd, m)
		}
	}
	delete(net.delayed, net.time)

	for _, nd := range net.nodes {
		if !nd.alive {
			continue
		}
		if nd.role == Leader {
			if clientCmd != "" {
				nd.log = append(nd.log, Entry{Term: nd.term, Cmd: clientCmd})
				clientCmd = ""
			}
			if net.time%3 == 0 {
				net.heartbeat(nd)
			}
		} else {
			nd.timeout--
			if nd.timeout <= 0 {
				net.startElection(nd)
			}
		}
	}
}

func (net *Network) Leaders() []int {
	out := []int{}
	for _, nd := range net.nodes {
		if nd.alive && nd.role == Leader {
			out = append(out, nd.id)
		}
	}
	return out
}

func (net *Network) CommittedPrefixConsistent() bool {
	minCommit := 1 << 30
	for _, nd := range net.nodes {
		if nd.commitIndex < minCommit {
			minCommit = nd.commitIndex
		}
	}
	for i := 0; i <= minCommit; i++ {
		var ref string
		for _, nd := range net.nodes {
			if i < len(nd.log) {
				if ref == "" {
					ref = nd.log[i].Cmd
				} else if nd.log[i].Cmd != ref {
					return false
				}
			}
		}
	}
	return true
}

func main() {
	fmt.Println("Raft consensus simulation - 5 nodes, lossy network")
	fmt.Println("====================================================")

	net := NewNetwork(5, 0.10, 42)
	cmds := 0
	for t := 0; t < 400; t++ {
		cmd := ""
		if t%5 == 0 && len(net.Leaders()) > 0 {
			cmds++
			cmd = fmt.Sprintf("cmd-%d", cmds)
		}
		net.Tick(cmd)
		if t == 150 {
			lead := net.Leaders()
			if len(lead) > 0 {
				net.nodes[lead[0]].alive = false
				fmt.Printf("t=150 KILLED leader node %d\n", lead[0])
			}
		}
		if t == 250 {
			for _, nd := range net.nodes {
				if !nd.alive {
					nd.alive = true
					nd.role = Follower
					nd.timeout = 15
					fmt.Printf("t=250 REVIVED node %d\n", nd.id)
				}
			}
		}
	}

	for _, l := range net.leaderLog {
		fmt.Println("  " + l)
	}
	fmt.Printf("commands submitted: %d\n", cmds)
	for _, nd := range net.nodes {
		fmt.Printf("node %d: term %d, log %d entries, committed %d\n", nd.id, nd.term, len(nd.log), nd.commitIndex+1)
	}
	fmt.Printf("committed prefix consistent across all nodes: %v\n", net.CommittedPrefixConsistent())

	fmt.Println()
	fmt.Println("Drop-rate sweep: election convergence under packet loss")
	for _, drop := range []float64{0.0, 0.1, 0.2, 0.3, 0.4, 0.5} {
		total := 0
		for seed := int64(0); seed < 20; seed++ {
			n2 := NewNetwork(5, drop, seed)
			t := 0
			for ; t < 2000; t++ {
				n2.Tick("")
				if len(n2.Leaders()) > 0 {
					break
				}
			}
			total += t
		}
		fmt.Printf("  drop %.0f%%: mean ticks to first leader %.1f\n", drop*100, float64(total)/20.0)
	}
}

