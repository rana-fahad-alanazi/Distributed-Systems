package raft

//
// This is an outline of the API that raft must expose to
// the service (or tester). See comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   Create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   Start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   Each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester) in the same server.
//

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"cs351/labrpc"
)

// As each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). Set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}
type LogEntry struct {
	Command interface{}
	Term    int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu          sync.Mutex          // Lock to protect shared access to this peer's state
	peers       []*labrpc.ClientEnd // RPC end points of all peers
	me          int                 // This peer's index into peers[]
	dead        int32               // Set by Kill()
	log         []LogEntry          //stores commands
	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int
	replicating []bool
	applyCh     chan ApplyMsg
	applyMu     sync.Mutex
	// Your data here (3A, 3B).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	currentTerm   int
	votedFor      int
	state         string
	lastHeartbeat time.Time
}

// Return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	var term int
	var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term = rf.currentTerm
	isleader = rf.state == "leader"
	return term, isleader
}

// Example RequestVote RPC arguments structure.
// Field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// for the heartbeats
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int
	ConflictTerm  int
}

// Example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.VoteGranted = false //defulr
	//if their term is less than our term
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	//if their term is larger than our term
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
		rf.lastHeartbeat = time.Now()
	}
	// granting our vote
	lastLogIndex := len(rf.log)
	lastLogTerm := 0

	if lastLogIndex > 0 {
		lastLogTerm = rf.log[lastLogIndex-1].Term
	}

	logIsUpToDate :=
		args.LastLogTerm > lastLogTerm ||
			(args.LastLogTerm == lastLogTerm &&
				args.LastLogIndex >= lastLogIndex)

	canVote :=
		rf.votedFor == -1 ||
			rf.votedFor == args.CandidateId

	if canVote && logIsUpToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now()
	}

	reply.Term = rf.currentTerm
	return
}

// handeling rpc
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false
	//less than our term
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	rf.state = "follower"
	rf.lastHeartbeat = time.Now()
	if args.PrevLogIndex > len(rf.log) {
		reply.ConflictIndex = len(rf.log) + 1
		reply.ConflictTerm = 0
		return
	}
	if args.PrevLogIndex > 0 && rf.log[args.PrevLogIndex-1].Term != args.PrevLogTerm {
		conflictTerm := rf.log[args.PrevLogIndex-1].Term
		idx := args.PrevLogIndex
		for idx > 0 && rf.log[idx-1].Term == conflictTerm {
			idx--
		}
		reply.ConflictTerm = conflictTerm
		reply.ConflictIndex = idx + 1
		return
	}
	idx := args.PrevLogIndex
	i := 0
	for ; i < len(args.Entries); i++ {
		pos := idx + i
		if pos >= len(rf.log) {
			break
		}
		if rf.log[pos].Term != args.Entries[i].Term {
			rf.log = rf.log[:pos]
			break
		}
	}
	if i < len(args.Entries) {
		rf.log = append(rf.log, args.Entries[i:]...)
	}
	if args.LeaderCommit > rf.commitIndex {
		if args.LeaderCommit < len(rf.log) {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = len(rf.log)
		}
	}
	go rf.applyEntries()
	reply.Term = rf.currentTerm
	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	val := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return val
}

// Example code to send a RequestVote RPC to a server.
// Server is the index of the target server in rf.peers[].
// Expects RPC arguments in args. Fills in *reply with RPC reply,
// so caller should pass &reply.
//
// The types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// Look at the comments in ../labrpc/labrpc.go for more details.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok

}

// helper
func (rf *Raft) applyEntries() {
	rf.applyMu.Lock()
	defer rf.applyMu.Unlock()
	for {
		rf.mu.Lock()
		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			return
		}
		rf.lastApplied++
		m := ApplyMsg{CommandValid: true, Command: rf.log[rf.lastApplied-1].Command, CommandIndex: rf.lastApplied}
		rf.mu.Unlock()
		rf.applyCh <- m
	}
}

// sending heartbeats to followers
func (rf *Raft) sendH() {
	rf.mu.Lock()

	if rf.state != "leader" {
		rf.mu.Unlock()
		return
	}
	rf.mu.Unlock()
	for s := range rf.peers {
		if s == rf.me {
			continue
		}
		go func(s int) {

			rf.mu.Lock()
			if rf.replicating[s] {
				rf.mu.Unlock()
				return
			}
			rf.replicating[s] = true

			n := rf.nextIndex[s]
			pIndex := n - 1
			pTerm := 0
			if pIndex > 0 {
				pTerm = rf.log[pIndex-1].Term
			}
			entrs := append([]LogEntry{}, rf.log[n-1:]...)
			args := AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderId:     rf.me,
				PrevLogIndex: pIndex,
				PrevLogTerm:  pTerm,
				Entries:      entrs,
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()
			reply := AppendEntriesReply{}

			val := rf.sendAppendEntries(s, &args, &reply)

			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.replicating[s] = false

			if !val {
				return
			}

			if rf.state != "leader" || rf.currentTerm != args.Term {
				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.votedFor = -1
					rf.state = "follower"
					rf.lastHeartbeat = time.Now()
				}
				return
			}
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.state = "follower"
				rf.lastHeartbeat = time.Now()
			} else if reply.Success {
				nm := args.PrevLogIndex + len(args.Entries)
				if nm > rf.matchIndex[s] {
					rf.matchIndex[s] = nm
					rf.nextIndex[s] = nm + 1
				}

				for N := len(rf.log); N > rf.commitIndex; N-- {
					if rf.log[N-1].Term != rf.currentTerm {
						continue
					}
					count := 1
					for i := range rf.peers {
						if i != rf.me && rf.matchIndex[i] >= N {
							count++
						}
					}
					if count > len(rf.peers)/2 {
						rf.commitIndex = N
						break
					}
				}
				go rf.applyEntries()
			} else {
				if args.PrevLogIndex+1 != rf.nextIndex[s] {
				} else if reply.ConflictTerm == 0 {
					rf.nextIndex[s] = reply.ConflictIndex
				} else {
					nn := -1
					for i := len(rf.log); i > 0; i-- {
						if rf.log[i-1].Term == reply.ConflictTerm {
							nn = i + 1
							break
						}
					}
					if nn != -1 {
						rf.nextIndex[s] = nn
					} else {
						rf.nextIndex[s] = reply.ConflictIndex
					}
				}
				if rf.nextIndex[s] < 1 {
					rf.nextIndex[s] = 1
				}
			}
		}(s)
	}
}

// The service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. If this
// server isn't the leader, returns false. Otherwise start the
// agreement and return immediately. There is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. Even if the Raft instance has been killed,
// this function should return gracefully.
//
// The first return value is the index that the command will appear at
// if it's ever committed. The second return value is the current
// term. The third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	if rf.state != "leader" {
		t := rf.currentTerm
		rf.mu.Unlock()
		return -1, t, false
	}
	e := LogEntry{Command: command, Term: rf.currentTerm}
	rf.log = append(rf.log, e)
	i := len(rf.log)
	t := rf.currentTerm
	rf.mu.Unlock()
	go rf.sendH()
	return i, t, true
}

// The tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. Your code can use killed() to
// check whether Kill() has been called. The use of atomic avoids the
// need for a lock.
//
// The issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. Any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep().
		rf.mu.Lock()
		leader := rf.state == "leader"
		rf.mu.Unlock()
		if leader {
			rf.sendH()
			time.Sleep(100 * time.Millisecond)
			continue
		}
		val := time.Duration(400+rand.Intn(300)) * time.Millisecond
		deadline := time.Now().Add(val)
		for time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
			rf.mu.Lock()
			if rf.state == "leader" {
				rf.mu.Unlock()
				break
			}
			rf.mu.Unlock()
		}
		rf.mu.Lock()
		election := rf.state != "leader" && (time.Since(rf.lastHeartbeat) >= val)
		rf.mu.Unlock()
		if election {
			rf.election()
		}
	}
}

// helper method for ticker
func (rf *Raft) election() {
	rf.mu.Lock()

	rf.state = "candidate"
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.lastHeartbeat = time.Now()

	term := rf.currentTerm
	votes := 1

	lastLogIndex := len(rf.log)
	lastLogTerm := 0

	if lastLogIndex > 0 {
		lastLogTerm = rf.log[lastLogIndex-1].Term
	}

	rf.mu.Unlock()
	//what if it was me?
	for server := range rf.peers {
		if server == rf.me {
			continue
		}
		go func(server int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply := RequestVoteReply{}
			ok := rf.sendRequestVote(server, &args, &reply)
			if !ok {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			//bigger
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.state = "follower"
				rf.votedFor = -1
				rf.lastHeartbeat = time.Now()
				return
			}
			if rf.state != "candidate" || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes > len(rf.peers)/2 {
					rf.state = "leader"
					rf.lastHeartbeat = time.Now()
					rf.nextIndex = make([]int, len(rf.peers))
					rf.matchIndex = make([]int, len(rf.peers))
					rf.replicating = make([]bool, len(rf.peers))
					for i := range rf.peers {
						rf.nextIndex[i] = (len(rf.log) + 1)
						rf.matchIndex[i] = 0
					}
					go rf.sendH()
				}
			}
		}(server)
	}
}

// The service or tester wants to create a Raft server. The ports
// of all the Raft servers (including this one) are in peers[]. This
// server's port is peers[me]. All the servers' peers[] arrays
// have the same order. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.me = me

	// Your initialization code here (3A, 3B).
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = "follower"
	rf.lastHeartbeat = time.Now()
	rf.log = []LogEntry{}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.applyCh = applyCh
	go rf.ticker()

	return rf

}
