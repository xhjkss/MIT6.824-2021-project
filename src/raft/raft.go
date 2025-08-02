package raft

//
// 这是 raft 必须向服务（或测试器）暴露的 API 概要。
// 请参阅下面每个函数的注释以获取更多详细信息。
//
// rf = Make(...)
//   创建一个新的 Raft 服务器。
// rf.Start(command interface{}) (index, term, isleader)
//   开始对新日志条目的协商
// rf.GetState() (term, isLeader)
//   询问 Raft 的当前任期，以及它是否认为自己是领导者
// ApplyMsg
//   每当新条目被提交到日志时，每个 Raft 节点应该向同一服务器中的服务（或测试器）发送 ApplyMsg。
//

import (
	"6.824/labgob"
	"bytes"
	"math/rand"
	//	"bytes"
	"sync"
	"sync/atomic"
	"time"

	//	"6.824/labgob"
	"6.824/labrpc"
)

// 当每个 Raft 节点意识到连续的日志条目被提交时，
// 节点应该通过传递给 Make() 的 applyCh 向同一服务器上的服务（或测试器）发送 ApplyMsg。
// 设置 CommandValid 为 true 表示 ApplyMsg 包含一个新提交的日志条目。
//
// 在 2D 部分，你需要在 applyCh 上发送其他类型的消息（例如快照），
// 但对于这些其他用途，请将 CommandValid 设置为 false。
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// 用于 2D：
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// LogEntry 是 Raft 日志中的条目。
type LogEntry struct {
	Command interface{}
	Term    int
}

type RaftNodeState int

const (
	Follower RaftNodeState = iota
	Candidate
	Leader
)

// 实现单个 Raft 节点的 Go 对象。
type Raft struct {
	mu        sync.Mutex          // 保护对该节点状态的共享访问的锁
	peers     []*labrpc.ClientEnd // 所有节点的 RPC 端点
	persister *Persister          // 持有该节点持久化状态的对象
	me        int                 // 该节点在 peers[] 中的索引
	dead      int32               // 由 Kill() 设置

	// 你的数据在这里 (2A, 2B, 2C)。
	// 查看论文的图 2 了解 Raft 服务器必须维护的状态描述。

	// 所有服务器上的持久化 Raft 状态
	currentTerm int        // 当前任期
	votedFor    int        // 在当前任期内投票的候选人 ID（-1 表示没有投票）
	log         []LogEntry // 日志条目，TODO:从该项目的测试用例可以看出，日志条目索引应该从 1 开始，而不是从 0 开始，log[0] 作为哑元。

	// 所有服务器上的易失性 Raft 状态
	commitIndex int           // 已知最高已提交日志条目的索引
	lastApplied int           // 应用到状态机的最高日志条目索引
	state       RaftNodeState // 当前节点的状态（Follower、Candidate 或 Leader）

	// 选举超时相关状态
	electionResetTime time.Time // 上次重置选举超时的时间

	// Leader 上的易失性 Raft 状态
	nextIndex  map[int]int // 对于每个服务器，要发送到该服务器的下一个日志条目索引
	matchIndex map[int]int // 对于每个服务器，已知在该服务器上复制的最高日志条目索引

	// 应用层的所需的通道
	logCommitEventCh chan struct{} // 日志提交事件的通知通道
	applyCh          chan ApplyMsg // 用于发送 ApplyMsg 的通道
}

// 返回当前任期以及该服务器是否认为自己是领导者。
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// 你的代码在这里 (2A)。
	rf.mu.Lock()
	term = rf.currentTerm
	isleader = (rf.state == Leader)
	rf.mu.Unlock()
	return term, isleader
}

// 将 Raft 的持久化状态保存到稳定存储中，以便在崩溃和重启后可以检索。
// 参见论文的图 2 了解应该持久化的内容描述。
// TODO:使用时需要锁定 Raft 实例以保护共享状态。
func (rf *Raft) persist() {
	// 你的代码在这里 (2C)。
	DPrintf("[%d] persist currentTerm=%d, votedFor=%d, log=%v", rf.me, rf.currentTerm, rf.votedFor, rf.log)
	buffer := new(bytes.Buffer)
	encoder := labgob.NewEncoder(buffer)
	encoder.Encode(rf.currentTerm)
	encoder.Encode(rf.votedFor)
	encoder.Encode(rf.log)
	data := buffer.Bytes()
	rf.persister.SaveRaftState(data)
}

// 恢复之前持久化的状态。
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // 没有任何状态的引导？
		return
	}
	// 你的代码在这里 (2C)。
	DPrintf("[%d] readPersist", rf.me)
	buffer := bytes.NewBuffer(data)
	decoder := labgob.NewDecoder(buffer)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	decoder.Decode(&rf.currentTerm)
	decoder.Decode(&rf.votedFor)
	decoder.Decode(&rf.log)
}

// 服务想要切换到快照。只有当 Raft 自从在 applyCh 上通信快照以来没有更新的信息时才这样做。
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {

	// 你的代码在这里 (2D)。

	return true
}

// 服务表示它已经创建了一个包含所有信息直到并包括索引的快照。
// 这意味着服务不再需要通过（并包括）该索引的日志。
// Raft 现在应该尽可能地修剪其日志。
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// 你的代码在这里 (2D)。

}

// RequestVote RPC 参数结构示例。
// 字段名必须以大写字母开头！
type RequestVoteArgs struct {
	// 你的数据在这里 (2A, 2B)。
	Term         int // Candidate 的任期
	CandidateId  int // Candidate 的 ID
	LastLogIndex int // Candidate 最后一个日志条目的索引
	LastLogTerm  int // Candidate 最后一个日志条目的任期
}

// RequestVote RPC 回复结构示例。
// 字段名必须以大写字母开头！
type RequestVoteReply struct {
	// 你的数据在这里 (2A)。
	Term        int  // currentTerm，供候选者自行更新
	VoteGranted bool // true 表示候选者获得投票
}

// RequestVote RPC 处理程序示例。
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// 你的代码在这里 (2A, 2B)。
	// 如果 Raft 实例已被杀死，则立即返回。
	if rf.killed() {
		return
	}

	// 锁定 Raft 实例以保护共享状态。
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 如果请求的任期小于当前任期，则拒绝投票并返回当前任期。
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	// 如果请求的任期大于当前任期，则更新任期并转为跟随者
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		// 持久化 Raft 状态，保存新的任期。
		rf.persist()
	}

	// 获取当前节点的最后一个日志条目索引和任期
	lastLogIndex, lastLogTerm := rf.lastLogIndexAndTerm()

	// TODO:
	//  1.如果请求的任期与当前节点的任期相同，且当前节点的任期是本次请求改变的，则 rf.votedFor 一定为 -1，如果对等节点日志条目比当前节点的新或相等，就直接投票给候选人。
	//  2.如果请求的任期与当前节点的任期相同，且当前节点的任期未在本次请求发送变化。
	//    2.1 当前节点可能是 Follower 状态，且已经投票给其他候选人（rf.votedFor != -1），则不能投票给新的候选人。
	//    2.2 当前节点可能是 Candidate 状态，且投票给了自己，则不能投票给其他候选人。
	//    2.3 当前节点可能是 Leader 状态，则 rf.votedFor 一定为 -1，如果对等节点日志条目比当前节点的新或相等，就直接投票给候选人。
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) &&
		(args.LastLogTerm > lastLogTerm || (args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)) {
		reply.VoteGranted = true
		rf.votedFor = args.CandidateId
		// TODO:成功投票给候选人后，需要重置选举超时时间。
		rf.electionResetTime = time.Now()
		// 持久化 Raft 状态，保存新的投票状态。
		rf.persist()
	} else {
		reply.VoteGranted = false
	}
	// 设置回复的任期
	reply.Term = rf.currentTerm
	DPrintf("[%d] RequestVote: %+v, %+v\n", rf.me, args, reply)
}

// 向服务器发送 RequestVote RPC 的示例代码。
// server 是 rf.peers[] 中目标服务器的索引。
// 期望 RPC 参数在 args 中。
// 用 RPC 回复填充 *reply，所以调用者应该传递 &reply。
// 传递给 Call() 的 args 和 reply 的类型必须与处理程序函数中声明的参数类型相同（包括它们是否是指针）。
//
// labrpc 包模拟有损网络，其中服务器可能无法到达，
// 请求和回复可能丢失。Call() 发送请求并等待回复。
// 如果回复在超时间隔内到达，Call() 返回 true；否则 Call() 返回 false。
// 因此 Call() 可能不会立即返回。
// false 返回可能由死服务器、无法到达的活服务器、丢失的请求或丢失的回复引起。
//
// Call() 保证返回（可能在延迟后）*除非*服务器端的处理程序函数不返回。
// 因此无需在 Call() 周围实现自己的超时。
//
// 查看 ../labrpc/labrpc.go 中的注释以获取更多详细信息。
//
// 如果你在使 RPC 工作时遇到问题，请检查你是否已经将通过 RPC 传递的结构中的所有字段名大写，并且调用者传递回复结构的地址 &，而不是结构本身。
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// AppendEntries RPC 参数结构体
type AppendEntriesArgs struct {
	Term         int        // Leader 的任期
	LeaderId     int        // Leader 的 ID，用于追随者重定向客户端
	PrevLogIndex int        // 紧接在新日志条目之前的日志条目的索引
	PrevLogTerm  int        // preLogIndex 条目的任期
	Entries      []LogEntry // 要存储的日志条目（心跳时为空）
	LeaderCommit int        // Leader 已知最高已提交日志条目的索引
}

// AppendEntries RPC 回复结构体
type AppendEntriesReply struct {
	Term    int  // currentTerm，用于领导者更新自身
	Success bool // 如果追随者包含与 preLogIndex 和 prevLogTerm 匹配的条目，则为 true

	// 更快的冲突解决优化（在论文第5.3节末尾有描述）
	ConflictIndex int
	ConflictTerm  int
}

// AppendEntries RPC 处理程序
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	// 如果 Raft 实例已被杀死，则立即返回。
	if rf.killed() {
		return
	}

	// 锁定 Raft 实例以保护共享状态。
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 检查请求的任期是否大于当前任期
	if args.Term < rf.currentTerm {
		// 如果请求的任期小于当前任期，则拒绝 AppendEntries 请求
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	// TODO:如果请求的任期大于当前节点的任期，则说明发起请求的领导者比当前节点的任期更新，当前节点需要变为追随者。
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		// 持久化 Raft 状态，保存新的任期。
		rf.persist()
	}

	// TODO:
	// 	1.如果请求的任期与当前 节点 的任期相同，且当前节点的任期是本次请求改变的，则当前节点已经是追随者状态。
	//  2.如果请求的任期与当前 节点 的任期相同，且当前节点的任期未在本次请求发送变化。
	//   2.1 当前节点可能是 Follower 状态，说明在之前的 RPC 中变为追随者状态，在本次请求中无需变更状态。
	//   2.2 当前节点可能是 Candidate 状态，且投票给了自己，由于新的 Leader 已经发起了 AppendEntries RPC 请求，说明当前节点的选举失败了，需要变为追随者状态。
	if rf.state != Follower {
		// TODO:执行到这里时，任期已经更新为 args.Term，无需再持久化 Raft 状态。
		rf.becomeFollower(args.Term)
	}
	// TODO:执行到这里时，说明当前节点是跟随者状态。
	// 重置选举超时计时器
	rf.electionResetTime = time.Now()

	// 初始化回复结构体
	reply.Term = rf.currentTerm
	reply.Success = false

	// 判断当前节点是否在 PrevLogIndex 处包含一个任期匹配 PrevLogTerm 的条目
	if args.PrevLogIndex == 0 ||
		// TODO:只有条件 args.PrevLogTerm == rf.log[args.PrevLogIndex].Term 为 true 时，说明当前节点的日志中存在一个与领导者发送的日志条目匹配的条目，然后才会进入分支设置 reply.Success = true
		(args.PrevLogIndex < len(rf.log) && args.PrevLogTerm == rf.log[args.PrevLogIndex].Term) {
		// 设置成功标志为 true，并打印接收的日志条目
		reply.Success = true
		DPrintf("[%d] receive AppendEntries: %+v, reply: %+v", rf.me, args, reply)

		// 找到一个插入点 - 在现有日志（从PrevLogIndex + 1开始）和 RPC中发送的新条目之间存在任期不匹配的位置。
		logInsertIndex := args.PrevLogIndex + 1
		newEntriesIndex := 0

		for {
			if logInsertIndex >= len(rf.log) || newEntriesIndex >= len(args.Entries) {
				break
			}
			if rf.log[logInsertIndex].Term != args.Entries[newEntriesIndex].Term {
				break
			}
			logInsertIndex++
			newEntriesIndex++
		}
		// 在这个循环结束时：
		// - logInsertIndex 指向日志的末尾，或者指向与来自领导者的条目任期不匹配的索引
		// - newEntriesIndex 指向 Entries 的末尾，或者指向与对应日志条目任期不匹配的索引
		if newEntriesIndex < len(args.Entries) {
			// TODO:
			// 	下方代码的作用如下:
			//		1.从现有日志中保留 logInsertIndex 之前的所有条目（rf.log[:logInsertIndex]）
			//		2.将领导者发送的新日志条目（args.Entries[newEntriesIndex:]）附加到保留的日志后面
			//		3.用这个新组合替换当前节点的整个日志
			rf.log = append(rf.log[:logInsertIndex], args.Entries[newEntriesIndex:]...)
			// 持久化 Raft 状态，保存新的日志条目。
			rf.persist()
		}

		// 设置提交索引。
		if args.LeaderCommit > rf.commitIndex {
			if args.LeaderCommit < len(rf.log)-1 {
				rf.commitIndex = args.LeaderCommit
			} else {
				rf.commitIndex = len(rf.log) - 1
			}
			// 向 logCommitEventCh 通道发送一个信号，表示有新的日志条目被提交。
			rf.logCommitEventCh <- struct{}{}
		}
	} else {
		// PrevLogIndex/PrevLogTerm 不匹配。填充 ConflictIndex/ConflictTerm 以帮助领导者快速使我们更新到最新状态。
		if args.PrevLogIndex >= len(rf.log) {
			reply.ConflictIndex = len(rf.log)
			reply.ConflictTerm = -1
		} else {
			// PrevLogIndex 指向我们日志内的位置，但 PrevLogTerm 与 rf.log[PrevLogIndex] 不匹配。
			reply.ConflictTerm = rf.log[args.PrevLogIndex].Term

			// TODO:注意日志条目索引是从 1 开始的。
			var i int
			for i = args.PrevLogIndex - 1; i >= 1; i-- {
				if rf.log[i].Term != reply.ConflictTerm {
					break
				}
			}
			reply.ConflictIndex = i + 1
		}
	}
}

// 向服务器发送 AppendEntries RPC
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	DPrintf("[%d] sending AppendEntries to %d, args: %+v", rf.me, server, args)
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// 使用 Raft 的服务（例如 k/v 服务器）想要开始对要追加到 Raft 日志的下一个命令的协商。
// 如果该服务器不是领导者，则返回 false。否则开始协商并立即返回。
// 不能保证此命令会被提交到 Raft 日志，因为领导者可能失败或失去选举。
// 即使 Raft 实例已被杀死，此函数也应该优雅地返回。
//
// 第一个返回值是命令在被提交时将出现的索引。
// 第二个返回值是当前任期。
// 第三个返回值是如果该服务器认为自己是领导者则为 true。
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// 你的代码在这里 (2B)。
	// 如果 Raft 实例已被杀死，则立即返回。
	if rf.killed() {
		return -1, -1, false
	}

	// 锁定 Raft 实例以保护共享状态。
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 如果当前节点不是领导者，则返回 -1, -1, false
	if rf.state != Leader {
		return -1, -1, false
	}

	// 创建一个日志条目，并将其添加到 Raft 日志中
	rf.log = append(rf.log, LogEntry{command, rf.currentTerm})
	index = len(rf.log) - 1
	term = rf.currentTerm
	// 持久化 Raft 状态，保存新的日志条目。
	rf.persist()

	return index, term, isLeader
}

// 测试器不会停止每次测试后由 Raft 创建的 goroutine，但它会调用 Kill() 方法。
// 你的代码可以使用 killed() 来检查是否已调用 Kill()。
// 使用 atomic 避免了对锁的需要。
//
// 问题是长时间运行的 goroutine 会使用内存并可能消耗 CPU 时间，可能导致后续测试失败并产生令人困惑的调试输出。
// 任何具有长时间运行循环的 goroutine 都应该调用 killed() 来检查是否应该停止。
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// 如果需要，你的代码在这里。
	// 关闭日志提交通知通道，并等待监控该通道的协程退出。
	close(rf.logCommitEventCh)
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// becomeFollower 将当前节点切换为 Follower 状态，并更新当前任期和投票状态。
// 该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态
// TODO:直接使用对方节点的任期更新当前节点的任期，能够更快使集群恢复到正常状态，收敛出一个 Leader。
func (rf *Raft) becomeFollower(term int) {
	DPrintf("[%d] becoming follower with term %d;log=%v", rf.me, term, rf.log)
	// 更新当前任期和投票状态
	rf.state = Follower
	rf.currentTerm = term
	rf.votedFor = -1
	// TODO:这里不能在成为 Follower 时重置选举超时时间，因为重置选举超时时间的操作应该在每次收到 AppendEntries RPC 时进行，或成功发送投票时进行。
	//rf.electionResetTime = time.Now()
}

// lastLogIndexAndTerm 返回此服务器的最后一个日志索引和最后一个日志条目的任期 (如果没有日志则返回，日志索引返回0，任期返回-1)。
// 该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) lastLogIndexAndTerm() (int, int) {
	if len(rf.log) > 1 {
		lastIndex := len(rf.log) - 1
		return lastIndex, rf.log[lastIndex].Term
	} else {
		return 0, -1
	}
}

// 使用当前 raft 节点作为候选人启动一次新的选举。
// 使用时需要锁定 Raft 实例以保护共享状态。
func (rf *Raft) startElection() {
	DPrintf("[%d] starting election", rf.me)
	rf.state = Candidate              // 切换到 Candidate 状态
	rf.currentTerm += 1               // 增加当前任期
	rf.votedFor = rf.me               // 投票给自己
	rf.electionResetTime = time.Now() // 重置选举超时时间
	receivedVoteCount := 1            // 计数已收到的投票，初始为 1（自己）
	// 持久化 Raft 状态，保存新的任期和投票状态。
	rf.persist()

	// 保存当前任期快照
	savedCurrentTerm := rf.currentTerm
	// 获取最后一个日志条目的索引和任期
	lastLogIndex, lastLogTerm := rf.lastLogIndexAndTerm()

	// 遍历所有其他服务器并发送 RequestVote RPC
	for peerId := 0; peerId < len(rf.peers); peerId++ {
		if peerId != rf.me { // 不向自己发送请求
			go func(peerId int) {
				// TODO:踩坑记录，每个 RPC 请求都必须使用自己的参数与回复结构体，不能共享同一个结构体。
				// 发送 RequestVote RPC 给所有其他服务器
				// 创建 RequestVoteArgs
				args := RequestVoteArgs{
					Term:         savedCurrentTerm,
					CandidateId:  rf.me,
					LastLogIndex: lastLogIndex, // 最后一个日志条目的索引
					LastLogTerm:  lastLogTerm,
				}
				// 初始化回复结构体
				reply := RequestVoteReply{}
				ok := rf.sendRequestVote(peerId, &args, &reply)
				if ok {
					rf.mu.Lock() // 锁定 Raft 实例以保护共享状态
					defer rf.mu.Unlock()
					// 如果回复的任期大于当前任期，更新当前任期并切换到 Follower 状态
					if reply.Term > rf.currentTerm {
						rf.becomeFollower(reply.Term)
						// 选举失败后，重置选举超时时间
						rf.electionResetTime = time.Now()
						// 持久化 Raft 状态，保存新的任期。
						rf.persist()
						return
					} else if reply.VoteGranted {
						// TODO:这里可以使用原子类增加已收到的投票计数，防止多线程发生竞争。但由于在该线程中使用了 rf.mu.Lock() 锁定了 Raft 实例，所以这里可以直接使用普通的计数器。
						receivedVoteCount++
						// 检查是否已经获得了大多数服务器的投票
						if receivedVoteCount > len(rf.peers)/2 {
							DPrintf("[%d] Vote granted", rf.me)
							rf.startLeader()
							return
						}
					}
				}
			}(peerId)
		}
	}
	// 执行一次选举后，重置选举超时时间
	rf.electionResetTime = time.Now()
}

// startLeader 将当前节点切换为领导者状态并开始心跳处理。
// 要求在调用此函数之前锁定 Raft 实例以保护共享状态。
func (rf *Raft) startLeader() {
	// 如果当前状态不是 Candidate，则不进行任何操作
	if rf.state != Candidate {
		return
	}
	DPrintf("[%d] starting leader", rf.me)
	rf.state = Leader                 // 切换到 Leader 状态
	rf.nextIndex = make(map[int]int)  // 初始化 nextIndex
	rf.matchIndex = make(map[int]int) // 初始化 matchIndex
	// 初始化 nextIndex 和 matchIndex
	for peerId := 0; peerId < len(rf.peers); peerId++ {
		if peerId != rf.me { // 不需要为自己设置
			rf.nextIndex[peerId] = len(rf.log) // 设置下一个索引为当前日志长度
			rf.matchIndex[peerId] = 0          // 初始化匹配索引为 0
		}
	}

	// 每隔 heartbeatTimeout 时间发送一次心跳。
	go func(heartbeatTimeout time.Duration) {
		rf.leaderSendAppendEntries()
		// 创建了一个定时器，每隔 heartbeatTimeout 固定时间，向定时器对应的通道发送一个信号。TODO:注意这里使用newTicker()，而不是使用newTimer()。
		ticker := time.NewTicker(heartbeatTimeout)
		// 领导者定期发送心跳。
		for rf.killed() == false {
			<-ticker.C // 等待定时器的信号
			// 发送心跳
			rf.leaderSendAppendEntries()

			rf.mu.Lock()
			// TODO:如果 rf.state 不是 Leader，则说明其他后台线程已经改变了 节点 的状态，当前线程不再需要继续处理，直接 return 结束。
			if rf.state != Leader {
				rf.mu.Unlock()
				return
			}
			rf.mu.Unlock()
		}
	}(50 * time.Millisecond)
}

// leaderSendAppendEntries 向所有其他服务器发送 AppendEntries RPC。
func (rf *Raft) leaderSendAppendEntries() {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return // 如果当前状态不是 Leader，则不发送 AppendEntries RPC
	}

	// 获取当前任期快照
	savedCurrentTerm := rf.currentTerm
	rf.mu.Unlock()

	// 遍历所有其他服务器并发送 AppendEntries RPC
	for peerId := 0; peerId < len(rf.peers); peerId++ {
		if peerId != rf.me {
			// TODO:开启一个 goroutine 来发送 AppendEntries RPC 请求，因为使用单线程对多个节点发生心跳会导致性能瓶颈，所有这里使用多线程发送心跳。
			go func(peerId int) {
				// 访问 raft 的状态需要加锁。
				rf.mu.Lock()
				ni := rf.nextIndex[peerId]
				prevLogIndex := ni - 1
				prevLogTerm := -1
				if prevLogIndex >= 0 {
					prevLogTerm = rf.log[prevLogIndex].Term
				}
				entries := rf.log[ni:]
				rf.mu.Unlock()

				// TODO:构造论文中图2完整的 AppendEntries RPC 的参数。
				args := AppendEntriesArgs{
					// TODO:这里使用任期快照 savedCurrentTerm，因为在发送 AppendEntries RPC 时，可能会发生 term 的变化。
					Term:         savedCurrentTerm,
					LeaderId:     rf.me,
					PrevLogIndex: prevLogIndex,
					PrevLogTerm:  prevLogTerm,
					Entries:      entries,
					LeaderCommit: rf.commitIndex,
				}
				reply := AppendEntriesReply{}
				ok := rf.sendAppendEntries(peerId, &args, &reply)
				if ok {
					rf.mu.Lock()
					defer rf.mu.Unlock()
					// TODO:如果对等节点的回复的任期大于当前节点的任期，则说明对等节点的任期更新了，当前节点需要变为追随者。
					if reply.Term > savedCurrentTerm {
						// 发现有其他节点的任期比当前节点的任期更新，当前节点需要变为追随者状态，并重置选举超时时间。
						rf.becomeFollower(reply.Term)
						rf.electionResetTime = time.Now()
						// 持久化 Raft 状态，保存新的任期。
						rf.persist()
						return
					} else if rf.state == Leader && savedCurrentTerm == reply.Term { // TODO:注意这里需要检查当前节点的状态是否仍然是 Leader，并且回复的任期与发送时的任期相同，即需要与 savedCurrentTerm 发送时的快照比较，而不是与 rf.currentTerm 比较。
						// 更新 nextIndex 和 matchIndex 逻辑
						// 如果回复成功，说明发送的日志条目与对等节点的相关日志条目匹配。
						if reply.Success {
							rf.nextIndex[peerId] = ni + len(entries)
							rf.matchIndex[peerId] = rf.nextIndex[peerId] - 1

							// 日志提交逻辑
							savedCommitIndex := rf.commitIndex
							for i := rf.commitIndex + 1; i < len(rf.log); i++ {
								// TODO: 注意这里使用的是实时变化的变量 rf.currentTerm，而不是使用的快照 savedCurrentTerm，因为只有实时 Leader 才能提交日志条目。
								if rf.log[i].Term == rf.currentTerm {
									// TODO:matchCount 是一个计数器，用来计算有多少个对等节点的 matchIndex 大于等于 i，如果对等节点的 matchIndex 大于等于 j，则说明该日志条目已经被对等节点接收了。
									matchCount := 1
									for j := 0; j < len(rf.peers); j++ {
										if j != rf.me && rf.matchIndex[j] >= i {
											matchCount++ // 统计对等节点的 matchIndex 大于等于 i 的数量
										}
									}
									// 如果 matchCount 大于集群大小的一半，则说明该日志条目已经被大多数对等节点接收了，可以提交。
									if matchCount > len(rf.peers)/2 {
										rf.commitIndex = i
									}
								}
							}
							// 如果提交索引发生变化，则通知应用层。
							if rf.commitIndex > savedCommitIndex {
								// 向 logCommitEventCh 通道发送一个信号，表示有新的日志条目被提交。
								rf.logCommitEventCh <- struct{}{}
							}
						} else {
							// 如果对等节点的回复失败，则更新对等节点相关的 nextIndex。
							// TODO:注意日志条目索引是从 1 开始的。
							if reply.ConflictTerm >= 1 {
								lastIndexOfTerm := -1
								for i := len(rf.log) - 1; i >= 1; i-- {
									if rf.log[i].Term == reply.ConflictTerm {
										lastIndexOfTerm = i
										break
									}
								}
								if lastIndexOfTerm >= 1 {
									rf.nextIndex[peerId] = lastIndexOfTerm + 1
								} else {
									rf.nextIndex[peerId] = reply.ConflictIndex
								}
							} else {
								rf.nextIndex[peerId] = reply.ConflictIndex
							}
						}
					}
				}
			}(peerId)
		}
	}
}

// 返回一个介于 bottom 和 top 之间的随机时间(单位为毫秒)。
func (rf *Raft) randBetweenTime(bottom int, top int) time.Duration {
	if bottom >= top {
		return time.Duration(bottom) * time.Millisecond
	} else {
		return time.Duration(bottom+rand.Intn(top-bottom)) * time.Millisecond
	}
}

// electionEventLoop 线程在该节点最近没有收到心跳时启动新的选举。
func (rf *Raft) electionEventLoop() {
	// 初始化选举重置时间electionResetTime。
	rf.mu.Lock()
	rf.electionResetTime = time.Now()
	rf.mu.Unlock()

	// 随机化选举超时时间，范围在 150ms 到 300ms 之间，防止多个节点同时启动选举，导致选举冲突。
	timeout := rf.randBetweenTime(150, 300)
	DPrintf("[%d] election timeout: %v", rf.me, timeout)

	// 创建了一个定时器，每隔 10ms 固定时间，向定时器对应的通道发送一个信号。TODO:注意这里使用newTicker()，而不是使用newTimer()。
	ticker := time.NewTicker(10 * time.Millisecond)

	for rf.killed() == false {

		// 你的代码在这里检查是否应该启动领导者选举，并使用 time.Sleep() 随机化睡眠时间。
		// TODO:这里使用定时器代替 time.Sleep()，睡眠的目的是防止多个节点同时启动选举，导致选举冲突。
		<-ticker.C // 等待定时器的信号

		//// TODO:随机化选举超时时间，注意这个超时时间需要在循环内重新计算。在 becomeFollower 函数中重置选举超时时间的前提下，如果当前节点的超时时间比其他节点长，当前节点比其他节点的日志状态新，其他节点也无法获得投票，集群无法收敛出一个 Leader，当前节点也无法发起选举，一直处于饥饿状态。
		//timeout := rf.randBetweenTime(150, 300)

		// 计算当前时间与上次重置选举超时时间之间的差值
		elapsedTime := time.Now().Sub(rf.electionResetTime)

		// 锁定 Raft 实例以保护共享状态。
		rf.mu.Lock()
		// 检查是否需要启动选举
		if rf.state == Follower && elapsedTime > timeout {
			// 如果当前状态是 Follower 且超过选举超时时间，则切换到 Candidate 状态并开始新的选举
			DPrintf("[%d] Follower timeout, starting election in term %d", rf.me, rf.currentTerm)
			rf.startElection()

		} else if rf.state == Candidate && elapsedTime > timeout {
			// 如果当前状态是 Candidate 且超过选举超时时间，则重新开始选举
			DPrintf("[%d] Candidate reset timeout, starting election in term %d", rf.me, rf.currentTerm)
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// logCommitEventLoop 线程监听提交日志事件。
func (rf *Raft) logCommitEventLoop() {
	// TODO:for range 循环会一直运行，直到 logCommitEventCh 通道被关闭（这发生在节点被停止时）。这是一个常见的 Go 并发模式，用于实现事件监听器或消息处理器。
	for range rf.logCommitEventCh {
		rf.mu.Lock()
		// 保存上次已应用的日志索引
		savedLastApplied := rf.lastApplied
		// 提取相关日志
		var entries []LogEntry
		if rf.commitIndex > rf.lastApplied {
			entries = rf.log[rf.lastApplied+1 : rf.commitIndex+1]
			rf.lastApplied = rf.commitIndex
		}
		rf.mu.Unlock()
		// 通过 applyCh 发送日志条目到应用层
		for i, entry := range entries {
			rf.applyCh <- ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: savedLastApplied + 1 + i, // 计算应用到状态机的日志条目的索引
			}
		}
	}
}

// startEventLoop 启动 Raft 的事件循环，处理选举、日志提交等事件。
func (rf *Raft) startEventLoop() {
	go rf.electionEventLoop()  // 启动选举事件循环
	go rf.logCommitEventLoop() // 启动日志提交事件循环
}

// 服务或测试器想要创建一个 Raft 服务器。所有 Raft 服务器（包括这个）的端口都在 peers[] 中。
// 该服务器的端口是 peers[me]。
// 所有服务器的 peers[] 数组具有相同的顺序。
// persister 是该服务器保存其持久化状态的地方，并且最初还保存最近保存的状态（如果有的话）。
// applyCh 是测试器或服务期望 Raft 发送 ApplyMsg 消息的通道。
// Make() 必须快速返回，因此它应该为任何长时间运行的工作启动 goroutine。
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// 你的初始化代码在这里 (2A, 2B, 2C)。
	rf.applyCh = applyCh
	rf.commitIndex = 0                        // 初始化已提交日志条目的索引为 0
	rf.lastApplied = 0                        // 初始化已应用到状态机的日志条目索
	rf.logCommitEventCh = make(chan struct{}) // 创建一个用于日志提交事件的通知通道
	rf.log = append(rf.log, LogEntry{})       // 初始化日志条目，添加一个哑元日志

	// 从崩溃前持久化的状态初始化
	rf.readPersist(persister.ReadRaftState())

	// 启动 Raft 的事件循环，处理选举、日志提交等事件。
	rf.startEventLoop()

	return rf
}
