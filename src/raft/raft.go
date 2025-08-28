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
	"bytes"
	"fmt"
	"log"
	"math/rand"

	"6.824/labgob"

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

// EmptyCommand 是一个空的命令类型，用于 raft 新 Leader 提交空日志，达到提交老 Leader 保存但未提交的日志条目，是为 KVServer 服务的。
// TODO:具体原因: raft 选举后假如当前 term 没有 新start 的 entry，那么之前 term 遗留下的 entry 永远不会 commit，这样会导致 KVServer 层之前的请求一直等待，无法返回。
type EmptyCommand struct {
}

type RaftNodeState int

const (
	Follower RaftNodeState = iota
	Candidate
	Leader
)

const SnapshotChunkSize = 1024 // 快照分块大小

const (
	HeartbeatInterval             = 50 * time.Millisecond   // 心跳间隔时间
	CheckApplyInterval            = 50 * time.Millisecond   // 检查 ApplyMsg 通道的间隔时间
	ChangeLeaderInterval          = 100 * time.Millisecond  // 领导者切换时大概的间隔时间
	ElectionTimerInterval         = 10 * time.Millisecond   // 选举超时线程每隔 ElectionTimerInterval 检查一次选举超时
	CheckCompleteSnapshotInterval = 1000 * time.Millisecond // 检查快照是否完整的间隔时间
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
	currentTerm        int        // 当前任期
	votedFor           int        // 在当前任期内投票的候选人 ID（-1 表示没有投票）
	log                []LogEntry // 日志条目，TODO:从该项目的测试用例可以看出，日志条目索引应该从 1 开始，而不是从 0 开始，log[0] 作为哑元。
	lastIncludedIndex  int        // 快照中包含的最后日志条目的索引值
	lastIncludedTerm   int        // 快照中包含的最后日志条目的任期号
	isSnapshotComplete bool       // 用于判断快照分块是否完整，true 表示快照分块完整，false 表示快照分块不完整，TODO:存在一种情况，当前 Follower 节点在接收快照分块的过程中宕机了，但是重启时应用层状态机需要从快照开始恢复，如果快照分块不完整，则无法恢复应用层状态机的状态，因此需要在 Raft 实例中记录快照分块是否完整。

	// 所有服务器上的易失性 Raft 状态
	state                        RaftNodeState // 当前节点的状态（Follower、Candidate 或 Leader）
	lastSnapshotChunkReceiveTerm int           // 用于接收快照时，记录快照发送时的任期号，用于快照分块接收
	lastSnapshot                 []byte        // 用于临时存储正在接收的快照分块数据，直到接收完整的快照分块数据后，再将其保存到持久化存储中。
	commitIndex                  int           // 已知最高已提交日志条目的索引
	lastApplied                  int           // 应用到状态机的最高日志条目索引

	// 选举超时相关状态
	electionResetTime time.Time // 上次重置选举超时的时间

	// Leader 上的易失性 Raft 状态
	nextIndex            map[int]int // 对于每个服务器，要发送到该服务器的下一个日志条目索引
	matchIndex           map[int]int // 对于每个服务器，已知在该服务器上复制的最高日志条目索引
	lastIncludedIndexMap map[int]int // 用于快速查找每个服务器的快照索引
	snapshotOffsetMap    map[int]int // 用于快速查找每个服务器的快照分块偏移量

	// 应用层的所需的通道
	logCommitEventCh chan struct{} // 日志提交事件的通知通道
	applyCh          chan ApplyMsg // 用于发送 ApplyMsg 的通道

	// 用于 Follower 重定向客户端的状态
	leaderId int // 当前 Leader 的 ID，用于 Follower 重定向客户端

	// TODO:
	// 		Timer：一次性定时器，到达指定时间后只触发一次。常用于延时操作或超时控制。只会触发一次。
	//		Ticker：周期性定时器，每隔指定时间间隔都会触发一次。常用于定时任务或周期性事件。会持续周期性触发，直到被停止。
	heartbeatTimer *time.Timer   // 用于 Leader 发送心跳的定时器切片
	startCommandCh chan struct{} // 调用 Start() 方法时，通知心跳协程立即发送心跳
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
	DPrintf("[%d] persist currentTerm: %d, votedFor: %d, logSiliceLength: %+v, log: %+v, lastIncludedIndex: %d, lastIncludedTerm: %d", rf.me, rf.currentTerm, rf.votedFor, len(rf.log)-1, rf.log, rf.lastIncludedIndex, rf.lastIncludedTerm)
	buffer := new(bytes.Buffer)
	encoder := labgob.NewEncoder(buffer)
	if encoder.Encode(rf.currentTerm) != nil || encoder.Encode(rf.votedFor) != nil ||
		encoder.Encode(rf.log) != nil || encoder.Encode(rf.lastIncludedIndex) != nil ||
		encoder.Encode(rf.lastIncludedTerm) != nil || encoder.Encode(rf.isSnapshotComplete) != nil {
		log.Fatalf("[%d] persist error", rf.me)
		return
	}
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
	if decoder.Decode(&rf.currentTerm) != nil ||
		decoder.Decode(&rf.votedFor) != nil ||
		decoder.Decode(&rf.log) != nil ||
		decoder.Decode(&rf.lastIncludedIndex) != nil ||
		decoder.Decode(&rf.lastIncludedTerm) != nil ||
		decoder.Decode(&rf.isSnapshotComplete) != nil {
		log.Fatalf("[%d] readPersist error", rf.me)
		return
	}

	// TODO:
	// 	由于重启之后 lastApplied 和 commitIndex 都会被初始化为 0。测试案例存在一种情况，当前节点重启后立即收到AppendEntries RPC 请求，导致应用索引 lastApplied 落后于提交索引 commitIndex，产生应用顺序错误。
	//  因为快照的最后一个日志索引是 rf.lastIncludedIndex，则说明最后提交和应用的日志索引至少是 rf.lastIncludedIndex，所以这里将 lastApplied 和 commitIndex 都更新为 rf.lastIncludedIndex。
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
}

// RaftStateSize 返回 Raft 状态的大小，暴露相关方法给 server 类使用。
func (rf *Raft) RaftStateSize() int {
	return rf.persister.RaftStateSize()
}

// ReadSnapshot 返回 Raft 的快照数据，暴露相关方法给 server 类使用。
func (rf *Raft) ReadSnapshot() []byte {
	return rf.persister.ReadSnapshot()
}

// LogStateWithLock 打印当前节点的日志状态，是一个调试方法。
func (rf *Raft) LogStateWithLock() {
	rf.mu.Lock()
	fmt.Printf("[%d] currentTerm: %d, votedFor: %d, logSiliceLength: %+v, lastIncludedIndex: %d, lastIncludedTerm: %d, commitIndex: %d, lastApplied: %d\n", rf.me, rf.currentTerm, rf.votedFor, len(rf.log)-1, rf.lastIncludedIndex, rf.lastIncludedTerm, rf.commitIndex, rf.lastApplied)
	rf.mu.Unlock()
}

// LogStateWithNoLock 打印当前节点的日志状态，是一个调试方法。
func (rf *Raft) LogStateWithNoLock() {
	fmt.Printf("[%d] currentTerm: %d, votedFor: %d, logSiliceLength: %+v, lastIncludedIndex: %d, lastIncludedTerm: %d, commitIndex: %d, lastApplied: %d\n", rf.me, rf.currentTerm, rf.votedFor, len(rf.log)-1, rf.lastIncludedIndex, rf.lastIncludedTerm, rf.commitIndex, rf.lastApplied)
}

// TODO:
//
//	梳理快照相关方法的调用关系
//		1.InstallSnapshot 方法是 Follower 暴露给 Leader 调用的 RPC 方法，用于接收 Leader 发送的快照分块数据。
//	  		如果 Follower 日志记录过于落后，Leader 会发送快照分块数据给 Follower，以便 Follower 能够快速恢复到最新状态。
//	  		如果 Follower 接收了完整的快照数据后，需要将该快照数据应用到状态机，如何通知应用层状态机应用快照数据呢？
//	  		答案是通过 ApplyMsg 通道发送 ApplyMsg 消息给应用层状态机，ApplyMsg 中包含快照数据。
//	  		应用层状态机就会调用 CondInstallSnapshot 方法判断是否安装快照数据，然后更新应用索引 LastApplied。
//		2.CondInstallSnapshot 方法是应用层状态机接收到 ApplyMsg 消息后调用的，用于判断是否安装快照数据，并进行快照持久化。
//		3.Snapshot 方法是应用层状态机主动调用的，用于创建快照并持久化快照数据。
//
// 服务想要切换到快照。只有当 Raft 自从在 applyCh 上通信快照以来没有更新的信息时才这样做。
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {

	// 你的代码在这里 (2D)。
	rf.mu.Lock()
	defer rf.mu.Unlock()
	DPrintf("[%d] CondInstallSnapshot args: lastIncludedIndex: %d, lastIncludedTerm: %d, snapshotLength: %+v", rf.me, lastIncludedIndex, lastIncludedTerm, len(snapshot))

	// 如果请求的快照索引或任期小于等于 0，则不需要进行快照，因为 Leader 可能会发送空快照。
	if lastIncludedIndex <= 0 || lastIncludedTerm < 0 {
		DPrintf("[%d] CondInstallSnapshot reply: rejected 1 because args.lastIncludedIndex %d <= 0 or args.lastIncludedTerm %d < 0", rf.me, lastIncludedIndex, lastIncludedTerm)
		return false
	}

	// 获取当前节点的最后一个日志条目的索引
	lastLogIndex := rf.lastLogIndex()

	// 如果请求的快照索引小于等于当前节点的快照日志长度，且应用索引大于当前节点的快照日志长度，则不需要进行快照。
	if lastIncludedIndex <= rf.lastIncludedIndex && rf.lastApplied < rf.lastIncludedIndex {
		// rf.lastApplied < rf.lastIncludedIndex 说明该快照没有被应用，安装该快照。
		rf.clearLastSnapshotAndLogSlice()
	} else if lastIncludedIndex == rf.lastIncludedIndex && rf.lastApplied >= rf.lastIncludedIndex {
		// 拒绝快照请求，返回 false。
		DPrintf("[%d] CondInstallSnapshot reply: rejected 2 because args.lastIncludedIndex %d == rf.lastIncludedIndex %d and rf.lastApplied %d >= rf.lastIncludedIndex %d", rf.me, lastIncludedIndex, rf.lastIncludedIndex, rf.lastApplied)
		return false
	} else if lastIncludedIndex > rf.lastIncludedIndex && lastIncludedIndex <= lastLogIndex {
		// 执行到这里时，说明请求的快照索引在当前节点的日志范围内，需要根据情况截断日志。
		// 如果阶段点处的日志任期不匹配，则清空日志切片，安装请求中的快照。
		if rf.logTermWithoutCheck(lastIncludedTerm) != lastIncludedTerm {
			rf.clearLastSnapshotAndLogSlice()
		} else {
			// 如果阶段点处的日志任期匹配，则截断日志到阶段点处，并安装请求中的快照。
			entries := rf.log[rf.logIndex2sliceIndex(lastIncludedIndex+1):]
			rf.clearLogSlice()
			rf.log = append(rf.log, entries...)
		}
	} else {
		// 执行到这里时，说明请求的快照索引在当前节点的日志范围之外，直接清空日志切片并安装请求中的快照。
		rf.clearLastSnapshotAndLogSlice()
	}

	// 更新快照索引和任期
	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
	// 更新应用索引
	rf.lastApplied = lastIncludedIndex
	// 更新当前节点的快照完成状态
	rf.isSnapshotComplete = true
	// 持久化 Raft 状态。
	rf.persist()
	// 安装快照
	rf.persister.SaveStateAndSnapshot(rf.persister.ReadRaftState(), snapshot)
	DPrintf("[%d] CondInstallSnapshot reply: success, rf.lastIncludedIndex: %d, rf.lastIncludedTerm: %d, rf.logSliceLength: %d", rf.me, rf.lastIncludedIndex, rf.lastIncludedTerm, len(rf.log)-1)
	return true
}

// 服务表示它已经创建了一个包含所有信息直到并包括索引的快照。
// 这意味着服务不再需要通过（并包括）该索引的日志。
// Raft 现在应该尽可能地修剪其日志。
// TODO:snapshot 是已经压缩好的快照数据，index 是快照中包含的最后日志条目的索引值。
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// 你的代码在这里 (2D)。
	rf.mu.Lock()
	defer rf.mu.Unlock()
	DPrintf("[%d] Snapshot args: lastIncludedIndex: %d, snapshotLength: %+v", rf.me, index, len(snapshot))

	// 如果快照索引小于当前节点的快照日志长度，则不需要进行快照。
	if index < rf.lastIncludedIndex {
		DPrintf("[%d] Snapshot reply: rejected 1 because args.lastIncludedIndex %d <= rf.lastIncludedIndex %d", rf.me, index, rf.lastIncludedIndex)
		return
	} else if index <= rf.lastLogIndex() {
		// 截断日志到快照索引处。
		// 获取阶段点的日志条目的任期
		lastIncludedTerm, _ := rf.logTerm(index)
		entries := rf.log[rf.logIndex2sliceIndex(index)+1:]
		rf.clearLogSlice()
		rf.log = append(rf.log, entries...)
		rf.lastIncludedIndex = index
		rf.lastIncludedTerm = lastIncludedTerm
		// TODO:注意应用层保存快照数据，不能更新 raft 底层的 lastApplied 和 commitIndex状态。
		// 更新当前节点的快照完成状态
		rf.isSnapshotComplete = true
		// TODO:注意需要先持久化 Raft 状态，再保存快照数据。
		rf.persist()
		rf.persister.SaveStateAndSnapshot(rf.persister.ReadRaftState(), snapshot)
		DPrintf("[%d] Snapshot reply: success, rf.lastIncludedIndex: %d, rf.lastIncludedTerm: %d, rf.logSliceLength: %d", rf.me, rf.lastIncludedIndex, rf.lastIncludedTerm, len(rf.log)-1)
	} else {
		// 因为无法获取对应日志条目的任期，则该分支不应该处理
		DPrintf("[%d] Snapshot reply: rejected 2 because args.lastIncludedIndex %d >= rf.lastLogIndex %d", rf.me, index, rf.lastLogIndex())
	}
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
		DPrintf("[%d] RequestVote killed, args: %+v", rf.me, args)
		return
	}

	// 锁定 Raft 实例以保护共享状态。
	rf.mu.Lock()
	defer rf.mu.Unlock()

	DPrintf("[%d] RequestVote args: %+v", rf.me, args)

	// 如果请求的任期小于当前任期，则拒绝投票并返回当前任期。
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		DPrintf("[%d] RequestVote reply: %+v", rf.me, reply)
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
		rf.resetElectionResetTime()
		// 持久化 Raft 状态，保存新的投票状态。
		rf.persist()
	} else {
		reply.VoteGranted = false
	}
	// 设置回复的任期
	reply.Term = rf.currentTerm
	DPrintf("[%d] RequestVote reply: %+v", rf.me, reply)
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
	DPrintf("[%d] send RequestVote to [%d], args: %+v", rf.me, server, args)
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

	DPrintf("[%d] AppendEntries args: %+v", rf.me, args)

	// 检查请求的任期是否大于当前任期
	if args.Term < rf.currentTerm {
		// 如果请求的任期小于当前任期，则拒绝 AppendEntries 请求
		reply.Term = rf.currentTerm
		reply.Success = false
		DPrintf("[%d] AppendEntries reply: %+v", rf.me, reply)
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
	rf.resetElectionResetTime()

	// 初始化回复结构体
	reply.Term = rf.currentTerm
	reply.Success = false

	// 检查当前节点的快照是否完整，如果不完整，则拒绝 AppendEntries 请求。
	// TODO:防止残缺快照的节点一直接收 AppendEntries 请求，而应用层无法推进。
	if rf.lastApplied < rf.lastIncludedIndex {
		// 清空日志切片
		rf.clearLogSlice()
		reply.ConflictIndex = 1
		reply.ConflictTerm = -1
		DPrintf("[%d] AppendEntries reply: %+v", rf.me, reply)
		return
	}

	// 获取当前节点的最后一个日志条目索引
	lastLogIndex := rf.lastLogIndex()

	// args.PrevLogIndex 处的日志一致性检查和处理
	if args.PrevLogIndex != 0 {
		if args.PrevLogIndex < rf.lastIncludedIndex {
			// 如果 args.PrevLogIndex 小于当前节点的快照日志索引，则说明 args.PrevLogIndex 日志条目在快照之前，无法进行 args.PrevLogIndex 日志的任期对比。
			reply.ConflictIndex = rf.lastIncludedIndex
			reply.ConflictTerm = -1
		} else if args.PrevLogIndex == rf.lastIncludedIndex && args.PrevLogTerm != rf.lastIncludedTerm {
			// 如果 args.PrevLogIndex 等于当前节点的快照日志索引，说明 args.PrevLogIndex 日志条目在快照最后一个日志条目处，可以进行任期对比。
			// 如果 args.PrevLogIndex 处的日志条目任期与快照日志条目任期不匹配，且不能在本地范围内且在 rf.lastIncludedIndex 之前的日志中找到等于 args.PrevLogTerm 任期的日志条目，则只能将冲突点设置为 rf.lastIncludedIndex。
			reply.ConflictIndex = rf.lastIncludedIndex
			reply.ConflictTerm = rf.lastIncludedTerm
		} else if args.PrevLogIndex > rf.lastIncludedIndex && args.PrevLogIndex <= lastLogIndex && rf.log[rf.logIndex2sliceIndex(args.PrevLogIndex)].Term != args.PrevLogTerm {
			// 如果 args.PrevLogIndex 小于等于当前节点的最后一个日志条目索引，则说明 args.PrevLogIndex 日志条目在当前节点的日志范围内，可以进行任期对比。
			// 如果 args.PrevLogIndex 处的日志条目任期不匹配，则需要尝试在本地范围内且在 args.PrevLogIndex 之前找到等于 args.PrevLogTerm 任期的日志条目，则将冲突点设置为该任期的第一个日志条目的索引。
			conflictTerm := rf.log[rf.logIndex2sliceIndex(args.PrevLogIndex)].Term
			reply.ConflictIndex = args.PrevLogIndex
			reply.ConflictTerm = conflictTerm
			for i := args.PrevLogIndex - 1; i >= rf.lastIncludedIndex; i-- {
				if term, _ := rf.logTerm(i); term != conflictTerm {
					break
				} else {
					reply.ConflictIndex = i
				}
			}
		} else if args.PrevLogIndex > lastLogIndex {
			// 如果 args.PrevLogIndex 大于当前节点的最后一个日志条目索引，则说明请求的日志条目在当前节点的日志范围之外，无法处理。
			reply.ConflictIndex = lastLogIndex + 1
			reply.ConflictTerm = -1 // 因为无法判断请求的日志条目在当前节点的日志范围之外的任期，所以设置为 -1。
		}
	}

	// 如果存在冲突点，则拒绝 AppendEntries 请求
	if reply.ConflictIndex != 0 {
		// TODO:
		// 	不加下方这行代码时，测试 TestSnapshotInstallUnCrash2D 有时会通过不了，原因不明，感觉 go 也有 java 类似的内存可见性问题。
		// 	目前加与不加下方这行代码，测试 TestSnapshotInstallUnCrash2D 都能通过，遇不到不通过的情况了，原因不明。
		//rf.LogStateWithNoLock()
		DPrintf("[%d] AppendEntries reply: %+v", rf.me, reply)
		return
	}

	// args.PrevLogIndex 处日志匹配，接受请求的日志条目
	reply.Success = true
	// 找到一个插入点 - 在现有日志（从PrevLogIndex + 1开始）和 RPC中发送的新条目之间存在任期不匹配的位置。
	logInsertIndex := args.PrevLogIndex + 1
	newEntriesIndex := 0
	for {
		if logInsertIndex >= rf.lastLogIndex()+1 || newEntriesIndex >= len(args.Entries) {
			break
		}
		logInsertTerm, _ := rf.logTerm(logInsertIndex)
		if logInsertTerm != args.Entries[newEntriesIndex].Term {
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
		rf.log = append(rf.log[:rf.logIndex2sliceIndex(logInsertIndex)], args.Entries[newEntriesIndex:]...)
		entries := args.Entries[newEntriesIndex:]
		for _, entry := range entries {
			if entry.Command == nil {
				fmt.Printf("[%d] AppendEntries reply: %+v", rf.me, reply)
			}
		}
		// 持久化 Raft 状态，保存新的日志条目。
		rf.persist()
	}

	// 设置提交索引。
	if args.LeaderCommit > rf.commitIndex {
		if args.LeaderCommit < rf.lastLogIndex() {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = rf.lastLogIndex()
		}
		// 使用非阻塞方式向 logCommitEventCh 通道发送一个信号，表示有新的日志条目被提交。避免消费速度跟不上生产速度时因阻塞导致的死锁问题。
		select {
		case rf.logCommitEventCh <- struct{}{}:
		default:
			// 如果通道已满，则不发送信号，避免阻塞。
		}
	}
	//rf.LogStateWithNoLock()
	DPrintf("[%d] AppendEntries reply: %+v", rf.me, reply)
}

// 向服务器发送 AppendEntries RPC
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	DPrintf("[%d] send AppendEntries to [%d], args: %+v", rf.me, server, args)
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// InstallSnapshot RPC 参数结构体
type InstallSnapshotArgs struct {
	Term              int    // Leader 的任期
	LeaderId          int    // Leader 的 ID，用于 Follower 重定向客户端
	LastIncludedIndex int    // 快照中包含的最后日志条目的索引值
	LastIncludedTerm  int    // 快照中包含的最后日志条目的任期号
	Offset            int    // 分块在快照中的字节偏移量
	Data              []byte // 从偏移量开始的快照分块的原始字节
	Done              bool   // 如果这是最后一个分块则为 true
}

// InstallSnapshot RPC 回复结构体
type InstallSnapshotReply struct {
	Term              int // Follower 的 currentTerm ，用于 Leader 更新自身
	LastIncludedIndex int // Follower 的 LastIncludedIndex ，TODO:论文中没有提到这个字段，该字段用于优化 Leader 的 InstallSnapshot RPC 发送
	Offset            int // Follower 当前整个快照字节长度，TODO:论文中没有提到这个字段，该字段用于优化 Leader 的 InstallSnapshot RPC 发送。如果 Leader 和 Follower 的 LastIncludedIndex 一致，且 Offset < 0，说明 Follower 与 Leader 的快照一致，Leader 不用继续发送。
}

// InstallSnapshot RPC 处理程序
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	// 如果 Raft 实例已被杀死，则立即返回。
	if rf.killed() {
		return
	}

	// 锁定 Raft 实例以保护共享状态。
	rf.mu.Lock()
	defer rf.mu.Unlock()

	DPrintf("[%d] InstallSnapshot args: %+v", rf.me, args)

	// 检查请求的任期是否大于当前任期
	if args.Term < rf.currentTerm {
		// 如果请求的任期小于当前任期，则拒绝 InstallSnapshot 请求
		reply.Term = rf.currentTerm
		DPrintf("[%d] InstallSnapshot: reply: %+v", rf.me, reply)
		return
	}

	// 如果请求的任期大于当前节点的任期，则更新任期并转为跟随者
	if args.Term > rf.currentTerm {
		// 变为 Follower 状态
		rf.becomeFollower(args.Term)
		// 持久化 Raft 状态，保存新的任期。
		rf.persist()
	}

	// 重置选举超时时间
	rf.resetElectionResetTime()
	// 更新 Leader ID，用于 Follower 重定向客户端
	rf.leaderId = args.LeaderId

	// TODO:测试用例中存在网络波动，网络请求可能会乱序到达，所以需要处理乱序到达的 InstallSnapshot 请求，并且需要防抖处理，需要额外添加状态确定快照的发送者(用任期来判断，因为一个任期只有一个 Leader)。
	if args.LastIncludedIndex <= 0 || args.LastIncludedIndex < rf.lastIncludedIndex || args.LastIncludedIndex == rf.lastIncludedIndex && rf.lastApplied >= rf.lastIncludedIndex {
		reply.Term = rf.currentTerm
		reply.LastIncludedIndex = rf.lastIncludedIndex
		reply.Offset = -1
		DPrintf("[%d] InstallSnapshot: reply: %+v", rf.me, reply)
		return
	}

	// 更新当前节点的快照完成状态
	rf.isSnapshotComplete = false
	if args.LastIncludedIndex == rf.lastIncludedIndex {
		// 判断快照接收的任期是否与当前节点的快照接收任期相同，如果不同，说明是新的快照发送，无脑接收新的快照分块。在接收新的快照分块之前，需要清空当前节点的快照和日志切片。
		if args.Term != rf.lastSnapshotChunkReceiveTerm {
			// 更新当前节点的快照接收任期
			rf.lastSnapshotChunkReceiveTerm = args.Term
			// 清空当前节点的临时快照和日志切片
			rf.clearLastSnapshotAndLogSlice()
		}
		// 判断请求中的 Offset 是否等于当前节点的快照长度，如果相等，说明是连续的快照分块，可以直接追加到当前节点的快照
		if args.Offset == rf.readLastSnapshotLength() {
			// 追加 Leader 发送的快照分块到当前节点的快照
			ok := rf.writeLastSnapshotChunk(args.Offset, args.Data)
			if !ok {
				// 如果写入失败，则重置 Offset 为 0，表示下次需要重新发送快照分块
				reply.Offset = 0
			} else {
				// 如果写入成功，则需要判断请求中的 Done 字段是否为 true。
				if args.Done {
					// 更新回复的 Offset 为当前节点的快照长度
					reply.Offset = -1
					// TODO:更新当前节点的提交索引，注意只有在快照安装完成后才能更新。
					// TODO:注意，这里不能更新 rf.lastApplied，因为只有该快照真正在状态机中应用后，才会更新 rf.lastApplied。即调用 CondInstallSnapshot 方法时，才会更新 rf.lastApplied。
					rf.commitIndex = args.LastIncludedIndex
					// 更新当前节点的快照完成状态
					rf.isSnapshotComplete = true
					// 如果 Done 为 true，说明 Leader 发送的快照分块已经是最后一个分块，则需要向 applyCh 发送一个 ApplyMsg，表示快照已经应用到状态机。
					rf.applyCh <- ApplyMsg{
						SnapshotValid: true,
						Snapshot:      rf.lastSnapshot,
						SnapshotTerm:  rf.lastIncludedTerm,
						SnapshotIndex: rf.lastIncludedIndex,
					}
				} else {
					// 如果 Done 为 false，说明 Leader 还会继续发送快照分块，则更新回复的 Offset 为当前节点的快照长度
					reply.Offset = rf.readLastSnapshotLength()
				}
			}
		} else {
			// 如果不相等，说明是乱序的快照分块，拒绝该请求，并回复当前节点的快照长度，表示下次需要从该偏移量开始重新发送快照分块
			reply.Offset = rf.readLastSnapshotLength()
		}
	} else if args.LastIncludedIndex > rf.lastIncludedIndex {
		// 执行到这里时，说明 Leader 快照的索引大于当前节点的快照日志长度，说明 Leader 发送过来的快照包含了当前节点的快照，则需要更新当前节点的快照，但更新前需要判断 Leader 快照与当前节点的日志范围。
		// TODO:获取当前节点的最后一个日志条目索引，注意这里需要先获取 lastLogIndex，再去更新当前节点的快照索引和任期，不然逻辑会出错。
		lastLogIndex := rf.lastLogIndex()
		// 如果 Leader 快照的索引大于当前节点的最后一个日志条目索引，更新操作为:将当前节点的日志清空，并将 Leader 快照的索引和任期设置为当前节点的快照。
		if (args.LastIncludedIndex <= lastLogIndex && rf.logTermWithoutCheck(args.LastIncludedIndex) != args.LastIncludedTerm) || args.LastIncludedIndex > lastLogIndex {
			// 清空当前节点的日志，TODO:注意日志条目索引是从 1 开始的，所以需要在日志中添加一个哑元条目。
			rf.clearLastSnapshotAndLogSlice()
		} else if args.LastIncludedIndex <= lastLogIndex && rf.logTermWithoutCheck(args.LastIncludedIndex) == args.LastIncludedTerm {
			// args.LastIncludedIndex 处日志匹配，进行本地日志截断
			// 从 Leader 快照的索引进行截断
			entries := rf.log[rf.logIndex2sliceIndex(args.LastIncludedIndex)+1:]
			// 清空当前节点的日志切片
			rf.clearLogSlice()
			// 将截断后的日志条目添加到当前节点的日志切片中
			rf.log = append(rf.log, entries...)
			// 清空当前节点的快照
			rf.clearLastSnapshot()
		}
		// TODO:更新的逻辑应该放在后面，不然计算日志索引会出错。
		// 更新当前节点的快照索引和任期
		rf.lastIncludedIndex = args.LastIncludedIndex
		rf.lastIncludedTerm = args.LastIncludedTerm
		// 更新当前节点的快照接收任期
		rf.lastSnapshotChunkReceiveTerm = args.Term
		// 将 Leader 快照的分块数据写入当前节点的快照
		ok := rf.writeLastSnapshotChunk(args.Offset, args.Data)
		if !ok {
			// 如果写入失败，则重置 Offset 为 0，表示下次需要重新发送快照分块
			reply.Offset = 0
		} else {
			// 如果写入成功，则需要判断请求中的 Done 字段是否为 true。
			if args.Done {
				// 更新回复的 Offset 为当前节点的快照长度
				reply.Offset = -1
				// TODO:更新当前节点的提交索引，注意只有在快照安装完成后才能更新。
				// TODO:注意，这里不能更新 rf.lastApplied，因为只有该快照真正在状态机中应用后，才会更新 rf.lastApplied。即调用 CondInstallSnapshot 方法时，才会更新 rf.lastApplied。
				rf.commitIndex = args.LastIncludedIndex
				// 更新当前节点的快照完成状态
				rf.isSnapshotComplete = true
				// 如果 Done 为 true，说明 Leader 发送的快照分块已经是最后一个分块，则需要向 applyCh 发送一个 ApplyMsg，表示快照已经应用到状态机。
				rf.applyCh <- ApplyMsg{
					SnapshotValid: true,
					Snapshot:      rf.lastSnapshot,
					SnapshotTerm:  rf.lastIncludedTerm,
					SnapshotIndex: rf.lastIncludedIndex,
				}
			} else {
				// 如果 Done 为 false，说明 Leader 还会继续发送快照分块，则更新回复的 Offset 为当前节点的快照长度
				reply.Offset = rf.readLastSnapshotLength()
			}
		}
	}

	// 回复结构体
	reply.Term = rf.currentTerm
	reply.LastIncludedIndex = rf.lastIncludedIndex
	// 持久化 Raft 状态，保存新的快照索引和任期。
	rf.persist()
	DPrintf("[%d] InstallSnapshot reply: %+v", rf.me, reply)
}

// 向服务器发送 InstallSnapshot RPC
func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	DPrintf("[%d] send InstallSnapshot to [%d], args: %+v", rf.me, server, args)
	ok := rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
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

	DPrintf("[%d] Start command: %v", rf.me, command)
	// 创建一个日志条目，并将其添加到 Raft 日志中
	rf.log = append(rf.log, LogEntry{command, rf.currentTerm})
	index = rf.lastLogIndex()
	term = rf.currentTerm
	// 持久化 Raft 状态，保存新的日志条目。
	rf.persist()
	// 通知心跳协程立即发送心跳，以便尽快将日志条目复制到其他节点。
	// TODO:
	// 		注意这里必须使用进行非阻塞发送，避免阻塞当前协程。如果是阻塞发送，可能会发生死锁。
	// 		当前 Start 线程持有锁，阻塞在这里，startLeaderHeartbeat 线程从定时器通道获得信号，而不是从 startCommandCh 通道获得信号时，调用 leaderSendAppendEntriesAndInstallSnapshot() 方法发送心跳时，就会产生死锁。
	//		由于 logEventCh 是日志提交通知通道，必须要求强一致性，不能使用非阻塞发送。
	select {
	case rf.startCommandCh <- struct{}{}:
	default:
		// 如果通道满了就忽略，因为已经有待处理的心跳请求
	}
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
	DPrintf("[%d] is killed", rf.me)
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
	//rf.resetElectionResetTime()
}

// resetElectionResetTime 重置选举超时时间。
// 该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态
func (rf *Raft) resetElectionResetTime() {
	// 重置选举超时时间
	rf.electionResetTime = time.Now()
}

// 应用日志压缩技术后，log 切片中的日志会压缩为快照，log 切片中的日志条目会被清空。新增的日志条目会被添加到 log 切片中，注意 log 切片中日志条目索引仍然从 1 开始。
// 注意 log[i]对应日志条目的"递增索引或真实日志索引logIndex"为 lastIncludedIndex + i >= 1。其中 lastIncludedIndex 是快照中包含的最后日志条目的索引值(lastIncludedIndex >= 0)，i 是"切片索引sliceIndex"，log[0] 是哑元条目，log[1] 是第一个实际的日志条目(i >= 1)。
// 该函数将日志索引转换为切片索引，切片索引从 1 开始。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享
func (rf *Raft) logIndex2sliceIndex(logIndex int) (sliceIndex int) {
	// 如果日志索引小于等于快照中包含的最后日志条目的索引，则返回 0
	if logIndex <= rf.lastIncludedIndex {
		return 0
	}
	// 否则返回日志索引减去快照中包含的最后日志条目的索引
	return logIndex - rf.lastIncludedIndex
}

// 将切片索引转换为日志索引，切片索引从 1 开始。
func (rf *Raft) sliceIndex2logIndex(sliceIndex int) (logIndex int) {
	// 如果切片索引小于等于 0，则返回 0
	if sliceIndex <= 0 {
		return 0
	}
	// 否则返回快照中包含的最后日志条目的索引加上切片索引
	return rf.lastIncludedIndex + sliceIndex
}

// lastLogIndex 返回此服务器的最后一个日志索引 (如果没有日志则返回 0)。
// 该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) lastLogIndex() int {
	// 应用日志压缩技术后，log 切片中的日志会压缩为快照，log 切片中的日志条目会被清空。
	if len(rf.log) <= 1 {
		return rf.lastIncludedIndex // 返回快照中包含的最后日志条目的索引
	}
	// 返回最后一个日志条目的索引
	return rf.sliceIndex2logIndex(len(rf.log) - 1)
}

// lastLogTerm 返回此服务器的最后一个日志条目的任期 (如果没有日志则返回 -1)。
func (rf *Raft) lastLogTerm() int {
	// 应用日志压缩技术后，log 切片中的日志会压缩为快照，log 切片中的日志条目会被清空。
	if len(rf.log) <= 1 {
		return rf.lastIncludedTerm // 返回快照中包含的最后日志条目的任期
	}
	// 返回最后一个日志条目的任期
	return rf.log[len(rf.log)-1].Term // 最后一个日志条目的任期
}

// lastLogIndexAndTerm 返回此服务器的最后一个日志索引和最后一个日志条目的任期 (如果没有日志则返回，日志索引返回0，任期返回-1)。
// 该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) lastLogIndexAndTerm() (int, int) {
	// 应用日志压缩技术后，log 切片中的日志会压缩为快照，log 切片中的日志条目会被清空。
	if len(rf.log) <= 1 {
		return rf.lastIncludedIndex, rf.lastIncludedTerm // 返回快照中包含的最后日志条目的索引和任期
	}
	// 返回最后一个日志条目的索引和任期
	lastLogIndex := rf.sliceIndex2logIndex(len(rf.log) - 1)
	lastLogTerm := rf.log[len(rf.log)-1].Term // 最后一个日志条目的任期
	return lastLogIndex, lastLogTerm
}

// logTerm 返回此服务器的指定日志索引的任期。因为 LastIncludedIndex 以前的日志条目已经被快照覆盖，所以只能查询快照及其之后的日志条目。
// bool 类型的返回值表示查询是否成功，如果日志索引小于快照中包含的最后日志条目的索引，则返回 false。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享
func (rf *Raft) logTerm(logIndex int) (int, bool) {
	// 如果日志索引小于等于快照中包含的最后日志条目的索引，则返回 -1
	if logIndex < rf.lastIncludedIndex {
		return -1, false
	} else if logIndex == rf.lastIncludedIndex {
		if rf.lastIncludedIndex == 0 {
			// 如果快照中没有包含任何日志条目，则返回 -1
			return -1, false
		} else {
			// 如果日志索引等于快照中包含的最后日志条目的索引，则返回快照中包含的最后日志条目的任期
			return rf.lastIncludedTerm, true
		}
	}
	// 将日志索引转换为切片索引
	sliceIndex := rf.logIndex2sliceIndex(logIndex)
	// 如果切片索引在日志切片范围内，则返回对应的日志条目的任期
	if sliceIndex < len(rf.log) {
		return rf.log[sliceIndex].Term, true
	} else {
		// 如果切片索引不在日志切片范围内，则返回 -1
		return -1, false
	}
}

// logTerm 返回此服务器的指定日志索引的任期。因为 LastIncludedIndex 以前的日志条目已经被快照覆盖，所以只能查询快照及其之后的日志条目。
// bool 类型的返回值表示查询是否成功，如果日志索引小于快照中包含的最后日志条目的索引，则返回 false。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享
func (rf *Raft) logTermWithoutCheck(logIndex int) int {
	// 如果日志索引小于等于快照中包含的最后日志条目的索引，则返回 -1
	if logIndex < rf.lastIncludedIndex {
		return -1
	} else if logIndex == rf.lastIncludedIndex {
		if rf.lastIncludedIndex == 0 {
			// 如果快照中没有包含任何日志条目，则返回 -1
			return -1
		} else {
			// 如果日志索引等于快照中包含的最后日志条目的索引，则返回快照中包含的最后日志条目的任期
			return rf.lastIncludedTerm
		}
	}
	// 将日志索引转换为切片索引
	sliceIndex := rf.logIndex2sliceIndex(logIndex)
	// 如果切片索引在日志切片范围内，则返回对应的日志条目的任期
	if sliceIndex < len(rf.log) {
		return rf.log[sliceIndex].Term
	} else {
		// 如果切片索引不在日志切片范围内，则返回 -1
		return -1
	}
}

// updateCommitIndex 更新提交索引，确保提交索引不小于快照中包含的最后日志条目的索引。
// 该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态
func (rf *Raft) updateCommitIndex() {
	// 日志提交逻辑
	savedCommitIndex := rf.commitIndex
	for i := rf.logIndex2sliceIndex(rf.commitIndex + 1); i < len(rf.log); i++ {
		// TODO: 注意这里使用的是实时变化的变量 rf.currentTerm，而不是使用的快照 savedCurrentTerm，因为只有实时 Leader 才能提交日志条目。
		if rf.log[i].Term == rf.currentTerm {
			// TODO:matchCount 是一个计数器，用来计算有多少个对等节点的 matchIndex 大于等于 i，如果对等节点的 matchIndex 大于等于 j，则说明该日志条目已经被对等节点接收了。
			matchCount := 1
			for j := 0; j < len(rf.peers); j++ {
				if j != rf.me && rf.matchIndex[j] >= rf.sliceIndex2logIndex(i) {
					matchCount++ // 统计对等节点的 matchIndex 大于等于 i 的数量
				}
			}
			// 如果 matchCount 大于集群大小的一半，则说明该日志条目已经被大多数对等节点接收了，可以提交。
			if matchCount > len(rf.peers)/2 {
				rf.commitIndex = rf.sliceIndex2logIndex(i)
			}
		}
	}
	// 如果提交索引发生变化，则通知应用层。
	if rf.commitIndex > savedCommitIndex {
		// 使用非阻塞方式向 logCommitEventCh 通道发送一个信号，表示有新的日志条目被提交。
		select {
		case rf.logCommitEventCh <- struct{}{}:
		default:
			// 如果通道已满，则不发送信号，避免阻塞。
		}
	}
}

// 使用当前 raft 节点作为候选人启动一次新的选举。
// 使用时需要锁定 Raft 实例以保护共享状态。
func (rf *Raft) startElection() {
	DPrintf("[%d] starting election", rf.me)
	rf.state = Candidate        // 切换到 Candidate 状态
	rf.currentTerm += 1         // 增加当前任期
	rf.votedFor = rf.me         // 投票给自己
	rf.resetElectionResetTime() // 重置选举超时时间
	receivedVoteCount := 1      // 计数已收到的投票，初始为 1（自己）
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
						rf.resetElectionResetTime()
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
	rf.resetElectionResetTime()
}

// startLeader 将当前节点切换为领导者状态并开始心跳处理。
// 要求在调用此函数之前锁定 Raft 实例以保护共享状态。
func (rf *Raft) startLeader() {
	// 如果当前状态不是 Candidate，则不进行任何操作
	if rf.state != Candidate {
		return
	}
	DPrintf("[%d] starting leader", rf.me)
	rf.state = Leader                           // 切换到 Leader 状态
	rf.nextIndex = make(map[int]int)            // 初始化 nextIndex
	rf.matchIndex = make(map[int]int)           // 初始化 matchIndex
	rf.lastIncludedIndexMap = make(map[int]int) // 初始化 lastIncludedIndexMap
	rf.snapshotOffsetMap = make(map[int]int)    // 初始化 snapshotOffsetMap
	// 初始化 nextIndex 和 matchIndex
	for peerId := 0; peerId < len(rf.peers); peerId++ {
		if peerId != rf.me { // 不需要为自己设置
			rf.nextIndex[peerId] = rf.lastLogIndex() // 设置 nextIndex 为快照中包含的最后日志条目的索引
			rf.matchIndex[peerId] = 0                // 初始化匹配索引为 0
		}
	}

	// 初始化 lastIncludedIndexMap 和 lastIncludedTermMap
	for peerId := 0; peerId < len(rf.peers); peerId++ {
		if peerId != rf.me { // 不需要为自己设置
			rf.lastIncludedIndexMap[peerId] = 0 // 设置 lastIncludedIndexMap 为快照中包含的最后日志条目的索引
			rf.snapshotOffsetMap[peerId] = 0    // 初始化 snapshotOffsetMap 为 0
		}
	}

	// 用于 raft 新 Leader 提交空日志，达到提交老 Leader 保存但未提交的日志条目，是为 KVServer 服务的。
	// TODO:具体原因: raft 选举后假如当前 term 没有新 start 的 entry，那么之前 term 遗留下的 entry 永远不会 commit，这样会导致 KVServer 层之前的请求一直等待，无法返回。
	// TODO:加了这行代码后，raft 相关测试有些就通过不了了。
	//go rf.Start(EmptyCommand{})

	// 启动领导者心跳处理
	go rf.startLeaderHeartbeat()
}

// CheckEmptyLogForLeader 在当前节点是 Leader 时进行空日志检测，判断在当前节点身为 Leader 时，是否在当前任期内是否提交过日志条目。
// true 表示在当前任期内提交过日志条目，false 表示没有提交过日志条目。
// 该方法用于暴露给应用层使用。
func (rf *Raft) CheckEmptyLogForLeader() bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 如果 Raft 实例已被杀死，则返回 false。
	if rf.killed() {
		return false
	}

	// 如果当前状态不是 Leader，则返回 false
	if rf.state != Leader {
		return false
	}

	// 特殊判断
	if len(rf.log) <= 1 || rf.lastIncludedTerm != rf.currentTerm {
		return false
	}

	// 遍历日志切片，检查在当前任期内是否有日志条目
	for i := len(rf.log) - 1; i > 0; i-- {
		if rf.log[i].Term > rf.currentTerm {
			return false
		}
		if rf.log[i].Term == rf.currentTerm {
			return true
		}
		if rf.log[i].Term < rf.currentTerm {
			return false
		}
	}
	return false
}

// startLeaderHeartbeat 定时发送心跳，每隔 heartbeatTimeout 时间发送一次心跳。
func (rf *Raft) startLeaderHeartbeat() {
	DPrintf("[%d] starting leader heartbeat", rf.me)
	// 初始化心跳定时器
	rf.mu.Lock()
	rf.heartbeatTimer = time.NewTimer(HeartbeatInterval) // 设置心跳定时器为 HeartbeatInterval
	rf.mu.Unlock()
	// 立即发送一次心跳
	rf.leaderSendAppendEntriesAndInstallSnapshot()
	for rf.killed() == false {
		doSend := false
		// 监听定时器 rf.heartbeatTimer.C 通道和 rf.startCommandCh 通道。
		select {
		// 监听定时器的通道 rf.heartbeatTimer.C
		case <-rf.heartbeatTimer.C:
			doSend = true

			// 重置定时器，使其在 HeartbeatInterval 后再次触发。
			rf.heartbeatTimer.Stop()
			rf.heartbeatTimer.Reset(HeartbeatInterval)
		// 监听 startCommandCh 通道
		case _, ok := <-rf.startCommandCh:
			// TODO:当 startCommandCh 通道被关闭时，ok 变量为 false，会执行 else 分支结束当前线程。
			if ok {
				doSend = true
			} else {
				DPrintf("[%d] startCommandCh is closed, stopping leader heartbeat", rf.me)
				return
			}

			// 重置定时器为心跳超时时间。
			// TODO:
			// 	1.这段代码的作用是处理定时器的排空操作，这是 Go 语言中处理定时器重置时的一个常见模式。
			//  2.当调用 timer.Stop() 方法时，如果定时器已经过期且事件已经发送到通道，但还没有被接收，那么 timer.Stop() 会返回 false。在这种情况下，你需要从通道中读取这个事件，否则它会一直留在通道中。
			// 	3.timer.Stop() - 尝试停止定时器，并检查返回值
			// 		3.1 如果返回 true，说明定时器成功停止，还没有发送事件到通道
			//		3.2 如果返回 false，说明定时器已经过期，事件已经发送到通道或者定时器已经被停止。代码 <-timer.C 的作用是从通道中读取并丢弃那个已经发送但未被接收的事件。
			//  4.这种操作确保了在重置定时器之前，通道 timer.C 中没有残留的事件，避免了定时器行为的不确定性。如果不这样做，可能会导致在重置后立即触发，因为通道中已经有一个未处理的事件。
			if !rf.heartbeatTimer.Stop() {
				<-rf.heartbeatTimer.C
			}
			// 重置定时器，使其在 HeartbeatInterval 后再次触发。
			rf.heartbeatTimer.Reset(HeartbeatInterval)
		}

		if doSend {
			// 如果不再是领导者，停止心跳循环。
			rf.mu.Lock()
			if rf.state != Leader {
				rf.mu.Unlock()
				return
			}
			rf.mu.Unlock()
			// 领导者发送心跳给所有对等节点
			rf.leaderSendAppendEntriesAndInstallSnapshot()
		}
	}
}

// leaderSendAppendEntries 向所有其他服务器发送 AppendEntries RPC 和 InstallSnapshot RPC。
func (rf *Raft) leaderSendAppendEntriesAndInstallSnapshot() {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return // 如果当前状态不是 Leader，则不发送 AppendEntries RPC 和 InstallSnapshot RPC。
	}

	// 遍历所有其他服务器并发送 AppendEntries RPC
	for peerId := 0; peerId < len(rf.peers); peerId++ {
		if peerId != rf.me {
			if rf.nextIndex[peerId] > rf.lastIncludedIndex {
				// 如果 nextIndex 大于快照中包含的最后日志条目的索引，则发送 AppendEntries RPC
				go rf.leaderSendAppendEntries(peerId)
			} else {
				// 如果 nextIndex 小于等于快照中包含的最后日志条目的索引，则发送 InstallSnapshot RPC
				go rf.leaderSendInstallSnapshot(peerId)
			}
		}
	}
	rf.mu.Unlock()
}

// leaderSendAppendEntries 向对应 peerId 服务器发送 AppendEntries RPC。
func (rf *Raft) leaderSendAppendEntries(peerId int) {
	// 访问 raft 的状态需要加锁。
	rf.mu.Lock()
	// 如果当前状态不是 Leader，则不发送 AppendEntries RPC。
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	// 保存当前任期快照
	savedCurrentTerm := rf.currentTerm
	ni := rf.nextIndex[peerId]
	prevLogIndex := ni - 1
	prevLogTerm, _ := rf.logTerm(prevLogIndex)
	sliceIndex := rf.logIndex2sliceIndex(ni)
	var entries []LogEntry
	if sliceIndex >= 1 {
		entries = rf.log[sliceIndex:]
	} else {
		entries = make([]LogEntry, 0)
	}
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
			rf.resetElectionResetTime()
			// 持久化 Raft 状态，保存新的任期。
			rf.persist()
			return
		} else if rf.state == Leader && savedCurrentTerm == reply.Term { // TODO:注意这里需要检查当前节点的状态是否仍然是 Leader，并且回复的任期与发送时的任期相同，即需要与 savedCurrentTerm 发送时的快照比较，而不是与 rf.currentTerm 比较。
			// 更新 nextIndex 和 matchIndex 逻辑
			// 如果回复成功，说明发送的日志条目与对等节点的相关日志条目匹配。
			if reply.Success {
				rf.nextIndex[peerId] = ni + len(entries)
				rf.matchIndex[peerId] = rf.nextIndex[peerId] - 1
				rf.updateCommitIndex() // 更新提交索引
			} else {
				// 如果对等节点的回复失败，则更新对等节点相关的 nextIndex。
				// TODO:注意日志条目索引是从 1 开始的。
				if reply.ConflictTerm >= 0 { //TODO:之前这里写成 reply.ConflictTerm >= 1，属于错误判断，应更正为 reply.ConflictTerm >= 0
					lastIndexOfTerm := 0
					for i := len(rf.log) - 1; i >= 1; i-- {
						if rf.log[i].Term == reply.ConflictTerm {
							lastIndexOfTerm = i
							break
						}
					}
					lastIndexOfTerm = rf.sliceIndex2logIndex(lastIndexOfTerm)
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
}

// leaderSendInstallSnapshot 向对应 peerId 服务器发送 InstallSnapshot RPC。
func (rf *Raft) leaderSendInstallSnapshot(peerId int) {
	// 访问 raft 的状态需要加锁。
	rf.mu.Lock()

	// 如果当前状态不是 Leader，则不发送 InstallSnapshot RPC。
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	// 如果对等节点的快照索引大于当前节点的快照索引，则不需要发送 InstallSnapshot RPC。
	if rf.lastIncludedIndexMap[peerId] > rf.lastIncludedIndex {
		// 更新对等节点的 nextIndex
		rf.nextIndex[peerId] = rf.lastIncludedIndex + 1
		rf.mu.Unlock()
		return
	}

	// 保存当前 Leader 的相关信息
	savedCurrentTerm := rf.currentTerm
	lastIncludedIndex := rf.lastIncludedIndex
	lastIncludedTerm := rf.lastIncludedTerm
	offset := rf.snapshotOffsetMap[peerId]

	// 如果对等节点的快照偏移量小于 0，则说明对等节点与 Leader 的快照一致，不需要发送 InstallSnapshot RPC。
	if rf.lastIncludedIndexMap[peerId] == rf.lastIncludedIndex && offset < 0 {
		rf.nextIndex[peerId] = rf.lastIncludedIndex + 1 // 更新对等节点的 nextIndex
		rf.mu.Unlock()
		return
	} else if rf.lastIncludedIndexMap[peerId] < lastIncludedIndex && offset < 0 {
		// 如果对等节点的快照偏移量小于 0，则说明对等节点与 Leader 的快照不一致，需要发送 InstallSnapshot RPC。
		offset = 0 // 重置偏移量为 0
	}

	// 读取应发送的快照数据
	data, done := rf.readSnapshotChunk(offset)
	rf.mu.Unlock()

	// 初始化 InstallSnapshotArgs 和 InstallSnapshotReply
	args := InstallSnapshotArgs{
		Term:              savedCurrentTerm,  // 当前节点的任期
		LeaderId:          rf.me,             // 当前节点的 ID
		LastIncludedIndex: lastIncludedIndex, // 快照中包含的最后日志条目的索引值
		LastIncludedTerm:  lastIncludedTerm,  // 快照中包含的最后日志条目的任期号
		Offset:            offset,            // 分块在快照中的字节偏移量
		Data:              data,              // 从持久化存储中读取快照数据
		Done:              done,              // 如果这是最后一个分块则为 true
	}
	reply := InstallSnapshotReply{}

	// 发送 InstallSnapshot RPC
	ok := rf.sendInstallSnapshot(peerId, &args, &reply)
	if ok {
		// 锁定 Raft 实例以保护共享状态。
		rf.mu.Lock()
		defer rf.mu.Unlock()
		// 如果对等节点的回复的任期大于当前节点的任期
		if reply.Term > rf.currentTerm {
			rf.becomeFollower(reply.Term)
			rf.resetElectionResetTime() // 重置选举超时时间
			// 持久化 Raft 状态，保存新的任期。
			rf.persist()
			return
		}

		// 执行到这里时，说明对等节点的回复的任期与当前节点的任期相同。
		if rf.state == Leader && reply.Term == savedCurrentTerm { // TODO:注意这里需要检查当前节点的状态是否仍然是 Leader，并且回复的任期与发送时的任期相同，即需要与 savedCurrentTerm 发送时的快照比较，而不是与 rf.currentTerm 比较。
			// 更新对等节点的快照索引
			rf.lastIncludedIndexMap[peerId] = reply.LastIncludedIndex
			if reply.LastIncludedIndex > rf.lastIncludedIndex {
				return
			} else {
				// 如果对等节点的快照索引小于等于当前节点的快照索引，则更新对等节点的 snapshotOffsetMap，只有发送完所有快照分块后，才会更新对等节点的 nextIndex。
				if done {
					// 如果这是最后一个分块，则更新对等节点的 nextIndex
					rf.nextIndex[peerId] = rf.lastIncludedIndex + 1 // 更新对等节点的 nextIndex
					rf.matchIndex[peerId] = rf.lastIncludedIndex    // 更新对等节点的 matchIndex
					rf.snapshotOffsetMap[peerId] = -1               // 更新对等节点的 snapshotOffsetMap
				} else {
					rf.snapshotOffsetMap[peerId] = reply.Offset
				}
			}
		}
	}
}

// readSnapshotChunk 从持久化存储中读取快照分块数据。
// offset 是分块在快照中的字节偏移量。
// 返回值是一个字节切片和一个布尔值，布尔值表示是否将读完了快照数据。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) readSnapshotChunk(offset int) ([]byte, bool) {
	// 如果 offset 小于 0，则返回空切片
	if offset < 0 {
		return []byte{}, false
	}
	// 从持久化存储中读取快照数据
	data := rf.persister.ReadSnapshot()
	// 如果 offset 大于等于快照数据的长度，则返回空切片
	if offset >= len(data) {
		return []byte{}, true // 返回空切片和 true，表示已经读完了快照数据
	}
	// 从 offset 位置开始读取快照数据，最多读取 SnapshotChunkSize 字节
	end := offset + SnapshotChunkSize
	if end > len(data) {
		end = len(data) // 如果 end 超过了快照数据的长度，则将 end 设置为快照数据的长度
	}
	// 返回从 offset 到 end 的快照数据切片和一个布尔值，表示是否将读完了快照数据
	return data[offset:end], end == len(data) // 如果 end 等于快照数据的
}

// clearLastSnapshot 清除当前节点的快照。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) clearLastSnapshot() {
	// 清除快照数据
	rf.lastSnapshot = []byte{} // 重置快照数据
}

// clearLogSlice 清除当前节点的日志切片。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) clearLogSlice() {
	rf.log = make([]LogEntry, 1) // 重置日志切片，只保留哑元条目
}

// clearLastSnapshotAndLogSlice 清除当前节点的快照和日志切片。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) clearLastSnapshotAndLogSlice() {
	// 清除快照数据
	rf.lastSnapshot = []byte{}
	// 清除日志切片
	rf.log = make([]LogEntry, 1) // 重置日志切片，只保留哑元条目
}

// writeLastSnapshotChunk 将快照分块数据写入持久化存储，该函数只能进行追加操作。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享状态。
func (rf *Raft) writeLastSnapshotChunk(offset int, data []byte) bool {
	// 如果 offset 小于 0，则返回 false
	if offset < 0 {
		return false
	}
	// 从指定偏移量进行写入快照数据
	if offset == len(rf.lastSnapshot) {
		// 如果 offset 等于快照数据的长度，则将新的快照数据追加到快照中
		rf.lastSnapshot = append(rf.lastSnapshot, data...)
		return true
	}
	return false
}

// readLastSnapshotLength 从持久化存储中读取快照数据的长度。
// 注意：该函数需要在锁定 Raft 实例的情况下调用，以保护共享
func (rf *Raft) readLastSnapshotLength() int {
	return len(rf.lastSnapshot)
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
	rf.resetElectionResetTime()
	rf.mu.Unlock()

	// 随机化选举超时时间，范围在 150ms 到 300ms 之间，防止多个节点同时启动选举，导致选举冲突。
	timeout := rf.randBetweenTime(150, 300)
	DPrintf("[%d] election timeout: %v", rf.me, timeout)

	// 创建了一个定时器，每隔 10ms 固定时间，向定时器对应的通道发送一个信号。TODO:注意这里使用newTimer()。
	timer := time.NewTimer(ElectionTimerInterval)

	for rf.killed() == false {

		// 你的代码在这里检查是否应该启动领导者选举，并使用 time.Sleep() 随机化睡眠时间。
		// TODO:这里使用定时器代替 time.Sleep()，睡眠的目的是防止多个节点同时启动选举，导致选举冲突。
		<-timer.C // 等待定时器的信号

		// 重置定时器，使其在 ElectionTimerInterval 后再次触发。
		timer.Stop()
		timer.Reset(ElectionTimerInterval)

		//// TODO:随机化选举超时时间，注意这个超时时间需要在循环内重新计算。在 becomeFollower 函数中重置选举超时时间的前提下，如果当前节点的超时时间比其他节点长，当前节点比其他节点的日志状态新，其他节点也无法获得投票，集群无法收敛出一个 Leader，当前节点也无法发起选举，一直处于饥饿状态。
		//timeout := rf.randBetweenTime(150, 300)

		// 计算当前时间与上次重置选举超时时间之间的差值
		elapsedTime := time.Now().Sub(rf.electionResetTime)

		// 锁定 Raft 实例以保护共享状态。
		rf.mu.Lock()
		// TODO:因为当前节点的快照可能不完整，但拥有完整的日志条目，所以在检查是否需要启动选举之前，防止残缺快照的节点破坏上层状态机的应用逻辑。
		if rf.lastApplied < rf.lastIncludedIndex {
			// 如果应用索引小于快照中包含的最后日志条目的索引，说明当前节点接收到的快照分块不完整，直到快照分块接收完成后，会自动将应用索引更新为快照中包含的最后日志条目的索引，然后向状态机应用快照分块。
			DPrintf("[%d] lastApplied < lastIncludedIndex, waiting for snapshot to complete", rf.me)
			rf.mu.Unlock()
			continue
		}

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
	// 创建一个定时器，每隔 CheckApplyInterval 向 logCommitEventCh 通道发送一个信号。
	timer := time.NewTimer(CheckApplyInterval)
	defer timer.Stop() // 确保在函数结束时停止定时器
	for rf.killed() == false {
		select {
		// 监听 timer.C 通道的事件，定时向 logCommitEventCh 通道发送一个信号，检查是否有新的日志条目需要提交。
		case <-timer.C:
			// 使用非阻塞方式向 logCommitEventCh 通道发送一个信号，表示有新的日志条目被提交。避免消费速度跟不上生产速度时因阻塞导致的死锁问题。
			select {
			case rf.logCommitEventCh <- struct{}{}:
			default:
				// 如果通道已满，则不发送信号，避免阻塞。
			}
			// 重置定时器，使其在 CheckApplyInterval 后再次触发。
			timer.Stop()
			timer.Reset(CheckApplyInterval)
		// 监听 logCommitEventCh 通道的事件，处理提交日志事件。
		case <-rf.logCommitEventCh:
			rf.mu.Lock()
			// TODO:如果应用索引小于快照中包含的最后日志条目的索引，说明当前节点接收到的快照分块不完整，直到快照分块接收完成后，会自动将应用索引更新为快照中包含的最后日志条目的索引，然后向状态机应用快照分块。
			if rf.lastApplied < rf.lastIncludedIndex {
				rf.mu.Unlock()
				continue
			}
			// TODO:
			// 	注意，只有快照是完整的情况下，才会能将日志条目应用到状态机，不然会出现应用顺序问题。
			// 保存上次已应用的日志索引
			savedLastApplied := rf.lastApplied
			// 提取相关日志
			var entries []LogEntry
			if rf.commitIndex > rf.lastApplied {
				entries = rf.log[rf.logIndex2sliceIndex(rf.lastApplied+1):rf.logIndex2sliceIndex(rf.commitIndex+1)]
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
			// 重置定时器，使其在 CheckApplyInterval 后再次触发。
			if !timer.Stop() {
				<-timer.C // 如果定时器已经触发，则从通道中读取并丢弃事件
			}
			timer.Reset(CheckApplyInterval)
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
	labgob.Register(EmptyCommand{})
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// 你的初始化代码在这里 (2A, 2B, 2C)。
	rf.applyCh = applyCh
	rf.commitIndex = 0                           // 初始化已提交日志条目的索引为 0
	rf.lastApplied = 0                           // 初始化已应用到状态机的日志条目索
	rf.logCommitEventCh = make(chan struct{}, 1) // 创建一个用于日志提交事件的通知通道，TODO:使用容量为1的缓冲通道，如果不带参数，则是无缓冲通道，发送和接收操作必须同时进行，否则会阻塞。
	rf.log = append(rf.log, LogEntry{})          // 初始化日志条目，添加一个哑元日志
	rf.lastIncludedIndex = 0                     // 初始化快照中包含的最后日志条目的索引为 0
	rf.lastIncludedTerm = -1                     // 初始化快照中包含的最后日志条目的任期为 -1
	rf.lastSnapshotChunkReceiveTerm = -1         // 初始化接收到的快照的任期为 -1
	rf.lastSnapshot = []byte{}                   // 初始化快照数据为空切片
	rf.startCommandCh = make(chan struct{}, 1)   // StartCommand 通知通道，TODO:使用容量为1的缓冲通道，如果不带参数，则是无缓冲通道，发送和接收操作必须同时进行，否则会阻塞。即使有多个连续的 Start() 调用，也只会触发一次心跳。
	rf.isSnapshotComplete = true

	// 从崩溃前持久化的状态初始化
	rf.readPersist(persister.ReadRaftState())
	//rf.LogStateWithLock()

	// 启动 Raft 的事件循环，处理选举、日志提交等事件。
	rf.startEventLoop()

	DPrintf("[%d] start Raft server", rf.me)

	return rf
}
