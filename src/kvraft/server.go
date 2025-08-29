package kvraft

import (
	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
	"bytes"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

const Debug = true

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf("[Server]"+format, a...)
	}
	return
}

type Op struct {
	// 在这里定义你的字段。
	// 字段名必须以大写字母开头，否则 RPC 会出错。
	// TODO:以下是 client 向 server 发送的请求所需的字段
	ClientId  int64  // 客户端唯一标识
	RequestId int64  // 请求的唯一标识
	OpType    string // 操作类型，GET， PUT 或 APPEND
	Key       string // 键
	Value     string // 值

	// TODO:以下是 server 内部使用的字段
	ServerId     int    // 服务器 ID，表示该操作是在哪个服务器上执行的，用于消息订阅判断
	ResultValue  string // GET 操作的结果值
	ResultFound  bool   // GET、PUT、APPEND 操作是否找到键
	IsOldRequest bool   // 用于去重的字段，表示是否是过时请求
}

type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32 // 由 Kill() 设置

	maxraftstate int // 如果日志变得很大，则进行快照

	// 在这里添加你的定义。
	// ds 是实现KV数据库的底层数据存储。
	ds DataStore

	// lastRequestIdPerClient 帮助去重客户端请求。它存储了每个客户端被updater应用的最后一个请求id；
	// 假设客户端id是唯一的（作为此映射的键），并且对于每个客户端，其请求id（此映射中的值）是唯一且单调递增的。
	lastRequestIdPerClient map[int64]int64

	// commitSubs 是当前在此服务中活跃的提交订阅。
	// 有关更多详细信息，请参阅createCommitSubscription方法。
	commitSubs map[int]chan Op
}

// createCommitSubscription 为特定日志索引创建一个"提交订阅"。
// 它被提交命令到Raft模块的客户端请求处理器使用。
// createCommitSubscription(index)表示"当Raft日志中的这个索引位置有条目被提交时，我希望得到通知"。
// 该条目会通过updater协程被传递到返回的(带缓冲的)通道上，之后该通道会被关闭，订阅也会自动取消。
func (kv *KVServer) createCommitSubscription(logIndex int) chan Op {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if _, exists := kv.commitSubs[logIndex]; exists {
		// TODO:忽略该错误，因为在提交 logIndex 的日志条目时，存在当前节点是 Leader 节点，但在某一时刻失去领导权，重新选举后又成为 Leader 节点的情况。
		//panic(fmt.Sprintf("duplicate commit subscription for logIndex=%d", logIndex))
	}

	ch := make(chan Op, 1)
	kv.commitSubs[logIndex] = ch
	return ch
}

func (kv *KVServer) popCommitSubscription(logIndex int) chan Op {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	ch := kv.commitSubs[logIndex]
	delete(kv.commitSubs, logIndex)
	return ch
}

// runUpdater 运行"updater"协程，该协程从Raft读取应用通道 applyCh 并更新数据存储；这是分布式共识中的复制状态机部分！
// 它还会通知订阅者（通过createCommitSubscription注册）。
func (kv *KVServer) runUpdater() {
	go func() {
		// 定时检查服务器是否被杀死
		timer := time.NewTimer(CheckServerKilledInterval)
		defer timer.Stop()
		// 持续运行，直到服务器被杀死。
		for kv.killed() == false {
			select {
			case <-timer.C:
				timer.Stop()
				timer.Reset(CheckServerKilledInterval)
				continue
			case applyMsg := <-kv.applyCh:
				DPrintf("[%d] applyMsg: %+v", kv.me, applyMsg)
				// 处理 applyMsg 中的普通命令。
				if applyMsg.CommandValid {
					// TODO:
					// 	代码解释:
					//		1. applyMsg 是从 applyCh 通道接收到的 ApplyMsg 类型的对象
					//		2. applyMsg.Command 是一个空接口类型 any（interface{}），可以存储任何类型的值
					//		3. .Command.(Op) 表示将这个接口值转换（断言）为 Op 类型
					//		4. 转换后的值被赋给变量 op
					op := applyMsg.Command.(Op)
					// 重复命令检测。
					// 只有当请求id高于该客户端最后一个请求的id时，才接受此请求。
					// 这有助于防止重复处理相同的命令。
					// 每个服务器都有一个 lastRequestIdPerClient 映射，该映射存储了每个客户端的最后一个请求ID。
					lastRequestId, ok := kv.lastRequestIdPerClient[op.ClientId]
					if ok && lastRequestId >= op.RequestId {
						// 过时请求RequestId，如果是 GET 操作，则返回结果。如果是 PUT 或 APPEND 操作，则不返回结果。
						op.IsOldRequest = true
						// 如果是 GET 操作，则返回结果。
						if op.OpType == GET {
							op.ResultValue, op.ResultFound = kv.ds.Get(op.Key)
						}
					} else {
						kv.mu.Lock()
						kv.lastRequestIdPerClient[op.ClientId] = op.RequestId
						switch op.OpType {
						case GET:
							op.ResultValue, op.ResultFound = kv.ds.Get(op.Key)
							//fmt.Printf("GET:clientId: %d, requestId: %d, key: %s, value: %s\n", op.ClientId, op.RequestId, op.Key, op.ResultValue)
						case PUT:
							op.ResultValue, op.ResultFound = kv.ds.Put(op.Key, op.Value)
							//fmt.Printf("PUT:clientId: %d, requestId: %d, key: %s, value: %s\n", op.ClientId, op.RequestId, op.Key, op.Value)
						case APPEND:
							op.ResultValue, op.ResultFound = kv.ds.Append(op.Key, op.Value)
							//fmt.Printf("APPEND:clientId: %d, requestId: %d, key: %s, oldValue: %s, appendValue: %s\n", op.ClientId, op.RequestId, op.Key, op.ResultValue, op.Value)
						default:
							panic(fmt.Errorf("unexpected command %v", op))
						}
						kv.mu.Unlock()
					}

					// 将此命令转发给对其索引感兴趣的订阅者，并关闭订阅 - 它是一次性使用的。
					if sub := kv.popCommitSubscription(applyMsg.CommandIndex); sub != nil {
						// TODO:
						//  逻辑梳理:
						// 		1.这里需要将 op 转发到对应订阅线程，这里的订阅线程指的的是执行 Get、PutAppend 函数的线程。
						// 		2.运行该函数 runUpdater 的线程与执行 Get、PutAppend 函数的线程是协同工作的。
						// 		3.runUpdater 的线程与 Get、PutAppend 函数的线程工作方式如下:
						// 			3.1 在 Raft 集群中，每个节点都会运行一个 runUpdater 的线程，集群中有且只有一个 Leader 节点正确地处理客户端请求，即只有 Leader 节点存在"正确"(由于某些原因，集群重新选举 Leader 后，可能存在多个节点运行 Get、PutAppend 函数的线程，但只有一个节点会对某一请求进行完整地正确处理)运行 Get、PutAppend 函数的线程。
						// 			3.2 客户端 client 向键值服务器 KV server 提交命令发送请求时，键值服务器 KV server 会调用 Get、PutAppend 函数进行处理。
						// 			3.3 Leader 执行 Get、PutAppend 函数的相关步骤如下:
						// 				3.3.1 首先会从 HTTP 请求中读取相关数据，并创建一个 Op 对象。
						// 				3.3.2 然后调用 kv.Submit(cmd) 方法将这个 Op 对象提交到底层的 Raft 模块。
						// 				3.3.3 执行 kv.Submit(cmd) 方法后，Raft 服务器会将这个 Op 对象添加到 Raft 日志中，当大多数节点确认这个日志条目时，该条目的提交信息会被发送到 kv.applyCh 通道。
						// 				3.3.4 执行完 kv.Submit(cmd) 方法后，这个日志条目会被添加到 Raft 集群中的 Leader 节点中，但不一定会立即被其他节点确认。
						// 				3.3.5 执行完 kv.Submit(cmd) 方法后，Get、PutAppend 相关函数会根据该日志条目的索引创建一个提交订阅，等待该日志条目被应用到应用层的状态机中，所以 Get、PutAppend 相关函数会在 case <-sub 代码处阻塞，等待该日志条目被应用到状态机中。
						// 				3.3.6 当 Raft 日志中的该条目被提交时，每个节点的 updater 协程会从 kv.applyCh 通道读取该条目，并将其对应字段转换为 Op 对象。
						// 			3.4 在 runUpdater 函数中，会从 kv.applyCh 通道读取提交的日志条目，并将其对应字段转换为 Op 对象，然后应用到状态机中，最后将结果发送到对应的订阅通道 sub。
						// 			3.5 订阅通道 sub 是在 Get、PutAppend 函数中创建的，只有 Leader 节点会使用，其他节点"一般"没有这个订阅通道。
						sub <- op
						// TODO:
						// 		关闭一个channel（如close(sub)）后，不会影响已经在等待该channel读取的goroutine。
						//		如果有另一个goroutine正在从sub读取：
						//			1.如果sub里有数据，读取会正常返回数据。
						//			2.如果sub里没有数据，读取会立即返回该类型的零值，并且ok==false（如v, ok := <-sub），表示channel已关闭且无数据。
						close(sub)
					}

					// 在 Raft 日志变得很大时创建一个快照。
					kv.saveSnapshot(applyMsg.CommandIndex)
				} else if applyMsg.SnapshotValid {
					// 处理 applyMsg 中的快照。
					kv.installSnapshot(applyMsg.SnapshotTerm, applyMsg.SnapshotIndex, applyMsg.Snapshot)
				} else {
					panic(fmt.Sprintf("unexpected applyMsg %v", applyMsg))
				}
				if !timer.Stop() {
					<-timer.C // 如果定时器已经触发，则从通道中读取并丢弃事件
				}
				timer.Reset(CheckServerKilledInterval)
			}
		}
	}()
}

// saveSnapshot 在 Raft 日志变得很大时创建一个快照。
func (kv *KVServer) saveSnapshot(logIndex int) {
	// 如果服务器已被杀死，则不进行快照。
	if kv.killed() == true {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.maxraftstate == -1 || logIndex <= 0 || kv.rf.RaftStateSize()*20 < kv.maxraftstate {
		return
	}

	//生成快照数据
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	// TODO:只编码存储kv.ds.Data(该字段必须大写，一是编码需要，而是外部访问需要)。如果编码kv.ds的话会报错:labgob error: lower-case field %v of %v in RPC or persist/snapshot will break your Raft
	if e.Encode(kv.ds.Data) != nil || e.Encode(kv.lastRequestIdPerClient) != nil {
		log.Fatalf("kvserver[%d] saveSnapshot encode error: ds.Data=%+v, lastRequestIdPerClient=%+v", kv.me, kv.ds.Data, kv.lastRequestIdPerClient)
	}
	data := w.Bytes()
	DPrintf("[%d] saveSnapshot: logIndex=%d, snapshotLength=%+v, ds.Data=%+v, lastRequestIdPerClient=%+v", kv.me, logIndex, len(data), kv.ds.Data, kv.lastRequestIdPerClient)
	kv.rf.Snapshot(logIndex, data)
}

// installSnapshot 安装快照，应用到状态机。
// TODO:安装快照时，需要为 KVServe 加锁。
func (kv *KVServer) installSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) {
	// 如果服务器已被杀死，则不安装快照。
	if kv.killed() == true {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	ok := kv.rf.CondInstallSnapshot(lastIncludedTerm, lastIncludedIndex, snapshot)
	if !ok {
		DPrintf("[%d] installSnapshot failed: lastIncludedTerm=%d, lastIncludedIndex=%d", kv.me, lastIncludedTerm, lastIncludedIndex)
		return
	}

	// 数据解码应用到状态机
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	// TODO:注意解码需使用 &运算符
	if d.Decode(&kv.ds.Data) != nil || d.Decode(&kv.lastRequestIdPerClient) != nil {
		log.Fatalf("kvserver[%d] installSnapshot decode error: snapshot=%+v", kv.me, snapshot)
	}
	DPrintf("[%d] installSnapshot success: lastIncludedTerm=%d, lastIncludedIndex=%d, snapshotLength=%+v, ds.Data=%+v, lastRequestIdPerClient=%+v", kv.me, lastIncludedTerm, lastIncludedIndex, len(snapshot), kv.ds.Data, kv.lastRequestIdPerClient)
}

// installSnapshotForServerInit 在服务器初始化时安装快照。
func (kv *KVServer) installSnapshotForServerInit() {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// 获取
	snapshot := kv.rf.ReadSnapshot()
	if snapshot == nil || len(snapshot) <= 0 {
		DPrintf("[%d] installSnapshotForServerInit: no snapshot found", kv.me)
		return
	}

	// 数据解码应用到状态机
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	// TODO:注意解码需使用 &运算符
	if d.Decode(&kv.ds.Data) != nil || d.Decode(&kv.lastRequestIdPerClient) != nil {
		log.Fatalf("kvserver[%d] installSnapshotForServerInit decode error: snapshotLength=%+v", kv.me, len(snapshot))
	}
	DPrintf("[%d] installSnapshotForServerInit snapshotLength=%v, ds.Data=%+v, lastRequestIdPerClient=%+v", kv.me, len(snapshot), kv.ds.Data, kv.lastRequestIdPerClient)
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	// 你的代码写在这里。
	// 如果服务器已被杀死，则不处理请求。
	if kv.killed() == true {
		return
	}
	DPrintf("[%d] Get args: %+v", kv.me, args)
	fmt.Printf("[%d] Get args: %+v\n", kv.me, args)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
		OpType:    GET,
		Key:       args.Key,
		ServerId:  kv.me,
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		reply.Err = ErrWrongLeader
		DPrintf("[%d] Get reply: %+v", kv.me, reply)
		//fmt.Printf("[%d] Get reply: %+v\n", kv.me, reply)
		return
	}

	// 订阅我们日志索引的提交更新。然后等待它被传递。
	sub := kv.createCommitSubscription(logIndex)

	// 添加超时机制
	timeout := time.NewTimer(RpcTimeOut)
	defer timeout.Stop()

	// 等待sub通道：当Raft日志在logIndex位置有提交时，updater将传递一个值。
	select {
	case commitOp := <-sub:
		// 如果这是我们的命令，一切正常！如果是其他服务器的命令，这意味着我们在某个时刻失去了领导权，应该向客户端返回一个错误。
		// TODO:
		// 	相关解释:
		//		1.执行该函数的节点一定在某一时刻是 Raft 集群的 Leader 节点。
		//		2.在该节点执行 sub := kv.createCommitSubscription(logIndex) 代码后，对应日志条目可能并没有被集群大多数节点确认。
		//		3.此时可能存在的情况是当前节点与其他节点产生网络分区，集群发生重新选举后，当前节点不再是 Leader 节点。
		//		4.新的 Leader 节点可能没有当前节点提交的命令，新 Leader 节点处理完一个新命令，生成新的日志条目，被大多数节点确认后。
		//		5.当前节点重新链接到集群，收到这个日志条目后，runUpdater 函数会将这个日志条目发送到 applyCh 通道。
		//		6.由于日志条目被替换，订阅通道 sub 不是当前节点的命令，而是其他节点的命令，导致 commitOp.ServerId != kvs.id。
		if commitOp.ServerId == kv.me {
			if commitOp.ResultFound {
				reply.Err = OK
				reply.Value = commitOp.ResultValue
			} else if commitOp.IsOldRequest {
				reply.Err = OK
				reply.Value = commitOp.ResultValue
			} else {
				reply.Err = ErrNoKey
			}
		} else {
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.Err = ErrTimeOut
	}
	DPrintf("[%d] Get reply: %+v", kv.me, reply)
	//fmt.Printf("[%d] Get reply: %+v\n", kv.me, reply)
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	// 你的代码写在这里。
	// 如果服务器已被杀死，则不处理请求。
	if kv.killed() == true {
		return
	}
	DPrintf("[%d] PutAppend args: %+v", kv.me, args)
	//fmt.Printf("[%d] PutAppend reply: %+v\n", kv.me, reply)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
		OpType:    args.Op,
		Key:       args.Key,
		Value:     args.Value,
		ServerId:  kv.me,
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		reply.Err = ErrWrongLeader
		DPrintf("[%d] PutAppend reply: %+v", kv.me, reply)
		//fmt.Printf("[%d] PutAppend reply: %+v\n", kv.me, reply)
		return
	}

	// 订阅我们日志索引的提交更新。然后等待它被传递。
	sub := kv.createCommitSubscription(logIndex)

	// 添加超时机制
	timeout := time.NewTimer(RpcTimeOut)
	defer timeout.Stop()

	// 等待sub通道：当Raft日志在logIndex位置有提交时，updater将传递一个值。
	select {
	case commitOp := <-sub:
		// 如果这是我们的命令，一切正常！如果是其他服务器的命令，这意味着我们在某个时刻失去了领导权，应该向客户端返回一个错误。
		if commitOp.ServerId == kv.me {
			if commitOp.ResultFound {
				reply.Err = OK
			} else if commitOp.IsOldRequest {
				// 对于 PutAppend 请求，如果是过时请求，直接返回。
				reply.Err = OK
			} else {
				reply.Err = ErrNoKey
			}
		} else {
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.Err = ErrTimeOut
	}
	DPrintf("[%d] PutAppend reply: %+v", kv.me, reply)
	//fmt.Printf("[%d] PutAppend reply: %+v\n", kv.me, reply)
}

// 当测试器不再需要某个 KVServer 实例时会调用 Kill()。
// 为方便起见，我们提供了设置 rf.dead（无需加锁）的代码，以及一个 killed() 方法用于在长时间运行的循环中检测 rf.dead。
// 你也可以在 Kill() 中添加自己的代码。
// 你不需要对这部分做任何处理，但这样做可能会很方便（例如在 Kill() 之后屏蔽调试输出）。
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// 如果需要，可以在这里添加你的代码。
	DPrintf("[%d] KVServer killed", kv.me)
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// servers[] 包含了一组将通过 Raft 协作的服务器端口，这些服务器共同组成容错的键值服务。
// me 是当前服务器在 servers[] 中的索引。
// k/v 服务器应通过底层的 Raft 实现来存储快照，该实现应调用 persister.SaveStateAndSnapshot()，以原子方式保存 Raft 状态和快照。
// 当 Raft 保存的状态超过 maxraftstate 字节时，k/v 服务器应进行快照，以便 Raft 能够对其日志进行垃圾回收。
// 如果 maxraftstate 为 -1，则无需进行快照。
// StartKVServer() 必须快速返回，因此应为任何长时间运行的工作启动 goroutine。
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	// 在您希望 Go 的 RPC 库进行编组/解组的结构体上调用 gob.Register
	labgob.Register(Op{})

	kv := new(KVServer)
	kv.me = me
	kv.maxraftstate = maxraftstate

	// 你可能需要在这里添加初始化代码。

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)
	kv.commitSubs = make(map[int]chan Op)
	kv.lastRequestIdPerClient = make(map[int64]int64)
	kv.ds = NewDataStore()

	// 你可能需要在这里添加初始化代码。
	kv.installSnapshotForServerInit()
	kv.runUpdater()

	return kv
}
