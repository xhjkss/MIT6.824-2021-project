package shardkv

import (
	"6.824/labrpc"
	"strings"
)
import "6.824/raft"
import "sync"
import "6.824/labgob"
import "bytes"
import "fmt"
import "log"
import "sync/atomic"
import "time"
import "6.824/shardctrler"

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf("[ShardKV]"+format, a...)
	}
	return
}

const Log = false

func DLog(format string, a ...interface{}) (n int, err error) {
	if Log {
		log.Printf("[ShardKV]"+format, a...)
	}
	return
}

// TODO:该方法会在包初始化时自动调用，确保在使用 Op 结构体之前已经完成了必要的注册工作。
func init() {
	labgob.Register(NormalOperationArgs{})
	labgob.Register(GetShardsArgs{})
	labgob.Register(GetShardsReply{})
	labgob.Register(DeleteShardsArgs{})
	labgob.Register(DeleteShardsReply{})
}

// 服务器应用通道 aplyCh 传输相关操作的类型与对应常量
type OpType uint8

const (
	NormalOperation          OpType = iota // 普通操作
	ConfigureOperation                     // 配置变更操作
	ShardsMigrationOperation               // 分片迁移操作
	GCOperation                            // 垃圾回收操作
	EmptyLogOperation                      // 空日志检测操作
)

// NormalOperationArgs 结构体中 Type 字段的类型与对应常量
type NormalOperationArgsType uint8

const (
	GetNormalOperation       NormalOperationArgsType = iota // Get 操作
	PutAppendNormalOperation                                // PutAppend 操作
)

// 对 NormalOperation 类型进行特殊处理，因为它包含了具体的操作类型，Get/Put/Append
type NormalOperationArgs struct {
	// 操作类型
	Type NormalOperationArgsType // GET 或 PUTAPPEND
	// 操作参数
	Args interface{} // GetArgs 或 PutAppendArgs
}

// 服务器应用通道 aplyCh 传输相关操作的统一载体
type Op struct {
	// 在这里定义你的字段。
	// 字段名必须以大写字母开头，否则 RPC 会出错。
	ServerId int         // 服务器 ID，表示该操作是在哪个服务器上执行的，用于消息订阅判断
	OpType   OpType      // 操作类型
	Args     interface{} // 操作参数
	Reply    interface{} // 操作返回值
}

type ShardKV struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	make_end     func(string) *labrpc.ClientEnd
	gid          int
	ctrlers      []*labrpc.ClientEnd
	maxraftstate int // 如果日志变得很大，则进行快照

	// 在这里添加你的定义。
	// 标识此服务器是否被杀死。
	dead int32 // 由 Kill() 设置
	// commitSubs 是当前在此服务中活跃的提交订阅。
	// 有关更多详细信息，请参阅createCommitSubscription方法。
	commitSubs map[int]chan Op
	// 数据分片
	shards [shardctrler.NShards]Shard
	// 上一次的配置
	lastConfig shardctrler.Config
	// 当前配置
	currentConfig shardctrler.Config
	// 获取配置的客户端
	sc *shardctrler.Clerk
}

// createCommitSubscription 为特定日志索引创建一个"提交订阅"。
// 它被提交命令到Raft模块的客户端请求处理器使用。
// createCommitSubscription(index)表示"当Raft日志中的这个索引位置有条目被提交时，我希望得到通知"。
// 该条目会通过updater协程被传递到返回的(带缓冲的)通道上，之后该通道会被关闭，订阅也会自动取消。
func (kv *ShardKV) createCommitSubscription(logIndex int) chan Op {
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

func (kv *ShardKV) popCommitSubscription(logIndex int) chan Op {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	ch := kv.commitSubs[logIndex]
	delete(kv.commitSubs, logIndex)
	return ch
}

// runUpdater 运行"updater"协程，该协程从Raft读取应用通道 applyCh 并更新数据存储；这是分布式共识中的复制状态机部分！
// 它还会通知订阅者（通过createCommitSubscription注册）。
func (kv *ShardKV) runUpdater() {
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
				//DPrintf("[%d-%d] applyMsg: %+v", kv.gid, kv.me, applyMsg)
				DLog("[%d-%d] applyMsg: %+v", kv.gid, kv.me, applyMsg)
				// 处理 applyMsg 中的普通命令。
				if applyMsg.CommandValid {
					// TODO:
					// 	代码解释:
					//		1. applyMsg 是从 applyCh 通道接收到的 ApplyMsg 类型的对象
					//		2. applyMsg.Command 是一个空接口类型 any（interface{}），可以存储任何类型的值
					//		3. .Command.(Op) 表示将这个接口值转换（断言）为 Op 类型
					//		4. 转换后的值被赋给变量 op
					op := applyMsg.Command.(Op)

					// 根据 op 的类型，执行不同的操作
					switch op.OpType {
					case NormalOperation:
						kv.applyNormalOperation(&op)
					case ConfigureOperation:
						kv.applyConfigureOperation(&op)
					case ShardsMigrationOperation:
						kv.applyShardsMigrationOperation(&op)
					case GCOperation:
						kv.applyGCOperation(&op)
					case EmptyLogOperation:
						kv.applyEmptyLogOperation(&op)
					default:
						panic(fmt.Sprintf("unexpected op type %v", op.OpType))
					}

					// 将此命令转发给对其索引感兴趣的订阅者，并关闭订阅 - 它是一次性使用的。
					if sub := kv.popCommitSubscription(applyMsg.CommandIndex); sub != nil {
						sub <- op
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

// applyNormalOperation 处理并应用普通操作。
func (kv *ShardKV) applyNormalOperation(op *Op) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// 提取操作参数
	normalOperationArgs := op.Args.(NormalOperationArgs)
	// 根据具体的操作类型执行相应的逻辑
	switch normalOperationArgs.Type {
	case GetNormalOperation:
		args := normalOperationArgs.Args.(GetArgs)
		op.Reply = kv.applyNormalOperationForGet(args)
	case PutAppendNormalOperation:
		args := normalOperationArgs.Args.(PutAppendArgs)
		op.Reply = kv.applyNormalOperationForPutAppend(args)
	default:
		panic(fmt.Sprintf("unexpected normal operation type %v", normalOperationArgs.Type))
	}
}

// applyConfigureOperation 处理并应用配置变更操作。
func (kv *ShardKV) applyConfigureOperation(op *Op) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// 提取操作参数
	nextConfig := op.Args.(shardctrler.Config)
	DPrintf("[%d-%d] applyConfigureOperation nextConfig: %+v", kv.gid, kv.me, nextConfig)
	DLog("[%d-%d] applyConfigureOperation nextConfig: %+v", kv.gid, kv.me, nextConfig)
	// 判断配置编号是否递增，如果是递增的才能应用新的配置
	if kv.currentConfig.Num+1 == nextConfig.Num {
		// 更新分片状态
		// 特殊判断：如果当前配置编号为 0，说明是初始配置，直接将所有分片状态设置为 Serving
		if kv.currentConfig.Num == 0 {
			// TODO:踩坑记录，在 go 语言中，for _, shard := range kv.shards 得到的 shard 分片是一个副本，而不是对原始分片的引用，在副本上进行修改不会影响原始分片
			// 初始化所有分片状态为 NotServing
			for shardId, _ := range kv.shards {
				kv.shards[shardId] = NewShard(NotServing)
			}
			// 将当前副本组负责的相关分片状态设置为 Serving
			shardIdsOfNextConfig := kv.getShardIdsOfConfigForConfigure(nextConfig)
			for _, shardId := range shardIdsOfNextConfig {
				kv.shards[shardId] = NewShard(Serving)
			}
		} else {
			// 处理当前副本组负责的分片
			shardIdsOfCurrentConfig := kv.getShardIdsOfConfigForConfigure(kv.currentConfig)
			for _, shardId := range shardIdsOfCurrentConfig {
				// 如果当前配置中该分片不再由当前副本组负责，则将其状态设置为 BePulling
				if nextConfig.Shards[shardId] != kv.gid {
					kv.shards[shardId].Status = BePulling
				}
			}
			// 处理下一个配置中负责的分片
			shardIdsOfNextConfig := kv.getShardIdsOfConfigForConfigure(nextConfig)
			for _, shardId := range shardIdsOfNextConfig {
				// 如果下一个配置中的相关分片不在当前副本组，则将其状态设置为 Pulling
				if kv.currentConfig.Shards[shardId] != kv.gid {
					kv.shards[shardId] = NewShard(Pulling)
				}
			}
		}
		// 更新配置
		kv.lastConfig = kv.currentConfig.Copy()
		kv.currentConfig = nextConfig.Copy()
		DPrintf("[%d-%d] applyConfigureOperation currentConfig: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig, kv.shardsStatusString())
		DLog("[%d-%d] applyConfigureOperation currentConfig: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig, kv.shardsStatusString())
	}
}

// applyShardsMigrationOperation 处理并应用分片迁移操作。
func (kv *ShardKV) applyShardsMigrationOperation(op *Op) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// 提取操作参数
	getShardsReply := op.Args.(GetShardsReply)
	shardId2ShardMap := getShardsReply.ShardId2ShardMap
	configNum := getShardsReply.ConfigNum
	DPrintf("[%d-%d] applyShardsMigrationOperation shardId2ShardMap: %+v, configNum: %d", kv.gid, kv.me, shardId2ShardMap, configNum)
	DLog("[%d-%d] applyShardsMigrationOperation shardId2ShardMap: %+v, configNum: %d", kv.gid, kv.me, shardId2ShardMap, configNum)
	// 判断配置编号是否一致
	if configNum == kv.currentConfig.Num {
		// 遍历所有需要迁移的分片
		for shardId, shard := range shardId2ShardMap {
			// 差异处1
			// 仅处理状态为 Pulling 的分片，幂等性处理
			if kv.shards[shardId].Status == Pulling {
				// 应用分片数据
				kv.shards[shardId] = shard.Copy()
				// 更新分片状态为 GCingForDeletePeerShard
				kv.shards[shardId].Status = GCingForDeletePeerShard
			} else {
				// 不是 Pulling 状态，说明该分片已经被迁移过了，直接结束
				break
			}
		}
		DPrintf("[%d-%d] applyShardsMigrationOperation currentConfig: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig, kv.shardsStatusString())
		DLog("[%d-%d] applyShardsMigrationOperation currentConfig: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig, kv.shardsStatusString())
	}
}

// applyGCOperation 处理并应用垃圾回收操作。
func (kv *ShardKV) applyGCOperation(op *Op) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// 提取操作参数
	args := op.Args.(DeleteShardsArgs)
	configNum := args.ConfigNum
	shardIds := args.ShardIds
	DPrintf("[%d-%d] applyGCOperation shardIds: %+v, configNum: %d", kv.gid, kv.me, shardIds, configNum)
	DLog("[%d-%d] applyGCOperation shardIds: %+v, configNum: %d", kv.gid, kv.me, shardIds, configNum)
	// 判断配置编号是否一致
	if configNum == kv.currentConfig.Num {
		// 遍历需要垃圾回收的分片
		for _, shardId := range shardIds {
			// TODO:踩坑记录，在 go 语言中，shard := kv.shards[shardId]得到的是分片的一个副本，而不是对原始分片的引用，在副本上进行修改不会影响原始分片
			// 如果当前分片状态为 GCingForDeletePeerShard，说明当前副本组在当前配置负责该分片，上一个配置中的原副本组已经提交垃圾回收命令以删除对应分片
			if kv.shards[shardId].Status == GCingForDeletePeerShard {
				kv.shards[shardId].Status = Serving
			} else if kv.shards[shardId].Status == BePulling {
				// 如果当前分片状态为 BePulling，说明当前副本组在当前配置不负责该分片，其他副本组已经拉取该分片
				kv.shards[shardId] = NewShard(NotServing)
			} else {
				// 不是 GCingForDeletePeerShard 或 BePulling 状态，说明该命令已经被处理过了，直接结束
				break
			}
		}
		// 判断 op 中的 Reply 是否为空，如果为空则创建一个 DeleteShardsReply 作为返回值
		if op.Reply == nil {
			op.Reply = DeleteShardsReply{
				Err:       OK,
				ConfigNum: kv.currentConfig.Num,
			}
		}
		DPrintf("[%d-%d] applyGCOperation currentConfig: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig, kv.shardsStatusString())
		DLog("[%d-%d] applyGCOperation currentConfig: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig, kv.shardsStatusString())
	}
	//// 差异处3
	//else {
	//	// 判断 op 中的 Reply 是否为空，如果为空则创建一个 DeleteShardsReply 作为返回值
	//	if op.Reply == nil {
	//		op.Reply = DeleteShardsReply{
	//			Err: OK,
	//			ConfigNum: kv.currentConfig.Num,
	//		}
	//	}
	//}
}

// applyEmptyLogOperation 处理并应用空日志检测操作。
// 这是一个空方法，啥也不用做。
func (kv *ShardKV) applyEmptyLogOperation(op *Op) {
	DPrintf("[%d-%d] applyEmptyLogOperation", kv.gid, kv.me)
}

// applyConfigureOperation 处理并应用配置变更操作。
func (kv *ShardKV) getShardIdsOfConfigForConfigure(config shardctrler.Config) []int {
	shardIds := make([]int, 0)
	for shardId, gid := range config.Shards {
		if gid == kv.gid {
			shardIds = append(shardIds, shardId)
		}
	}
	return shardIds
}

// canServe 检查当前服务器是否负责该分片。
func (kv *ShardKV) canServe(shardId int) bool {
	return kv.currentConfig.Shards[shardId] == kv.gid && (kv.shards[shardId].Status == Serving || kv.shards[shardId].Status == GCingForDeletePeerShard)
}

// applyNormalOperationForGet 处理并应用普通操作中的 Get 操作。
func (kv *ShardKV) applyNormalOperationForGet(args GetArgs) GetReply {
	DPrintf("[%d-%d] applyNormalOperationForGet args: %+v", kv.gid, kv.me, args)
	// 获取所需要操作的分片 id
	shardId := key2shard(args.Key)
	// 检查当前服务器是否负责该分片
	if kv.canServe(shardId) {
		// 这里无需检查是否是重复请求，因为 Get 操作是幂等的，但是需要更新最后的 RequestId
		if lastRequestId, ok := kv.shards[shardId].LastRequestIdPerClient[args.ClientId]; !ok || args.RequestId > lastRequestId {
			// 更新最后的请求 ID
			kv.shards[shardId].LastRequestIdPerClient[args.ClientId] = args.RequestId
		}
		// 处理 Get 操作
		value, ok := kv.shards[shardId].Get(args.Key)
		if ok {
			return GetReply{Err: OK, Value: value}
		} else {
			return GetReply{Err: ErrNoKey, Value: ""}
		}
	} else {
		// 当前服务器不负责该分片，返回错误
		return GetReply{Err: ErrWrongGroup, Value: ""}
	}
}

// applyNormalOperationForPutAppend 处理并应用普通操作中的 PutAppend 操作。
func (kv *ShardKV) applyNormalOperationForPutAppend(args PutAppendArgs) PutAppendReply {
	DPrintf("[%d-%d] applyNormalOperationForPutAppend args: %+v", kv.gid, kv.me, args)
	// 获取所需要操作的分片 id
	shardId := key2shard(args.Key)
	// 检查当前服务器是否负责该分片
	if kv.canServe(shardId) {
		// 检查是否是重复请求
		if lastRequestId, ok := kv.shards[shardId].LastRequestIdPerClient[args.ClientId]; ok && args.RequestId <= lastRequestId {
			// 是重复请求，直接返回成功
			return PutAppendReply{Err: OK}
		}
		// 处理 PutAppend 操作
		switch args.Op {
		case PUT:
			kv.shards[shardId].Put(args.Key, args.Value)
		case APPEND:
			kv.shards[shardId].Append(args.Key, args.Value)
		default:
			panic(fmt.Sprintf("unexpected PutAppend op %v", args.Op))
		}
		// 更新最后的请求 ID
		kv.shards[shardId].LastRequestIdPerClient[args.ClientId] = args.RequestId
		return PutAppendReply{Err: OK}
	} else {
		// 当前服务器不负责该分片，返回错误
		return PutAppendReply{Err: ErrWrongGroup}
	}
}

// saveSnapshot 在 Raft 日志变得很大时创建一个快照。
func (kv *ShardKV) saveSnapshot(logIndex int) {
	// 如果服务器已被杀死，则不进行快照。
	if kv.killed() == true {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.maxraftstate == -1 || logIndex <= 0 || kv.rf.RaftStateSize() < kv.maxraftstate {
		return
	}

	//生成快照数据
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	// 编码 shards、lastConfig、currentConfig
	if e.Encode(kv.shards) != nil || e.Encode(kv.lastConfig) != nil || e.Encode(kv.currentConfig) != nil {
		log.Fatalf("[%d-%d] saveSnapshot encode error: shardsStatus=%+v, lastConfig=%+v, currentConfig=%+v", kv.gid, kv.me, kv.shardsStatusString(), kv.lastConfig, kv.currentConfig)
	}

	data := w.Bytes()
	DPrintf("[%d-%d] saveSnapshot: logIndex=%d, snapshotLength=%v, shardsStatus=%+v, lastConfig=%+v, currentConfig=%+v", kv.gid, kv.me, logIndex, len(data), kv.shardsStatusString(), kv.lastConfig, kv.currentConfig)
	DLog("[%d-%d] saveSnapshot: logIndex=%d, shardsStatus=%+v, lastConfig=%+v, currentConfig=%+v", kv.gid, kv.me, logIndex, kv.shardsStatusString(), kv.lastConfig, kv.currentConfig)
	kv.rf.Snapshot(logIndex, data)
}

// installSnapshot 安装快照，应用到状态机。
// TODO:安装快照时，需要为 KVServe 加锁。
func (kv *ShardKV) installSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) {
	// 如果服务器已被杀死，则不安装快照。
	if kv.killed() == true {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	ok := kv.rf.CondInstallSnapshot(lastIncludedTerm, lastIncludedIndex, snapshot)
	if !ok {
		DPrintf("[%d-%d] installSnapshot failed: lastIncludedTerm=%d, lastIncludedIndex=%d", kv.gid, kv.me, lastIncludedTerm, lastIncludedIndex)
		return
	}

	// 数据解码应用到状态机
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	// TODO:注意解码需使用 &运算符
	if d.Decode(&kv.shards) != nil || d.Decode(&kv.lastConfig) != nil || d.Decode(&kv.currentConfig) != nil {
		log.Fatalf("[%d-%d] installSnapshot decode error: snapshotLength=%+v", kv.gid, kv.me, len(snapshot))
	}
	DPrintf("[%d-%d] installSnapshot success: lastIncludedTerm=%d, lastIncludedIndex=%d, snapshotLength=%v, shardsStatus=%v, shards=%+v, lastConfig=%+v, currentConfig=%+v", kv.gid, kv.me, lastIncludedTerm, lastIncludedIndex, len(snapshot), kv.shardsStatusString(), kv.shards, kv.lastConfig, kv.currentConfig)
	DLog("[%d-%d] installSnapshot success: lastIncludedTerm=%d, lastIncludedIndex=%d, shardsStatus=%v, shards=%+v, lastConfig=%+v, currentConfig=%+v", kv.gid, kv.me, lastIncludedTerm, lastIncludedIndex, kv.shardsStatusString(), kv.shards, kv.lastConfig, kv.currentConfig)
}

// installSnapshotForServerInit 在服务器初始化时安装快照。
func (kv *ShardKV) installSnapshotForServerInit() {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// 获取
	snapshot, lastIncludedIndex := kv.rf.ReadSnapshotAndLastIncludedIndex()
	if snapshot == nil || len(snapshot) <= 0 {
		DPrintf("[%d-%d] installSnapshotForServerInit: no snapshot found", kv.gid, kv.me)
		return
	}

	// 数据解码应用到状态机
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	// TODO:注意解码需使用 &运算符
	if d.Decode(&kv.shards) != nil || d.Decode(&kv.lastConfig) != nil || d.Decode(&kv.currentConfig) != nil {
		log.Fatalf("[%d-%d] installSnapshotForServerInit decode error: snapshotLength=%+v", kv.gid, kv.me, len(snapshot))
	}
	DPrintf("[%d-%d] installSnapshotForServerInit success: snapshotLength=%v, shardsStatus=%+v,shards=%+v, lastConfig=%+v, currentConfig=%+v", kv.gid, kv.me, len(snapshot), kv.shardsStatusString(), kv.shards, kv.lastConfig, kv.currentConfig)
	DLog("[%d-%d] installSnapshotForServerInit success: lastIncludedIndex=%d, shardsStatus=%+v,shards=%+v, lastConfig=%+v, currentConfig=%+v", kv.gid, kv.me, lastIncludedIndex, kv.shardsStatusString(), kv.shards, kv.lastConfig, kv.currentConfig)
}

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) {
	// 在此处编写你的代码。
	// 如果服务器已被杀死，则不处理请求。
	if kv.killed() == true {
		return
	}
	DPrintf("[%d-%d] Get args: %+v", kv.gid, kv.me, args)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ServerId: kv.me,
		OpType:   NormalOperation,
		Args:     NormalOperationArgs{Type: GetNormalOperation, Args: *args},
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		reply.Err = ErrWrongLeader
		DPrintf("[%d-%d] Get reply: %+v", kv.gid, kv.me, reply)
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
			commitOpReply := commitOp.Reply.(GetReply)
			reply.Err = commitOpReply.Err
			reply.Value = commitOpReply.Value
		} else {
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.Err = ErrWrongLeader
	}
	DPrintf("[%d-%d] Get reply: %+v", kv.gid, kv.me, reply)
}

func (kv *ShardKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	// 在此处编写你的代码。
	// 如果服务器已被杀死，则不处理请求。
	if kv.killed() == true {
		return
	}
	DPrintf("[%d-%d] PutAppend args: %+v", kv.gid, kv.me, args)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ServerId: kv.me,
		OpType:   NormalOperation,
		Args:     NormalOperationArgs{Type: PutAppendNormalOperation, Args: *args},
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		reply.Err = ErrWrongLeader
		DPrintf("[%d-%d] PutAppend reply: %+v", kv.gid, kv.me, reply)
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
			commitOpReply := commitOp.Reply.(PutAppendReply)
			reply.Err = commitOpReply.Err
		} else {
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.Err = ErrWrongLeader
	}
	DPrintf("[%d-%d] PutAppend reply: %+v", kv.gid, kv.me, reply)
}

// GetShards RPC 的请求与响应结构体
type GetShardsArgs struct {
	// 配置编号
	ConfigNum int
	// 需要拉取的分片 id 列表
	ShardIds []int
}
type GetShardsReply struct {
	// 响应的错误信息
	Err Err
	// 响应的配置编号
	ConfigNum int
	// 响应的分片数据
	ShardId2ShardMap map[int]Shard
}

// GetShards 方法用于分片迁移。
// 客户端向服务端发送 GetShards RPC 请求，服务端处理该请求并返回相应的分片数据。
func (kv *ShardKV) GetShards(args *GetShardsArgs, reply *GetShardsReply) {
	// 如果服务器已被杀死，则不处理请求。
	if kv.killed() == true {
		return
	}
	DPrintf("[%d-%d] GetShards args: %+v", kv.gid, kv.me, args)

	// 如果当前节点不是 Leader 节点，返回 ErrWrongLeader 错误，只有 Leader 节点才能处理该请求，Leader 节点拥有最新的状态机状态
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		DPrintf("[%d-%d] GetShards reply: %+v", kv.gid, kv.me, reply)
		return
	}

	// 加锁保护共享资源
	kv.mu.Lock()
	// 如果当前配置编号小于请求的配置编号，则整个集群没有达成配置共识(配置共识指相关副本组需要应用同一配置，处于同一配置编号状态)，返回 ErrNotReady 错误
	if kv.currentConfig.Num < args.ConfigNum {
		reply.Err = ErrNotReady
		reply.ConfigNum = kv.currentConfig.Num
		// TODO:在调用 configureAction() 方法之前解锁，因为该方法中也会加锁
		kv.mu.Unlock()
		// TODO:因为当前节点的配置不是最新的配置，所以这里主动调用该方法尝试获取最新的配置
		kv.configureAction()
		DPrintf("[%d-%d] GetShards reply: %+v", kv.gid, kv.me, reply)
		return
	}

	//// 如果当前配置编号大于请求的配置编号，说明对等节点请求了过时的分片数据，属于异常请求，返回 ErrNotReady 错误
	//if kv.currentConfig.Num > args.ConfigNum {
	//	reply.Err = ErrNotReady
	//	reply.ConfigNum = kv.currentConfig.Num
	//	kv.mu.Unlock()
	//	DPrintf("[%d-%d] GetShards reply: %+v", kv.gid, kv.me, reply)
	//	return
	//}

	// TODO:执行到这里时，说明当前配置编号等于请求的配置编号，达成配置共识，可以返回请求的分片数据

	// 返回请求的分片数据
	reply.Err = OK
	reply.ConfigNum = kv.currentConfig.Num
	shardId2ShardMap := make(map[int]Shard)
	for _, shardId := range args.ShardIds {
		shardId2ShardMap[shardId] = kv.shards[shardId].Copy()
	}
	reply.ShardId2ShardMap = shardId2ShardMap
	kv.mu.Unlock()
	DPrintf("[%d-%d] GetShards reply: %+v", kv.gid, kv.me, reply)
	// TODO:
	// 	相关讨论:
	//		边界情况分析:
	//			疑问:如果没有配置共识阶段，如果当前节点是 Leader，直接返回对应切片信息，而不在 Raft 底层达成共识，这是否存在一些问题？
	//			回答:
	//				1.如果直接返回切片信息，而 Raft 底层相关日志条目还没有应用，之后对应切片 Shard 会被覆盖，发送该请求的节点应用到的 Shard 可能不是最新的 Shard，所以必须将该请求提交到 Raft 底层，在 Raft 底层达成共识后，才能返回对应切片信息。
	//				2.状态机应用该请求时，需锁定对应切片 Shard，将其状态改变为 BePulling，防止之后的 PutAppend 请求修改该 Shard，导致发送该请求的节点应用到的 Shard 不是一致的 Shard。
}

// DeleteShards RPC 的请求与响应结构体
type DeleteShardsArgs struct {
	// 配置编号
	ConfigNum int
	// 需要删除的分片 id 列表
	ShardIds []int
}
type DeleteShardsReply struct {
	// 响应的错误信息
	Err Err
	// 响应的配置编号
	ConfigNum int
}

// DeleteShards 方法用于垃圾回收。
// 客户端向服务端发送 DeleteShards RPC 请求，服务端处理该请求并删除相应的分片数据。
func (kv *ShardKV) DeleteShards(args *DeleteShardsArgs, reply *DeleteShardsReply) {
	// 如果服务器已被杀死，则不处理请求。
	if kv.killed() == true {
		return
	}
	DPrintf("[%d-%d] DeleteShards args: %+v", kv.gid, kv.me, args)

	// 如果当前节点不是 Leader 节点，返回 ErrWrongLeader 错误，只有 Leader 节点才能处理该请求，Leader 节点拥有最新的状态机状态
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}

	// 加锁保护共享资源
	kv.mu.Lock()

	// 差异处2
	//// 如果当前配置编号小于请求的配置编号，则整个集群没有达成配置共识(配置共识指相关副本组需要应用同一配置，处于同一配置编号状态)，返回 ErrNotReady 错误，属于异常请求
	//if kv.currentConfig.Num < args.ConfigNum {
	//	reply.Err = ErrNotReady
	//	reply.ConfigNum = kv.currentConfig.Num
	//	// TODO:在调用 configureAction() 方法之前解锁，因为该方法中也会加锁
	//	kv.mu.Unlock()
	//	// TODO:因为当前节点的配置不是最新的配置，所以这里主动调用该方法尝试获取最新的配置
	//	kv.configureAction()
	//	DPrintf("[%d-%d] DeleteShards reply: %+v", kv.gid, kv.me, reply)
	//	return
	//}

	// 如果当前配置编号大于请求的配置编号，说明当前请求属于过时请求，返回 OK
	// TODO:存在边界情况，副本组A向副本组B发送 DeleteShards 请求成功后，副本组A需要向 Raft底层提交该命令，但是提交时副本组A宕机，导致该命令没有被提交成功，副本组B删除了对应分片数据后其配置更新，但是副本组A没有成功提交该命令，副本组A的分片状态迟迟没有更新，导致无法进行下一次配置变更，所以这里选择返回 OK，副本组A的分片状态迟早会被更新
	if kv.currentConfig.Num > args.ConfigNum {
		reply.Err = OK
		kv.mu.Unlock()
		DPrintf("[%d-%d] DeleteShards reply: %+v", kv.gid, kv.me, reply)
		return
	}
	kv.mu.Unlock()

	// TODO:执行到这里时，说明当前配置编号等于请求的配置编号，达成配置共识，可以删除请求的分片数据

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ServerId: kv.me,
		OpType:   GCOperation,
		Args:     *args,
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		reply.Err = ErrWrongLeader
		DPrintf("[%d-%d] DeleteShards reply: %+v", kv.gid, kv.me, reply)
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
			commitOpReply := commitOp.Reply.(DeleteShardsReply)
			reply.Err = commitOpReply.Err
			reply.ConfigNum = commitOpReply.ConfigNum
		} else {
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.Err = ErrWrongLeader
	}
	DPrintf("[%d-%d] DeleteShards reply: %+v", kv.gid, kv.me, reply)
}

// 测试器会在不再需要 ShardKV 实例时调用 Kill()。
// 你不需要在 Kill() 中做任何事情，但如果需要（例如关闭该实例的调试输出），可以在这里实现。
func (kv *ShardKV) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// 如果需要（例如关闭该实例的调试输出），可以在这里实现你自己的清理代码。
}

// killed 检查此服务器是否被杀死。
func (kv *ShardKV) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// 配置变更操作
func (kv *ShardKV) configureAction() {
	canPerformNextConfig := true
	kv.mu.Lock()
	// 检查所有分片是否都处于 Serving 状态，如果有任何一个分片不在 Serving 状态，则不能进行下一次配置变更
	for _, shard := range kv.shards {
		if shard.Status != Serving && shard.Status != NotServing {
			DPrintf("[%d-%d] configureAction: cannot perform nextConfig(nextConfig.Num: %+v) because currentConfig.Shards: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig.Num+1, kv.currentConfig.Shards, kv.shardsStatusString())
			DLog("[%d-%d] configureAction: cannot perform nextConfig(nextConfig.Num: %+v) because currentConfig.Shards: %+v, shardsStatus: %+v", kv.gid, kv.me, kv.currentConfig.Num+1, kv.currentConfig.Shards, kv.shardsStatusString())
			canPerformNextConfig = false
			kv.mu.Unlock()
			return
		}
	}
	// 获取当前配置编号
	currentConfigNum := kv.currentConfig.Num
	kv.mu.Unlock()

	// 如果可以进行下一次配置变更，则从 shardctrler 获取下一次配置，并提交到 Raft 底层，在 Raft 底层达到共识后，才能真正应用该配置变更
	if canPerformNextConfig {
		nextConfig := kv.sc.Query(currentConfigNum + 1)
		if nextConfig.Num == currentConfigNum+1 {
			op := Op{
				//ServerId:  kv.me,// 该操作不需要使用 ServerId 字段，且不需要回复
				OpType: ConfigureOperation,
				Args:   nextConfig.Copy(),
			}
			DPrintf("[%d-%d] configureAction: perform nextConfig.Shards: %+v, currentConfig.Shards: %+v, shardsStatus: %+v", kv.gid, kv.me, nextConfig.Shards, kv.currentConfig.Shards, kv.shardsStatusString())
			DLog("[%d-%d] configureAction: perform nextConfig.Shards: %+v, currentConfig.Shards: %+v, shardsStatus: %+v", kv.gid, kv.me, nextConfig.Shards, kv.currentConfig.Shards, kv.shardsStatusString())
			kv.rf.Start(op)
		}
	}
}

// 分片迁移操作
func (kv *ShardKV) shardsMigrationAction() {
	kv.mu.Lock()
	// 获取当前副本组需要拉取的分片 id 列表
	gid2shardIdsMap := kv.getGid2ShardIdsMapForShardsMigration()
	// 如果没有需要拉取的分片，则直接返回
	if len(gid2shardIdsMap) == 0 {
		kv.mu.Unlock()
		return
	}
	// 使用 WaitGroup 进行同步操作，用于等待所有分片拉取操作完成
	var wg sync.WaitGroup
	for gid, shardIds := range gid2shardIdsMap {
		// 对每个源副本组 gid，启动一个 goroutine 进行分片拉取操作
		wg.Add(1)
		// 获取源副本组的所有服务器地址
		servers := kv.lastConfig.Groups[gid]
		go func(servers []string, configNum int, shardIds []int) {
			defer wg.Done()
			// 创建 GetShardsArgs 请求参数
			args := GetShardsArgs{
				ConfigNum: configNum,
				ShardIds:  shardIds,
			}
			// 向源副本组的所有服务器发送 GetShards RPC 请求，直到成功为止
			for _, server := range servers {
				reply := GetShardsReply{}
				// 使用 lab 内置的方法创建一个客户端端点
				srv := kv.make_end(server)
				if srv.Call("ShardKV.GetShards", &args, &reply) && reply.Err == OK {
					// 将 GetShardsReply 响应封装到 Op 结构体中，提交到 Raft 底层
					op := Op{
						//ServerId:  kv.me,// 该操作不需要使用 ServerId 字段，且不需要回复
						OpType: ShardsMigrationOperation,
						Args:   reply,
					}
					DPrintf("[%d-%d] shardsMigrationAction: send GetShards RPC to %+v, args %+v, reply %+v", kv.gid, kv.me, server, args, reply)
					DLog("[%d-%d] shardsMigrationAction: send GetShards RPC to %+v, args %+v, reply %+v", kv.gid, kv.me, server, args, reply)
					kv.rf.Start(op)
				}
			}
		}(servers, kv.currentConfig.Num, shardIds)
	}
	kv.mu.Unlock()
	// 等待所有分片拉取操作完成
	wg.Wait()
}

// 获取当前副本组需要拉取的分片 id 列表。
// 通过 lastConfig 获取对应分片的源副本组 gid，然后根据源副本组 gid 进行分组，返回一个 map，key 为源副本组 gid，value 为该副本组需要拉取的分片 id 列表。
// TODO:使用该方法时需要加锁。
func (kv *ShardKV) getGid2ShardIdsMapForShardsMigration() map[int][]int {
	gid2shardIdsMap := make(map[int][]int)
	for shardId, _ := range kv.shards {
		if kv.shards[shardId].Status == Pulling {
			gid := kv.lastConfig.Shards[shardId]
			if _, ok := gid2shardIdsMap[gid]; !ok {
				gid2shardIdsMap[gid] = make([]int, 0)
				gid2shardIdsMap[gid] = append(gid2shardIdsMap[gid], shardId)
			} else {
				gid2shardIdsMap[gid] = append(gid2shardIdsMap[gid], shardId)
			}
		}
	}
	return gid2shardIdsMap
}

// 垃圾回收操作
func (kv *ShardKV) gcAction() {
	kv.mu.Lock()
	// 获取当前副本组需要通知源副本组删除的分片 id 列表
	gid2shardIdsMap := kv.getGid2ShardIdsMapForGC()
	// 差异处2
	//// 如果没有需要删除的分片，则直接返回
	//if len(gid2shardIdsMap) == 0 {
	//	kv.mu.Unlock()
	//	return
	//}
	// 使用 WaitGroup 进行同步操作，用于等待所有分片删除操作完成
	var wg sync.WaitGroup
	for gid, shardIds := range gid2shardIdsMap {
		// 对每个源副本组 gid，启动一个 goroutine 进行分片拉取操作
		wg.Add(1)
		// 获取源副本组的所有服务器地址
		servers := kv.lastConfig.Groups[gid]
		go func(servers []string, configNum int, shardIds []int) {
			defer wg.Done()
			// 创建 DeleteShardsArgs 请求参数
			args := DeleteShardsArgs{
				ConfigNum: configNum,
				ShardIds:  shardIds,
			}
			// 向源副本组的所有服务器发送 DeleteShards RPC 请求，直到成功为止
			for _, server := range servers {
				var reply DeleteShardsReply
				// 使用 lab 内置的方法创建一个客户端端点
				srv := kv.make_end(server)
				if srv.Call("ShardKV.DeleteShards", &args, &reply) && reply.Err == OK {
					DPrintf("[%d-%d] gcAction: send DeleteShards RPC to %+v, args %+v, reply %+v", kv.gid, kv.me, server, args, reply)
					DLog("[%d-%d] gcAction: send DeleteShards RPC to %+v, args %+v, reply %+v", kv.gid, kv.me, server, args, reply)
					// 将 DeleteShardsArgs 请求参数封装到 Op 结构体中，提交到 Raft 底层
					op := Op{
						//ServerId:  kv.me,// 该操作不需要使用 ServerId 字段，且不需要回复
						OpType: GCOperation,
						Args:   args,
						Reply:  reply,
					}
					kv.rf.Start(op)
				}
			}
		}(servers, kv.currentConfig.Num, shardIds)
	}
	kv.mu.Unlock()
	wg.Wait()
}

// 当前副本组拉取完对应分片数据后，通知源副本组删除对应的分片数据。
// 通过 lastConfig 获取对应分片的源副本组 gid，然后根据源副本组 gid 进行分组，返回一个 map，key 为源副本组 gid，value 为源副本组需要删除的分片 id 列表。
// TODO:使用该方法时需要加锁。
func (kv *ShardKV) getGid2ShardIdsMapForGC() map[int][]int {
	gid2shardIdsMap := make(map[int][]int)
	for shardId, _ := range kv.shards {
		if kv.shards[shardId].Status == GCingForDeletePeerShard {
			gid := kv.lastConfig.Shards[shardId]
			if _, ok := gid2shardIdsMap[gid]; !ok {
				gid2shardIdsMap[gid] = make([]int, 0)
				gid2shardIdsMap[gid] = append(gid2shardIdsMap[gid], shardId)
			} else {
				gid2shardIdsMap[gid] = append(gid2shardIdsMap[gid], shardId)
			}
		}
	}
	return gid2shardIdsMap
}

// 空日志检查操作
func (kv *ShardKV) checkEmptyLogAction() {
	// 如果当前节点在当前任期没有任何日志条目，则向 Raft 底层提交一个空日志条目，防止日志条目 commitIndex 长时间不更新，产生活锁现象
	if !kv.rf.CheckEmptyLogForLeader() {
		// 封装一个空日志条目
		op := Op{
			OpType: EmptyLogOperation,
		}
		kv.rf.Start(op)
	}
}

// monitor 相关线程执行对应操作的时间间隔
const (
	ConfigureMonitorInterval       time.Duration = time.Duration(70) * time.Millisecond
	ShardsMigrationMonitorInterval time.Duration = time.Duration(70) * time.Millisecond
	GCMonitorInterval              time.Duration = time.Duration(70) * time.Millisecond
	CheckEmptyLogInterval          time.Duration = time.Duration(100) * time.Millisecond
)

// 启动应用层相关的监控线程
func (kv *ShardKV) startMonitor() {
	go kv.monitor(kv.configureAction, ConfigureMonitorInterval)
	go kv.monitor(kv.shardsMigrationAction, ShardsMigrationMonitorInterval)
	go kv.monitor(kv.gcAction, GCMonitorInterval)
	go kv.monitor(kv.checkEmptyLogAction, CheckEmptyLogInterval)
}

// monitor 定期执行给定的 action 函数，前提是当前服务器是领导者且未被杀死。
func (kv *ShardKV) monitor(action func(), interval time.Duration) {
	for kv.killed() == false {
		if _, isLeader := kv.rf.GetState(); isLeader {
			action()
		}
		time.Sleep(interval)
	}
}

// shardsStatusString 方法用于生成当前所有分片状态的字符串表示，主要用于调试输出。
func (kv *ShardKV) shardsStatusString() string {
	// 遍历分片生成对应状态字符串，最后一个状态字符串不带空格
	shardsStatus := make([]string, 0)
	for shardId, shard := range kv.shards {
		if shardId == shardctrler.NShards-1 {
			shardsStatus = append(shardsStatus, fmt.Sprintf("%d", shard.Status))
		} else {
			shardsStatus = append(shardsStatus, fmt.Sprintf("%d ", shard.Status))
		}
	}
	// 返回字符串形式为 "[status0 status1 status2 ... statusN]"
	return "[" + strings.Join(shardsStatus, "") + "]"
}

// servers[] 包含该组中所有服务器的端口。
//
// me 是当前服务器在 servers[] 中的索引。
//
// k/v 服务器应通过底层的 Raft 存储快照，
// 实现时应调用 persister.SaveStateAndSnapshot()，以原子方式保存 Raft 状态和快照。
//
// 当 Raft 保存的状态超过 maxraftstate 字节时，k/v 服务器应进行快照，
// 以便 Raft 能够对其日志进行垃圾回收。如果 maxraftstate 为 -1，则无需快照。
//
// gid 是本组的 GID，用于与 shardctrler 交互。
//
// 将 ctrlers[] 传递给 shardctrler.MakeClerk()，这样你就可以向 shardctrler 发送 RPC。
//
// make_end(servername) 会将 Config.Groups[gid][i] 中的服务器名转换为 labrpc.ClientEnd，
// 你可以通过它向其他组发送 RPC。你需要用它向其他组发送 RPC。
//
// 可以查看 client.go，了解如何使用 ctrlers[] 和 make_end() 向拥有特定 shard 的组发送 RPC。
//
// StartServer() 必须快速返回，因此应为任何耗时的工作启动 goroutine。
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int, gid int, ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *ShardKV {
	// 调用 labgob.Register 注册你希望 Go 的 RPC 库进行编组/解组的结构体。
	labgob.Register(Op{})

	kv := new(ShardKV)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.make_end = make_end
	kv.gid = gid
	kv.ctrlers = ctrlers

	// 在这里进行你的初始化代码。
	kv.commitSubs = make(map[int]chan Op)

	// 使用类似下面的方式与 shardctrler 通信：
	// kv.mck = shardctrler.MakeClerk(kv.ctrlers)
	kv.sc = shardctrler.MakeClerk(kv.ctrlers)

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)
	kv.installSnapshotForServerInit()
	kv.runUpdater()
	kv.startMonitor()

	return kv
}
