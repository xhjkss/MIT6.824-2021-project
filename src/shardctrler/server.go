package shardctrler

import "6.824/raft"
import "6.824/labrpc"
import "sync"
import "6.824/labgob"
import "bytes"
import "fmt"
import "log"
import "sync/atomic"
import "time"
import "sort"

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf("[ShardCtrler]"+format, a...)
	}
	return
}

type ShardCtrler struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	// 在此处填写你的数据。
	dead int32 // 由 Kill() 设置

	configs []Config // 按配置编号索引

	// 如果日志变得很大，则进行快照
	maxraftstate int

	// lastRequestIdPerClient 帮助去重客户端请求。它存储了每个客户端被updater应用的最后一个请求id；
	// 假设客户端id是唯一的（作为此映射的键），并且对于每个客户端，其请求id（此映射中的值）是唯一且单调递增的。
	lastRequestIdPerClient map[int64]int64

	// commitSubs 是当前在此服务中活跃的提交订阅。
	// 有关更多详细信息，请参阅createCommitSubscription方法。
	commitSubs map[int]chan Op
}

type Op struct {
	// 在这里填写你的数据。
	// TODO:以下是 client 向 server 发送的请求所需的字段
	ClientId  int64       // 客户端唯一标识
	RequestId int64       // 请求的唯一标识
	OpType    string      // 操作类型，QUERY、JOIN、LEAVE、MOVE
	Args      interface{} // 操作参数，可能是 QueryArgs、JoinArgs、LeaveArgs 或 MoveArgs 的实例

	// TODO:以下是 server 内部使用的字段
	ServerId    int    // 服务器 ID，表示该操作是在哪个服务器上执行的，用于消息订阅判断
	WrongLeader bool   // 是否是错误的领导者
	Err         Err    // 返回的错误信息
	Config      Config // 返回的配置信息
}

func (sc *ShardCtrler) Join(args *JoinArgs, reply *JoinReply) {
	// 在这里编写你的代码。
	// 如果服务器已被杀死，则不处理请求。
	if sc.killed() == true {
		return
	}
	DPrintf("[%d] Join args: %+v", sc.me, args)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
		OpType:    JOIN,
		Args:      *args,
		ServerId:  sc.me,
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := sc.rf.Start(op)
	if !isLeader {
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
		DPrintf("[%d] Join reply: %+v", sc.me, reply)
		return
	}

	// 订阅我们日志索引的提交更新。然后等待它被传递。
	sub := sc.createCommitSubscription(logIndex)

	// 添加超时机制
	timeout := time.NewTimer(RpcTimeOut)
	defer timeout.Stop()

	// 等待sub通道：当Raft日志在logIndex位置有提交时，updater将传递一个值。
	select {
	case commitOp := <-sub:
		// 如果这是我们的命令，一切正常！如果是其他服务器的命令，这意味着我们在某个时刻失去了领导权，应该向客户端返回一个错误。
		if commitOp.ServerId == sc.me {
			reply.WrongLeader = commitOp.WrongLeader
			reply.Err = commitOp.Err
		} else {
			reply.WrongLeader = true
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
	}
	DPrintf("[%d] Join reply: %+v", sc.me, reply)
}

func (sc *ShardCtrler) Leave(args *LeaveArgs, reply *LeaveReply) {
	// 在这里编写你的代码。
	// 如果服务器已被杀死，则不处理请求。
	if sc.killed() == true {
		return
	}
	DPrintf("[%d] Join args: %+v", sc.me, args)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
		OpType:    LEAVE,
		Args:      *args,
		ServerId:  sc.me,
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := sc.rf.Start(op)
	if !isLeader {
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
		DPrintf("[%d] Leave reply: %+v", sc.me, reply)
		return
	}

	// 订阅我们日志索引的提交更新。然后等待它被传递。
	sub := sc.createCommitSubscription(logIndex)

	// 添加超时机制
	timeout := time.NewTimer(RpcTimeOut)
	defer timeout.Stop()

	// 等待sub通道：当Raft日志在logIndex位置有提交时，updater将传递一个值。
	select {
	case commitOp := <-sub:
		// 如果这是我们的命令，一切正常！如果是其他服务器的命令，这意味着我们在某个时刻失去了领导权，应该向客户端返回一个错误。
		if commitOp.ServerId == sc.me {
			reply.WrongLeader = commitOp.WrongLeader
			reply.Err = commitOp.Err
		} else {
			reply.WrongLeader = true
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
	}
	DPrintf("[%d] Leave reply: %+v", sc.me, reply)
}

func (sc *ShardCtrler) Move(args *MoveArgs, reply *MoveReply) {
	// 在这里编写你的代码。
	// 如果服务器已被杀死，则不处理请求。
	if sc.killed() == true {
		return
	}
	DPrintf("[%d] Move args: %+v", sc.me, args)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
		OpType:    MOVE,
		Args:      *args,
		ServerId:  sc.me,
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := sc.rf.Start(op)
	if !isLeader {
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
		DPrintf("[%d] Move reply: %+v", sc.me, reply)
		return
	}

	// 订阅我们日志索引的提交更新。然后等待它被传递。
	sub := sc.createCommitSubscription(logIndex)

	// 添加超时机制
	timeout := time.NewTimer(RpcTimeOut)
	defer timeout.Stop()

	// 等待sub通道：当Raft日志在logIndex位置有提交时，updater将传递一个值。
	select {
	case commitOp := <-sub:
		// 如果这是我们的命令，一切正常！如果是其他服务器的命令，这意味着我们在某个时刻失去了领导权，应该向客户端返回一个错误。
		if commitOp.ServerId == sc.me {
			reply.WrongLeader = commitOp.WrongLeader
			reply.Err = commitOp.Err
		} else {
			reply.WrongLeader = true
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
	}
	DPrintf("[%d] Move reply: %+v", sc.me, reply)
}

func (sc *ShardCtrler) Query(args *QueryArgs, reply *QueryReply) {
	// 在这里编写你的代码。
	// 如果服务器已被杀死，则不处理请求。
	if sc.killed() == true {
		return
	}
	DPrintf("[%d] Query args: %+v", sc.me, args)

	// 创建一个 Op 结构体在 Raft 集群中提交。
	op := Op{
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
		OpType:    QUERY,
		Args:      *args,
		ServerId:  sc.me,
	}

	// 提交操作到 Raft。
	logIndex, _, isLeader := sc.rf.Start(op)
	if !isLeader {
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
		DPrintf("[%d] Query reply: %+v", sc.me, reply)
		return
	}

	// 订阅我们日志索引的提交更新。然后等待它被传递。
	sub := sc.createCommitSubscription(logIndex)

	// 添加超时机制
	timeout := time.NewTimer(RpcTimeOut)
	defer timeout.Stop()

	// 等待sub通道：当Raft日志在logIndex位置有提交时，updater将传递一个值。
	select {
	case commitOp := <-sub:
		// 如果这是我们的命令，一切正常！如果是其他服务器的命令，这意味着我们在某个时刻失去了领导权，应该向客户端返回一个错误。
		if commitOp.ServerId == sc.me {
			reply.WrongLeader = commitOp.WrongLeader
			reply.Err = commitOp.Err
			reply.Config = commitOp.Config
		} else {
			reply.WrongLeader = true
			reply.Err = ErrWrongLeader
		}
	case <-timeout.C:
		// 超时处理
		reply.WrongLeader = true
		reply.Err = ErrWrongLeader
	}
	DPrintf("[%d] Query reply: %+v", sc.me, reply)
}

// createCommitSubscription 为特定日志索引创建一个"提交订阅"。
// 它被提交命令到Raft模块的客户端请求处理器使用。
// createCommitSubscription(index)表示"当Raft日志中的这个索引位置有条目被提交时，我希望得到通知"。
// 该条目会通过updater协程被传递到返回的(带缓冲的)通道上，之后该通道会被关闭，订阅也会自动取消。
func (sc *ShardCtrler) createCommitSubscription(logIndex int) chan Op {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if _, exists := sc.commitSubs[logIndex]; exists {
		// TODO:忽略该错误，因为在提交 logIndex 的日志条目时，存在当前节点是 Leader 节点，但在某一时刻失去领导权，重新选举后又成为 Leader 节点的情况。
		//panic(fmt.Sprintf("duplicate commit subscription for logIndex=%d", logIndex))
	}

	ch := make(chan Op, 1)
	sc.commitSubs[logIndex] = ch
	return ch
}

func (sc *ShardCtrler) popCommitSubscription(logIndex int) chan Op {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	ch := sc.commitSubs[logIndex]
	delete(sc.commitSubs, logIndex)
	return ch
}

// runUpdater 运行"updater"协程，该协程从Raft读取应用通道 applyCh 并更新数据存储；这是分布式共识中的复制状态机部分！
// 它还会通知订阅者（通过createCommitSubscription注册）。
func (sc *ShardCtrler) runUpdater() {
	go func() {
		// 定时检查服务器是否被杀死
		timer := time.NewTimer(CheckServerKilledInterval)
		defer timer.Stop()
		// 持续运行，直到服务器被杀死。
		for sc.killed() == false {
			select {
			case <-timer.C:
				timer.Stop()
				timer.Reset(CheckServerKilledInterval)
				continue
			case applyMsg := <-sc.applyCh:
				DPrintf("[%d] applyMsg: %+v", sc.me, applyMsg)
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
					lastRequestId, ok := sc.lastRequestIdPerClient[op.ClientId]
					if ok && lastRequestId >= op.RequestId {
						// 过时请求RequestId，如果是Query请求，则需要返回结果
						if op.OpType == QUERY {
							sc.handleQuery(&op)
						}
					} else {
						sc.mu.Lock()
						sc.lastRequestIdPerClient[op.ClientId] = op.RequestId
						switch op.OpType {
						case QUERY:
							sc.handleQuery(&op)
						case JOIN:
							sc.handleJoin(&op)
						case LEAVE:
							sc.handleLeave(&op)
						case MOVE:
							sc.handleMove(&op)
						default:
							panic(fmt.Errorf("unexpected command %v", op))
						}
						sc.mu.Unlock()
					}

					// 将此命令转发给对其索引感兴趣的订阅者，并关闭订阅 - 它是一次性使用的。
					if sub := sc.popCommitSubscription(applyMsg.CommandIndex); sub != nil {
						sub <- op
						close(sub)
					}

					// 在 Raft 日志变得很大时创建一个快照。
					sc.saveSnapshot(applyMsg.CommandIndex)
				} else if applyMsg.SnapshotValid {
					// 处理 applyMsg 中的快照。
					sc.installSnapshot(applyMsg.SnapshotTerm, applyMsg.SnapshotIndex, applyMsg.Snapshot)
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

// newConfigBasedOnLastConfig 基于最后一个配置创建一个新的配置副本，并返回该副本的引用。
func (sc *ShardCtrler) newConfigBasedOnLastConfig() Config {
	return sc.configs[len(sc.configs)-1].Copy()
}

// balanceShards 重新分配分片以实现负载均衡。
// TODO:一个分片键值系统的分片数量是固定的（NShards），因此我们需要在现有组之间重新分配这些分片，以确保每个组拥有尽可能均匀的分片数量。
func (sc *ShardCtrler) balanceShards(newConfig *Config) {
	// 如果没有分组，则所有分片都分配给组 0（无效组）。
	if len(newConfig.Groups) == 0 {
		for i := 0; i < NShards; i++ {
			newConfig.Shards[i] = 0
		}
		return
	}

	// 将 Config 中的 Shards 分片到分组的映射(shard -> gid)转换为分组到分片列表的映射(gid -> shards)
	group2shardsMap := sc.getGroup2ShardsMap(newConfig)

	// 负载均衡的核心逻辑
	for {
		// 获取拥有最少分片的组和拥有最多分片的组
		// 最少分片的组不能是特殊分组 0，最多分片的组可以是特殊分组 0
		gidOfMinShards := sc.getNonZeroGroupOrGroupOfMinShards(group2shardsMap)
		gidOfMaxShards := sc.getZeroGroupOrGroupOfMaxShards(group2shardsMap)

		// 如果拥有最多分片的组(不能是特殊分组 0)和拥有最少分片的组之间的分片数量差异小于等于 1，则认为负载均衡已完成，退出循环
		if gidOfMaxShards != 0 && (len(group2shardsMap[gidOfMaxShards])-len(group2shardsMap[gidOfMinShards]) <= 1) {
			break
		}

		// 将一个分片从拥有最多分片的组移动到拥有最少分片的组
		// 这里选择移动拥有最多分片的组的第一个分片
		shardToMove := group2shardsMap[gidOfMaxShards][0]
		// 将第一个分片从拥有最多分片的组中移除
		group2shardsMap[gidOfMaxShards] = group2shardsMap[gidOfMaxShards][1:]
		// 将该分片分配给拥有最少分片的组
		group2shardsMap[gidOfMinShards] = append(group2shardsMap[gidOfMinShards], shardToMove)
	}

	// 更新 newConfig 中的 Shards 映射
	for gid, shards := range group2shardsMap {
		for _, shard := range shards {
			newConfig.Shards[shard] = gid
		}
	}
}

// getGroup2ShardsMap 获取分组到分片列表的映射(gid -> shards)
func (sc *ShardCtrler) getGroup2ShardsMap(newConfig *Config) map[int][]int {
	// 创建一个映射，键是组ID（gid），值是该组拥有的分片列表
	group2shardsMap := map[int][]int{}

	// 初始化特殊的无效组 0，用于存储未分配的分片
	group2shardsMap[0] = []int{}

	// 初始化所有组的分片列表
	for gid := range newConfig.Groups {
		group2shardsMap[gid] = []int{}
	}

	// 填充分片列表
	for shard, gid := range newConfig.Shards {
		group2shardsMap[gid] = append(group2shardsMap[gid], shard)
	}
	return group2shardsMap
}

// getGroupOfMinShards 获取拥有最少分片的组，不能是特殊分组 0
func (sc *ShardCtrler) getNonZeroGroupOrGroupOfMinShards(group2shardsMap map[int][]int) int {
	// TODO:由于 map 的遍历顺序是随机的，在每个节点上可能会得到不同的结果。所以我们需要利用排序来确保每个节点上得到的结果是一致的。测试中需要比对 Shard 分配结果是否一致。
	// 搜集所有的 gids 并排序
	gids := make([]int, 0)
	for gid, _ := range group2shardsMap {
		gids = append(gids, gid)
	}

	// 对 gids 进行排序
	sort.Ints(gids)

	// 使用第一个非特殊分组作为比较元素，忽略特殊分组 0
	gidOfMinShards := -1
	minShards := NShards + 1

	// 遍历排序后的 gids，找到拥有最少分片的非特殊分组
	for _, gid := range gids {
		if gid != 0 && (gidOfMinShards == -1 || len(group2shardsMap[gid]) < minShards) {
			gidOfMinShards = gid
			minShards = len(group2shardsMap[gid])
		}
	}

	return gidOfMinShards
}

// getGroupOfMaxShards 获取拥有最多分片的组，如果特殊分组 0 中存在分片，则返回特殊分组 0，否则返回拥有最多分片的非特殊分组
func (sc *ShardCtrler) getZeroGroupOrGroupOfMaxShards(group2shardsMap map[int][]int) int {
	// 如果特殊分组 0 中存在分片，则直接返回特殊分组 0
	if len(group2shardsMap[0]) > 0 {
		return 0
	}

	// TODO:由于 map 的遍历顺序是随机的，在每个节点上可能会得到不同的结果。所以我们需要利用排序来确保每个节点上得到的结果是一致的。测试中需要比对 Shard 分配结果是否一致。
	// 搜集所有的 gids 并排序
	gids := make([]int, 0)
	for gid, _ := range group2shardsMap {
		gids = append(gids, gid)
	}

	// 对 gids 进行排序
	sort.Ints(gids)

	// 使用特殊分组 0 作为比较元素
	gidOfMaxShards := 0
	maxShards := len(group2shardsMap[0])

	// 遍历排序后的 gids，找到拥有最多分片的非特殊分组
	for _, gid := range gids {
		if len(group2shardsMap[gid]) > maxShards {
			gidOfMaxShards = gid
			maxShards = len(group2shardsMap[gid])
		}
	}
	return gidOfMaxShards
}

// handleQuery 处理 Query 请求，使用指针参数，将相应结果存储到 Op 的相关字段中。
func (sc *ShardCtrler) handleQuery(op *Op) {
	// 提取 QueryArgs
	args := op.Args.(QueryArgs)

	// 获取请求的配置编号
	num := args.Num

	if num < 0 || num >= len(sc.configs) {
		// 如果请求编号小于 0 或大于等于当前配置数量，则返回最新配置
		op.Config = sc.configs[len(sc.configs)-1]
	} else {
		// 返回指定编号的配置
		op.Config = sc.configs[num]
	}

	// 设置操作结果
	op.Err = OK
}

// handleJoin 处理 Join 请求，使用指针参数，将相应结果存储到 Op 的相关字段中。
func (sc *ShardCtrler) handleJoin(op *Op) {
	// 提取 JoinArgs
	args := op.Args.(JoinArgs)

	// 获取新的服务器组信息
	serversMap := args.Servers

	// 创建一个新的配置副本
	newConfig := sc.newConfigBasedOnLastConfig()

	// 更新配置编号
	newConfig.Num += 1

	// 更新配置信息
	// TODO:
	// 		JoinArgs.Servers 是一个 map[int][]string 类型的映射，表示新的 GID 到服务器列表的映射。
	//		1.GID 是一个整数，表示一个分组的唯一标识符，表示整个 Raft 集群。
	//		2.[]string 是一个字符串切片，表示属于该分组的服务器列表，即这个 Raft 集群中的所有服务器节点。
	//		3.由于我们实现的 Raft 算法并没有集群成员变更的功能，所以一个 GID 对应的服务器列表是不会变更的，所以我们在实现 Join 操作时，只需要将参数中的 GID 到服务器列表的映射添加到当前配置中即可。
	for gid, serversArr := range serversMap {
		newServersArr := make([]string, len(serversArr))
		copy(newServersArr, serversArr)
		if _, ok := newConfig.Groups[gid]; !ok {
			newConfig.Groups[gid] = newServersArr
		} else {
			// TODO:
			// 		由于我们实现的 Raft 算法并没有集群成员变更的功能，所以一个 GID 对应的服务器列表是不会变更的，所以我们在实现 Join 操作时，只需要将参数中的 GID 到服务器列表的映射添加到当前配置中即可。
			//		在没有集群成员变更功能的 Raft 算法中，代码永远不会被执行到这里。保留该代码是为了防止未来 Raft 算法实现了集群成员变更功能后，Join 操作仍然能够正确处理这种情况。
			newConfig.Groups[gid] = append(newConfig.Groups[gid], newServersArr...)
		}
	}

	//// 上述功能等效代码
	//for gid, serversArr := range serversMap {
	//	newConfig.Groups[gid] = serversArr
	//}

	// 重新分配分片
	sc.balanceShards(&newConfig)

	// 将新的配置添加到配置列表中
	sc.configs = append(sc.configs, newConfig)

	// 设置操作结果
	op.Err = OK
}

// handleLeave 处理 Leave 请求，使用指针参数，将相应结果存储到 Op 的相关字段中。
func (sc *ShardCtrler) handleLeave(op *Op) {
	// 提取 LeaveArgs
	args := op.Args.(LeaveArgs)

	// 获取新的服务器组信息
	GIDs := args.GIDs

	// 创建一个新的配置副本
	newConfig := sc.newConfigBasedOnLastConfig()

	// 更新配置编号
	newConfig.Num += 1

	// 获取分组到分片列表的映射
	group2shardsMap := sc.getGroup2ShardsMap(&newConfig)

	// 更新配置信息
	for _, gid := range GIDs {
		// 更新 Config 中的 Groups 字段
		if _, ok := newConfig.Groups[gid]; ok {
			delete(newConfig.Groups, gid)
		}
		// 更新 Config 中的 Shards 字段
		if shards, ok := group2shardsMap[gid]; ok {
			for _, shard := range shards {
				// 将分片分配给特殊的无效组 0
				newConfig.Shards[shard] = 0
			}
		}
	}

	// 重新分配分片
	sc.balanceShards(&newConfig)

	// 将新的配置添加到配置列表中
	sc.configs = append(sc.configs, newConfig)

	// 设置操作结果
	op.Err = OK
}

// handleMove 处理 Move 请求，使用指针参数，将相应结果存储到 Op 的相关字段中。
func (sc *ShardCtrler) handleMove(op *Op) {
	// 提取 MoveArgs
	args := op.Args.(MoveArgs)

	// 创建一个新的配置副本
	newConfig := sc.newConfigBasedOnLastConfig()

	// 更新配置编号
	newConfig.Num += 1

	// 更新配置信息
	newConfig.Shards[args.Shard] = args.GID

	// 将新的配置添加到配置列表中
	sc.configs = append(sc.configs, newConfig)

	// 设置操作结果
	op.Err = OK
}

// saveSnapshot 在 Raft 日志变得很大时创建一个快照。
func (sc *ShardCtrler) saveSnapshot(logIndex int) {
	// 如果服务器已被杀死，则不进行快照。
	if sc.killed() == true {
		return
	}

	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.maxraftstate == -1 || logIndex <= 0 || sc.rf.RaftStateSize() < sc.maxraftstate {
		return
	}

	//生成快照数据
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if e.Encode(sc.configs) != nil || e.Encode(sc.lastRequestIdPerClient) != nil {
		log.Fatalf("shardCtrler[%d] saveSnapshot encode error: configs=%+v, lastRequestIdPerClient=%+v", sc.me, sc.configs, sc.lastRequestIdPerClient)
	}
	data := w.Bytes()
	DPrintf("shardCtrler[%d] saveSnapshot: logIndex=%d, snapshotLength=%+v, configs=%+v, lastRequestIdPerClient=%+v", sc.me, logIndex, len(data), sc.configs, sc.lastRequestIdPerClient)
	sc.rf.Snapshot(logIndex, data)
}

// installSnapshot 安装快照，应用到状态机。
// TODO:安装快照时，需要为 KVServe 加锁。
func (sc *ShardCtrler) installSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) {
	// 如果服务器已被杀死，则不安装快照。
	if sc.killed() == true {
		return
	}

	sc.mu.Lock()
	defer sc.mu.Unlock()
	ok := sc.rf.CondInstallSnapshot(lastIncludedTerm, lastIncludedIndex, snapshot)
	if !ok {
		DPrintf("shardCtrler[%d] installSnapshot failed: lastIncludedTerm=%d, lastIncludedIndex=%d", sc.me, lastIncludedTerm, lastIncludedIndex)
		return
	}

	// 数据解码应用到状态机
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	// TODO:注意解码需使用 &运算符
	if d.Decode(&sc.configs) != nil || d.Decode(&sc.lastRequestIdPerClient) != nil {
		log.Fatalf("shardCtrler[%d] installSnapshot decode error: snapshot=%+v", sc.me, snapshot)
	}
	DPrintf("shardCtrler[%d] installSnapshot success: lastIncludedTerm=%d, lastIncludedIndex=%d, snapshotLength=%+v, configs=%+v, lastRequestIdPerClient=%+v", sc.me, lastIncludedTerm, lastIncludedIndex, len(snapshot), sc.configs, sc.lastRequestIdPerClient)
}

// installSnapshotForServerInit 在服务器初始化时安装快照。
func (sc *ShardCtrler) installSnapshotForServerInit() {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	// 获取
	snapshot := sc.rf.ReadSnapshot()
	if snapshot == nil || len(snapshot) <= 0 {
		DPrintf("shardCtrler[%d] installSnapshotForServerInit: no snapshot found", sc.me)
		return
	}

	// 数据解码应用到状态机
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	// TODO:注意解码需使用 &运算符
	if d.Decode(&sc.configs) != nil || d.Decode(&sc.lastRequestIdPerClient) != nil {
		log.Fatalf("shardCtrler[%d] installSnapshotForServerInit decode error: snapshotLength=%+v", sc.me, len(snapshot))
	}
	DPrintf("shardCtrler[%d] installSnapshotForServerInit snapshotLength=%v, configs=%+v, lastRequestIdPerClient=%+v", sc.me, len(snapshot), sc.configs, sc.lastRequestIdPerClient)
}

// 测试器在不再需要 ShardCtrler 实例时会调用 Kill()。
// 你不需要在 Kill() 中做任何事情，但如果需要（例如）关闭该实例的调试输出，可能会很方便。
func (sc *ShardCtrler) Kill() {
	atomic.StoreInt32(&sc.dead, 1)
	sc.rf.Kill()
	// 如果需要的话，可以在这里添加你的代码。
}

func (sc *ShardCtrler) killed() bool {
	z := atomic.LoadInt32(&sc.dead)
	return z == 1
}

// shardkv 测试器需要此方法
func (sc *ShardCtrler) Raft() *raft.Raft {
	return sc.rf
}

// servers[] 包含一组服务器的端口，这些服务器将通过 Raft 协作，以组成容错的 shardctrler 服务。
// me 是当前服务器在 servers[] 中的索引。
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister) *ShardCtrler {
	sc := new(ShardCtrler)
	sc.me = me

	sc.configs = make([]Config, 1)
	sc.configs[0].Groups = map[int][]string{}
	// TODO:注意，这里的第一个配置编号默认是 0，我们可以通过配置编号进行索引访问对应的配置。

	labgob.Register(Op{})
	sc.applyCh = make(chan raft.ApplyMsg)
	sc.rf = raft.Make(servers, me, persister, sc.applyCh)

	// 在这里编写你的代码。
	sc.maxraftstate = -1 // -1 表示不需要快照
	sc.commitSubs = make(map[int]chan Op)
	sc.lastRequestIdPerClient = make(map[int64]int64)
	sc.installSnapshotForServerInit()
	sc.runUpdater()

	return sc
}
