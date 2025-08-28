package shardctrler

import "6.824/labgob"
import "time"

//
// 分片控制器：将分片分配给复制组。
//
// RPC 接口：
// Join(servers) —— 添加一组新的分组（gid -> 服务器列表映射）。
// Leave(gids) —— 删除一组分组。
// Move(shard, gid) —— 将某个分片从当前所有者转移到指定 gid。
// Query(num) -> 获取编号为 num 的配置，如果 num==-1 则获取最新配置。
//
// 一个 Config（配置）描述了一组副本分组，以及每个分片负责的副本组。配置有编号。配置 #0 是初始配置，没有分组，所有分片都分配给组 0（无效组）。
//
// 你需要为 RPC 参数结构体添加字段。
//

// 分片数量。
const NShards = 10

// 命令类型常量
const (
	QUERY = "Query"
	JOIN  = "Join"
	LEAVE = "Leave"
	MOVE  = "Move"
)

// 时间类常量
const (
	RpcTimeOut                = 500 * time.Millisecond
	CheckServerKilledInterval = 1000 * time.Millisecond
)

// TODO:
//
//	由于 Op 结构体需要被持久化到 Raft 日志中，因此需要注册以便进行编码和解码。
//	1.因为 Op 结构体中包含了 Args 字段，Args 字段的具体类型可能是 JoinArgs、LeaveArgs、MoveArgs 或 QueryArgs，需要对这些类型进行注册，否则在进行编码和解码时会出现错误。
//	2.因为 Op 结构体中还包含了 Config 字段，而 Config 结构体本身也需要被持久化到 Raft 日志中，因此也需要对 Config 类型进行注册。
//	3.该方法会在包初始化时自动调用，确保在使用 Op 结构体之前已经完成了必要的注册工作。
func init() {
	labgob.Register(QueryArgs{})
	labgob.Register(JoinArgs{})
	labgob.Register(LeaveArgs{})
	labgob.Register(MoveArgs{})
	labgob.Register(Config{})
}

// 一个配置 —— 分片到分组的分配。
// 请不要修改此处。
type Config struct {
	Num int // 配置编号
	// TODO:
	// 		1.分片与副本组的关系，一个分片只能对应一个副本组，但一个副本组可以对应多个分片，所以不可能存在多个副本组管理同一个分片的情况，因为这样会导致数据不一致的问题。
	//		2.如果需要在多个副本组实现数据一致，这需要 Raft 共识算法，使用 Raft 算法后就会变成一个副本组。
	//		3.综上所述，一个分片只能对应一个副本组，但一个副本组可以对应多个分片，不可能存在多个副本组管理同一个分片的情况
	Shards [NShards]int     // 分片到分组的映射（shard -> gid）
	Groups map[int][]string // 分组到服务器列表的映射（gid -> servers[]）
}

// Copy 返回 Config 的一个深拷贝。
func (config *Config) Copy() Config {
	newConfig := Config{
		Num:    config.Num,
		Shards: config.Shards,
		Groups: make(map[int][]string),
	}
	for gid, servers := range config.Groups {
		newServers := make([]string, len(servers))
		copy(newServers, servers)
		newConfig.Groups[gid] = newServers
	}
	return newConfig
}

// 错误类型常量
const (
	OK             = "OK"
	ErrWrongLeader = "ErrWrongLeader"
)

type Err string

type JoinArgs struct {
	Servers map[int][]string // 新的 GID 到服务器列表的映射
	// 字段名必须以大写字母开头，否则 RPC 会出错。
	ClientId  int64 // 客户端唯一标识
	RequestId int64 // 请求的唯一标识
}

type JoinReply struct {
	WrongLeader bool
	Err         Err
}

type LeaveArgs struct {
	GIDs []int
	// 字段名必须以大写字母开头，否则 RPC 会出错。
	ClientId  int64 // 客户端唯一标识
	RequestId int64 // 请求的唯一标识
}

type LeaveReply struct {
	WrongLeader bool
	Err         Err
}

type MoveArgs struct {
	Shard int
	GID   int
	// 字段名必须以大写字母开头，否则 RPC 会出错。
	ClientId  int64 // 客户端唯一标识
	RequestId int64 // 请求的唯一标识
}

type MoveReply struct {
	WrongLeader bool
	Err         Err
}

type QueryArgs struct {
	Num int // 期望获取的配置编号
	// 字段名必须以大写字母开头，否则 RPC 会出错。
	ClientId  int64 // 客户端唯一标识
	RequestId int64 // 请求的唯一标识
}

type QueryReply struct {
	WrongLeader bool
	Err         Err
	Config      Config
}
