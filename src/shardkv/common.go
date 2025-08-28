package shardkv

import "6.824/labgob"
import "time"

//
// 分片的键值服务器。
// 有许多副本组，每个组都运行 Raft。
// Shardctrler 决定每个分片由哪个组服务。
// Shardctrler 可能会不时更改分片的分配。
//
// 你需要修改这些定义。
//

// TODO:该方法会在包初始化时自动调用，确保在使用 Op 结构体之前已经完成了必要的注册工作。
func init() {
	labgob.Register(PutAppendArgs{})
	labgob.Register(PutAppendReply{})
	labgob.Register(GetArgs{})
	labgob.Register(GetReply{})
}

// 错误类型常量
const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongGroup  = "ErrWrongGroup"
	ErrWrongLeader = "ErrWrongLeader"
	ErrNotReady    = "ErrNotReady"
)

// 命令类型常量
const (
	GET    = "Get"
	PUT    = "Put"
	APPEND = "Append"
)

// 时间类型常量
const (
	RpcTimeOut                = 500 * time.Millisecond
	CheckServerKilledInterval = 1000 * time.Millisecond
)

type Err string

// Put 或 Append 操作
type PutAppendArgs struct {
	// 你需要在这里添加字段定义。
	Key   string
	Value string
	Op    string // "Put" 或 "Append"
	// 你需要在这里添加字段定义。
	// 字段名必须以大写字母开头，否则 RPC 会出错。
	ClientId  int64 // 客户端唯一标识
	RequestId int64 // 请求的唯一标识
}

type PutAppendReply struct {
	Err Err
}

type GetArgs struct {
	Key string
	// 你需要在这里添加字段定义。
	ClientId  int64 // 客户端唯一标识
	RequestId int64 // 请求的唯一标识
}

type GetReply struct {
	Err   Err
	Value string
}
