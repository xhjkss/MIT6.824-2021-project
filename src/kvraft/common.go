package kvraft

import "time"

// 错误类型常量
const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongLeader = "ErrWrongLeader"
	ErrTimeOut     = "ErrTimeOut"
)

// 命令类型常量
const (
	GET    = "Get"
	PUT    = "Put"
	APPEND = "Append"
)

const (
	RpcTimeOut                = 500 * time.Millisecond
	CheckServerKilledInterval = 1000 * time.Millisecond
)

type Err string

// Put 或 Append 操作
type PutAppendArgs struct {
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
