package shardkv

//
// 客户端代码，用于与分片的键值服务通信。
//
// 客户端首先与 shardctrler 通信，以获取分片（键）到分组的分配信息，然后与持有该键分片的分组进行通信。
//

import "6.824/labrpc"
import "crypto/rand"
import "math/big"
import "6.824/shardctrler"
import "time"
import "sync/atomic"

// 键属于哪个分片？
// 请使用此函数，并且请不要修改它。
func key2shard(key string) int {
	shard := 0
	if len(key) > 0 {
		shard = int(key[0])
	}
	shard %= shardctrler.NShards
	return shard
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

type Clerk struct {
	sm       *shardctrler.Clerk
	config   shardctrler.Config
	make_end func(string) *labrpc.ClientEnd
	// 你需要修改这个结构体。
	clientId  int64 // 客户端唯一标识
	requestId int64 // 该客户端单调递增的请求 id
}

// 测试器会调用 MakeClerk。
//
// ctrlers[] 用于调用 shardctrler.MakeClerk()。
//
// make_end(servername) 会将 Config.Groups[gid][i] 中的服务器名转换为 labrpc.ClientEnd，可以用于发送 RPC 请求。
func MakeClerk(ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.sm = shardctrler.MakeClerk(ctrlers)
	ck.make_end = make_end
	// 你需要在这里添加代码。
	// 生成一个随机的 clientId
	ck.clientId = nrand()
	// 初始化请求 id
	ck.requestId = 0
	return ck
}

// 获取指定键的当前值。
// 如果键不存在则返回 ""。
// 在遇到其他所有错误时会一直重试。
// 你需要修改此函数。
func (ck *Clerk) Get(key string) string {
	args := GetArgs{}
	args.Key = key
	args.ClientId = ck.clientId
	args.RequestId = atomic.AddInt64(&ck.requestId, 1)

	for {
		shard := key2shard(key)
		gid := ck.config.Shards[shard]
		if servers, ok := ck.config.Groups[gid]; ok {
			// 尝试该分片的每个服务器。
			for si := 0; si < len(servers); si++ {
				srv := ck.make_end(servers[si])
				var reply GetReply
				ok := srv.Call("ShardKV.Get", &args, &reply)
				if ok && (reply.Err == OK || reply.Err == ErrNoKey) {
					return reply.Value
				}
				if ok && (reply.Err == ErrWrongGroup) {
					break
				}
				// ... 非 ok，或者 ErrWrongLeader
			}
		}
		time.Sleep(100 * time.Millisecond)
		// 向控制器请求最新的配置信息。
		ck.config = ck.sm.Query(-1)
	}

	return ""
}

// Put 和 Append 共享的函数。
// 你需要修改此函数。
func (ck *Clerk) PutAppend(key string, value string, op string) {
	args := PutAppendArgs{}
	args.Key = key
	args.Value = value
	args.Op = op
	args.ClientId = ck.clientId
	args.RequestId = atomic.AddInt64(&ck.requestId, 1)

	for {
		shard := key2shard(key)
		gid := ck.config.Shards[shard]
		if servers, ok := ck.config.Groups[gid]; ok {
			for si := 0; si < len(servers); si++ {
				srv := ck.make_end(servers[si])
				var reply PutAppendReply
				ok := srv.Call("ShardKV.PutAppend", &args, &reply)
				if ok && reply.Err == OK {
					return
				}
				if ok && reply.Err == ErrWrongGroup {
					break
				}
				// ... 非 ok，或者 ErrWrongLeader
			}
		}
		time.Sleep(100 * time.Millisecond)
		// 向控制器请求最新的配置信息。
		ck.config = ck.sm.Query(-1)
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, PUT)
}
func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, APPEND)
}
