package kvraft

import "6.824/labrpc"
import "crypto/rand"
import "math/big"
import "sync"
import "sync/atomic"
import "time"
import "6.824/raft"

type Clerk struct {
	servers []*labrpc.ClientEnd
	// 你需要修改这个结构体。
	mu        sync.Mutex
	leaderId  int   // 当前 leader 的 id
	clientId  int64 // 客户端唯一标识
	requestId int64 // 该客户端单调递增的请求 id
}

// 该函数可用于生成 clientId 和 commandId。
func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	// 你需要在这里添加代码。
	// 初始时假设第一个服务器是 leader
	ck.leaderId = 0
	// 生成一个随机的 clientId
	ck.clientId = nrand()
	// 初始化请求 id
	ck.requestId = 0
	return ck
}

// 获取指定 key 当前的值。
// 如果 key 不存在，则返回 ""。
// 如果遇到其他错误，会一直重试，直到成功。
//
// 你可以这样发送一个 RPC：
// ok := ck.servers[i].Call("KVServer.Get", &args, &reply)
//
// args 和 reply 的类型（包括是否为指针）
// 必须与 RPC 处理函数声明的参数类型一致。
// 并且 reply 必须以指针形式传递。
func (ck *Clerk) Get(key string) string {

	// 你需要修改这个函数。
	// 初始化请求参数
	args := GetArgs{
		ClientId:  ck.clientId,
		RequestId: atomic.AddInt64(&ck.requestId, 1), // 使用原子操作确保请求 ID 单调递增
		Key:       key,
	}

	// 获取当前 leader 的 ID
	leaderId := ck.currentLeader()
	for {
		// 每个 RPC 请求对应一个 GetReply，所以需要在循环中重新初始化 reply
		reply := GetReply{}
		// 发送 Get RPC
		ok := ck.sendGet(leaderId, &args, &reply)
		if ok {
			switch reply.Err {
			case OK:
				// 如果请求成功，返回获取到的值
				DPrintf("OpType: Get, ClientId: [%v], RequestId: [%v], Key: %s, Value: %s", ck.clientId, args.RequestId, key, reply.Value)
				return reply.Value
			case ErrNoKey:
				// 如果是 ErrNoKey 错误，表示 key 不存在，直接返回空字符串
				DPrintf("OpType: Get, ClientId: [%v], RequestId: [%v], Key: %s, Value: not found", ck.clientId, args.RequestId, key)
				return ""
			case ErrTimeOut:
				// 如果是 ErrTimeOut 错误，说明服务器处理超时(服务器可能从 Leader 切换为了 Follower)，尝试切换到下一个服务器作为 leader，并继续尝试
				DPrintf("OpType: Get, ClientId: [%v], RequestId: [%v], Error: TimeOut on LeaderId [%v]", ck.clientId, args.RequestId, leaderId)
				leaderId = ck.changeLeader()
				continue
			case ErrWrongLeader:
				// 如果是 ErrWrongLeader 错误，切换到下一个服务器作为 leader，并继续尝试
				DPrintf("OpType: Get, ClientId: [%v], RequestId: [%v], Error: Wrong LeaderId [%v]", ck.clientId, args.RequestId, leaderId)
				leaderId = ck.changeLeader()
				time.Sleep(raft.ChangeLeaderInterval)
				continue
			default:
				time.Sleep(raft.ChangeLeaderInterval)
				leaderId = ck.changeLeader()
				continue
			}
		} else {
			// 如果 RPC 调用失败，说明 RPC 超时或网络问题，切换到下一个服务器作为 leader，并继续尝试
			DPrintf("OpType: Get, ClientId: [%v], RequestId: [%v], Error: RPC call failed on LeaderId [%v]", ck.clientId, args.RequestId, leaderId)
			leaderId = ck.changeLeader()
			time.Sleep(raft.ChangeLeaderInterval)
			continue
		}
	}
}

// 向服务器发送 Get RPC
func (ck *Clerk) sendGet(server int, args *GetArgs, reply *GetReply) bool {
	DPrintf("client [%v] send Get to server [%v], args: %+v", ck.clientId, server, args)
	ok := ck.servers[server].Call("KVServer.Get", args, reply)
	return ok
}

// Put 和 Append 共享的函数。
//
// 你可以这样发送一个 RPC：
// ok := ck.servers[i].Call("KVServer.PutAppend", &args, &reply)
//
// args 和 reply 的类型（包括是否为指针）
// 必须与 RPC 处理函数声明的参数类型一致。
// 并且 reply 必须以指针形式传递。
func (ck *Clerk) PutAppend(key string, value string, op string) {
	// 你需要修改这个函数。
	// 初始化请求参数
	args := PutAppendArgs{
		ClientId:  ck.clientId,
		RequestId: atomic.AddInt64(&ck.requestId, 1), // 使用原子操作确保请求 ID 单调递增
		Key:       key,
		Value:     value,
		Op:        op,
	}

	// 获取当前 leader 的 ID
	leaderId := ck.currentLeader()
	for {
		// 每个 RPC 请求对应一个 PutAppendReply，所以需要在循环中重新初始化 reply
		reply := PutAppendReply{}
		// 发送 PutAppend RPC
		ok := ck.sendPutAppend(leaderId, &args, &reply)
		if ok {
			switch reply.Err {
			case OK:
				// 如果请求成功，返回获取到的值
				DPrintf("OpType: %s, ClientId: [%v], RequestId: [%v], Key: %s, Value: %s", op, ck.clientId, args.RequestId, key, value)
				return
			case ErrNoKey:
				DPrintf("OpType: %s, ClientId: [%v], RequestId: [%v], Key: %s, Value: not found", op, ck.clientId, args.RequestId, key)
				return
			case ErrTimeOut:
				// 如果是 ErrTimeOut 错误，说明服务器处理超时(服务器可能从 Leader 切换为了 Follower)，尝试切换到下一个服务器作为 leader，并继续尝试
				DPrintf("OpType: %s, ClientId: [%v], RequestId: [%v], Error: TimeOut on LeaderId [%v]", op, ck.clientId, args.RequestId, leaderId)
				leaderId = ck.changeLeader()
				continue
			case ErrWrongLeader:
				// 如果是 ErrWrongLeader 错误，切换到下一个服务器作为 leader，并继续尝试
				DPrintf("OpType: %s, ClientId: [%v], RequestId: [%v], Error: Wrong LeaderId [%v]", op, ck.clientId, args.RequestId, leaderId)
				leaderId = ck.changeLeader()
				time.Sleep(raft.ChangeLeaderInterval)
				continue
			default:
				time.Sleep(raft.ChangeLeaderInterval)
				leaderId = ck.changeLeader()
				continue
			}
		} else {
			// 如果 RPC 调用失败，说明 RPC 超时或网络问题，切换到下一个服务器作为 leader，并继续尝试
			DPrintf("OpType: %s, ClientId: [%v], RequestId: [%v], Error: RPC call failed on LeaderId [%v]", op, ck.clientId, args.RequestId, leaderId)
			leaderId = ck.changeLeader()
			time.Sleep(raft.ChangeLeaderInterval)
			continue
		}
	}
}

// 向服务器发送 PutAppend RPC
func (ck *Clerk) sendPutAppend(server int, args *PutAppendArgs, reply *PutAppendReply) bool {
	DPrintf("client [%v] send PutAppend to server [%v], args: %+v", ck.clientId, server, args)
	ok := ck.servers[server].Call("KVServer.PutAppend", args, reply)
	return ok
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, PUT)
}
func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, APPEND)
}

// currentLeader 返回当前的 leader ID。
// 这个函数是线程安全的，使用了互斥锁来保护对 leader
func (ck *Clerk) currentLeader() (leaderId int) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	leaderId = ck.leaderId
	return leaderId
}

// changeLeader 切换到下一个服务器作为 leader。
// 这个函数是线程安全的，使用了互斥锁来保护对 leader
func (ck *Clerk) changeLeader() (leaderId int) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.leaderId = (ck.leaderId + 1) % len(ck.servers)
	return ck.leaderId
}
