package shardctrler

//
// Shardctrler 客户端。
//

import "6.824/labrpc"
import "time"
import "crypto/rand"
import "math/big"
import "sync/atomic"

type Clerk struct {
	servers []*labrpc.ClientEnd
	// 在这里填写你的数据。
	clientId  int64 // 客户端唯一标识
	requestId int64 // 该客户端单调递增的请求 id
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	// 在这里编写你的代码。
	// 生成一个随机的 clientId
	ck.clientId = nrand()
	// 初始化请求 id
	ck.requestId = 0
	return ck
}

func (ck *Clerk) Query(num int) Config {
	args := &QueryArgs{}
	// 在这里编写你的代码。
	args.Num = num
	args.ClientId = ck.clientId
	args.RequestId = atomic.AddInt64(&ck.requestId, 1) // 使用原子操作确保请求 ID 单调递增
	for {
		// 尝试每一个已知的服务器。
		for _, srv := range ck.servers {
			var reply QueryReply
			ok := srv.Call("ShardCtrler.Query", args, &reply)
			if ok && reply.WrongLeader == false {
				return reply.Config
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (ck *Clerk) Join(servers map[int][]string) {
	args := &JoinArgs{}
	// 在这里编写你的代码。
	args.Servers = servers
	args.ClientId = ck.clientId
	args.RequestId = atomic.AddInt64(&ck.requestId, 1) // 使用原子操作确保请求 ID 单调递增

	for {
		// 尝试每一个已知的服务器。
		for _, srv := range ck.servers {
			var reply JoinReply
			ok := srv.Call("ShardCtrler.Join", args, &reply)
			if ok && reply.WrongLeader == false {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (ck *Clerk) Leave(gids []int) {
	args := &LeaveArgs{}
	// 在这里编写你的代码。
	args.GIDs = gids
	args.ClientId = ck.clientId
	args.RequestId = atomic.AddInt64(&ck.requestId, 1) // 使用原子操作确保请求 ID 单调递增

	for {
		// 尝试每一个已知的服务器。
		for _, srv := range ck.servers {
			var reply LeaveReply
			ok := srv.Call("ShardCtrler.Leave", args, &reply)
			if ok && reply.WrongLeader == false {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (ck *Clerk) Move(shard int, gid int) {
	args := &MoveArgs{}
	// 在这里编写你的代码。
	args.Shard = shard
	args.GID = gid
	args.ClientId = ck.clientId
	args.RequestId = atomic.AddInt64(&ck.requestId, 1) // 使用原子操作确保请求 ID 单调递增

	for {
		// 尝试每一个已知的服务器。
		for _, srv := range ck.servers {
			var reply MoveReply
			ok := srv.Call("ShardCtrler.Move", args, &reply)
			if ok && reply.WrongLeader == false {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}
