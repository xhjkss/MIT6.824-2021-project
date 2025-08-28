package shardkv

// 分片状态类型和常量
type ShardStatus uint8

const (
	// TODO:
	//		NotServing: 该分片当前不提供服务，不能处理客户端请求。
	//		Serving: 该分片正在正常服务，可以处理客户端请求。
	//		Pulling: 该分片正在从另一个组拉取数据，暂时不处理客户端请求。
	//		BePulling: 该分片正在被另一个组拉取数据，暂时不处理客户端请求。
	//		GCingForDeletePeerShard: 该分片正在进行垃圾回收操作，等待其他组确认删除其副本。
	NotServing ShardStatus = iota
	Serving
	Pulling
	BePulling
	GCingForDeletePeerShard
)

// Shard 分片的数据结构
type Shard struct {
	// TODO:由于分片需要通过 RPC 传输，所以每个字段都都必须大写。
	// 当前分片的键值存储
	Data map[string]string
	// 记录每个客户端的最新操作的 RequestId
	LastRequestIdPerClient map[int64]int64
	// 当前分片的状态
	Status ShardStatus
}

func NewShard(status ShardStatus) Shard {
	return Shard{
		Data:                   make(map[string]string),
		LastRequestIdPerClient: make(map[int64]int64),
		Status:                 status,
	}
}

func (ds *Shard) Copy() Shard {
	newShard := Shard{
		Data:                   make(map[string]string),
		LastRequestIdPerClient: make(map[int64]int64),
		Status:                 ds.Status,
	}
	for key, value := range ds.Data {
		newShard.Data[key] = value
	}
	for client, requestId := range ds.LastRequestIdPerClient {
		newShard.LastRequestIdPerClient[client] = requestId
	}
	return newShard
}

// Get 从数据存储中获取键的值，如果找到则返回 (v, true)，否则返回 ("", false)。
func (ds *Shard) Get(key string) (string, bool) {
	value, ok := ds.Data[key]
	return value, ok
}

// Put 将 datastore[key]=value，如果键之前存在于存储中且其值为 v，则返回 (v, true)，否则返回 ("", false)。
func (ds *Shard) Put(key, value string) (string, bool) {
	v, ok := ds.Data[key]
	ds.Data[key] = value
	return v, ok
}

// Append 执行追加操作:
// 如果键存在且其之前的值为v，则将其值更新为 v+value 并返回 (v, true)。
// 如果键不存在，则赋值 datastore[key]=value 并返回 ("", false)。
func (ds *Shard) Append(key, value string) (string, bool) {
	v, ok := ds.Data[key]
	ds.Data[key] += value
	return v, ok
}
