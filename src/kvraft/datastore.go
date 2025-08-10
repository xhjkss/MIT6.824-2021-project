package kvraft

import "sync"

// DataStore 是一个简单的、并发安全的键值存储，用作 server 的后端。
type DataStore struct {
	Mu   sync.Mutex
	Data map[string]string
}

func NewDataStore() DataStore {
	return DataStore{
		Data: make(map[string]string),
	}
}

// Get 从数据存储中获取键的值，如果找到则返回 (v, true)，否则返回 ("", false)。
func (ds *DataStore) Get(key string) (string, bool) {
	ds.Mu.Lock()
	defer ds.Mu.Unlock()

	value, ok := ds.Data[key]
	return value, ok
}

// Put 将 datastore[key]=value，如果键之前存在于存储中且其值为 v，则返回 (v, true)，否则返回 ("", false)。
func (ds *DataStore) Put(key, value string) (string, bool) {
	ds.Mu.Lock()
	defer ds.Mu.Unlock()

	v, ok := ds.Data[key]
	ds.Data[key] = value
	return v, ok
}

// Append 执行追加操作:
// 如果键存在且其之前的值为v，则将其值更新为 v+value 并返回 (v, true)。
// 如果键不存在，则赋值 datastore[key]=value 并返回 ("", false)。
func (ds *DataStore) Append(key, value string) (string, bool) {
	ds.Mu.Lock()
	defer ds.Mu.Unlock()

	v, ok := ds.Data[key]
	ds.Data[key] += value
	return v, ok
}
