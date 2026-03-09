# Lab3：KV + Raft 项目介绍与复习

> 导航：[总目录](../README.md) | [核心入口](README.md) | [扩展入口](../extra/README.md) | [上一篇：Lab2](lab2-raft.md) | [下一篇：Lab4](lab4-shardkv.md)

## 一句话介绍

这个 Lab 完成的是一个建立在 Raft 之上的强一致 KV 服务：客户端请求先进入 Raft 日志，只有日志提交后才真正执行到 KV 状态机。

## 口述版

这个 Lab 里，核心工作是把 Lab2 的 Raft 接成一个真正可用的分布式 KV 系统。整体上 Clerk 负责找 Leader 和重试；KVServer 负责把 `Get/Put/Append` 请求封装成 `Op` 交给 Raft；后台 `runUpdater()` 从 `applyCh` 读取已提交日志并驱动状态机执行。为了保证写请求不被重复执行，实现里使用了 `ClientId + RequestId` 去重；3B 又进一步把 KV 数据和去重表一起做快照，避免日志无限增长。

---

## 解决的问题

- 客户端如何定位 Leader，并在 Leader 切换时重试
- 普通 KV 请求如何映射成 Raft 日志命令
- 请求何时才能真正返回成功
- 客户端重试时如何保证写请求只执行一次
- Raft 状态过大时如何通过快照压缩日志

---

## 基于当前实现的核心结构

源码位置：`src/kvraft/client.go`、`src/kvraft/server.go`、`src/kvraft/datastore.go`

### 1. 客户端 `Clerk`

```go
Clerk {
  servers
  leaderId
  clientId
  requestId
}
```

这几个字段分别解决：

- `leaderId`：优先向上次成功的 Leader 发请求
- `clientId`：唯一标识客户端
- `requestId`：为每个请求分配递增编号，用于去重

### 2. 状态机命令 `Op`

```go
Op {
  ClientId
  RequestId
  OpType    // GET / PUT / APPEND
  Key
  Value

  ResultValue
  ResultFound
  IsOldRequest
}
```

这个结构把“客户端请求”和“apply 后结果”合并在一起，便于在提交订阅通道中回传结果。

### 3. `KVServer`

```go
KVServer {
  rf
  applyCh
  ds                       // map[string]string
  lastRequestIdPerClient   // 去重表
  commitSubs               // logIndex -> chan Op
}
```

这份实现的一个亮点是 `commitSubs`：

- RPC handler 提交日志后，不忙等，不轮询
- 而是对该 `logIndex` 注册一个一次性订阅通道
- 当后台 `runUpdater()` 应用到对应日志时，再把结果送回去

---

## 基于当前实现的关键方法

### 1. Clerk：请求重试

```go
Get/PutAppend():
  args.ClientId = clientId
  args.RequestId = ++requestId

  while true:
      send RPC to leaderId
      if OK:
          return
      if ErrWrongLeader or timeout:
          leaderId = next server
          retry
```

这部分体现的是：**客户端侧容错**。

### 2. Server：RPC 处理入口

```go
Get(args):
  op = Op{ClientId, RequestId, GET, Key}
  logIndex, _, isLeader = rf.Start(op)
  if !isLeader:
      return ErrWrongLeader

  sub = createCommitSubscription(logIndex)
  wait sub or timeout
```

`PutAppend()` 的模式相同，只是 `OpType` 不同。

### 3. 提交订阅机制

```go
createCommitSubscription(logIndex):
  ch := make(chan Op, 1)
  commitSubs[logIndex] = ch
  return ch
```

这部分把“Raft 提交日志”和“RPC 返回结果”串起来，是当前实现最值得讲的细节之一。

### 4. `runUpdater()`：真正驱动状态机

```go
for applyMsg := range applyCh:
  op = applyMsg.Command.(Op)

  if request already executed:
      op.IsOldRequest = true
      if GET:
          read current value
  else:
      lastRequestIdPerClient[ClientId] = RequestId
      switch op.OpType:
          GET:    ds.Get()
          PUT:    ds.Put()
          APPEND: ds.Append()

  notify commitSubs[CommandIndex]
  maybe save snapshot
```

这个后台线程完成三件事：

- 去重
- 执行状态机
- 唤醒等待中的 RPC handler

### 5. 快照

```go
saveSnapshot(logIndex):
  if raft state too large:
      encode ds.Data + lastRequestIdPerClient
      rf.Snapshot(logIndex, snapshotBytes)

installSnapshot(...):
  if rf.CondInstallSnapshot(...):
      decode ds.Data + lastRequestIdPerClient
```

当前实现把 **KV 数据** 和 **去重表** 一起写入快照，这是 3B 的关键。

---

## 结构图

```mermaid
flowchart LR
    C[Clerk] -->|Get / Put / Append| S[KVServer Leader]
    S -->|Start(Op)| R[Raft]
    R -->|ApplyMsg| U[runUpdater]
    U --> D[DataStore]
    U --> T[commitSubs]
    T --> S
    S --> C

    classDef client fill:#E3F2FD,stroke:#1E88E5,color:#0D47A1,stroke-width:2px;
    classDef raft fill:#E8F5E9,stroke:#43A047,color:#1B5E20,stroke-width:2px;
    classDef state fill:#FFF3E0,stroke:#FB8C00,color:#E65100,stroke-width:2px;

    class C client;
    class S,R raft;
    class U,D,T state;
```

---

## 精简案例

假设有三个副本：`S0、S1、S2`，当前 `S0` 是 Leader。

### 场景 1：`Put(x, "1")`

#### 第一步：Clerk 发请求

```go
PutAppendArgs {
  ClientId = 1001
  RequestId = 7
  Key = "x"
  Value = "1"
  Op = PUT
}
```

#### 第二步：Leader 提交到 Raft

`S0` 把该请求封成 `Op`，调用：

```go
rf.Start(op)
```

Raft 为它分配日志位置，例如 `index = 12`。

#### 第三步：RPC 处理线程阻塞等待

`S0` 创建 `commitSubs[12]`，等待 `runUpdater()` 返回结果。

#### 第四步：Raft 提交日志

该日志被复制到多数节点后，`applyCh` 收到：

```go
ApplyMsg{CommandValid:true, CommandIndex:12, Command: op}
```

#### 第五步：`runUpdater()` 应用状态机

- 检查 `(ClientId=1001, RequestId=7)` 是否执行过
- 没执行过，于是执行 `ds.Put("x", "1")`
- 更新去重表：`lastRequestIdPerClient[1001] = 7`
- 把结果通过 `commitSubs[12]` 发回 RPC 处理线程

#### 第六步：RPC 返回成功

Clerk 收到 `OK`。

---

### 场景 2：重复请求

如果上面的 `Put(x,"1")` 已经成功提交，但回复在网络中丢失，Clerk 可能重新发同一个请求：

```go
(ClientId=1001, RequestId=7)
```

这时 `runUpdater()` 检查到：

```go
lastRequestIdPerClient[1001] >= 7
```

于是认定这是旧请求，不会再次执行 `Put`。这就保证了 **at-most-once**。

---

### 场景 3：快照

假设日志已经执行到 index=500，`RaftStateSize()` 接近阈值：

- `KVServer` 编码当前 `ds.Data`
- 同时编码 `lastRequestIdPerClient`
- 调用 `rf.Snapshot(500, snapshotBytes)`

以后节点重启时，只需要先恢复快照，再继续处理快照之后的日志。

---

## 简历可讲的实现点

- 基于自研 Raft 实现强一致 KV 服务，将 `Get/Put/Append` 映射为复制状态机日志命令
- 设计 `commitSubs` 提交订阅机制，把日志提交事件与 RPC 返回结果精确关联，避免忙等
- 实现 `ClientId + RequestId` 去重策略，保证客户端重试下写请求至多执行一次
- 将 KV 数据与去重元数据共同纳入快照，支持服务重启后的正确恢复
- 客户端侧实现 Leader 缓存与重试逻辑，提升请求成功率与恢复速度

---

## 复习时最该记住的点

1. Clerk 负责“找 Leader + 重试”
2. Server 不直接改 KV，而是先 `rf.Start(op)`
3. 真正执行状态机的是 `runUpdater()`
4. `commitSubs` 是当前实现最有代表性的工程细节
5. 快照里必须同时保存 KV 数据和去重表
