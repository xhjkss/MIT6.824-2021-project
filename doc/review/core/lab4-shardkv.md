# Lab4：ShardKV 项目介绍与复习

> 导航：[总目录](../README.md) | [核心入口](README.md) | [扩展入口](../extra/README.md) | [上一篇：Lab3](lab3-kvraft.md) | [下一篇：知识点索引](index.md)

## 一句话介绍

这个 Lab 完成的是一个可动态重配置的分片 KV 系统：ShardCtrler 负责维护 shard 到 group 的配置，ShardKV 负责在配置变化时迁移 shard 数据并持续提供强一致服务。

## 口述版

这个 Lab 里，核心工作是把 Lab3 的单组 KV 扩展成多组分片 KV。整体上分成两个子系统：`ShardCtrler` 管理配置，决定每个 shard 当前归哪个 `gid`；`ShardKV` 组内继续使用 Raft 保证一致性，但每个组只负责部分 shard。当前实现里，配置变化、分片拉取、分片删除确认都作为状态机操作进入 Raft，从而保证组内所有副本对重配置和迁移过程有一致视图。

---

## 解决的问题

- 整个 key 空间如何切成多个 shard 并分配给不同副本组
- group 加入/离开后如何重新平衡 shard
- 新 owner 如何从旧 owner 拉取 shard 数据
- 迁移期间如何防止旧 owner 和新 owner 同时对外服务同一个 shard
- 分片迁移后如何进行旧数据清理

---

## 第一部分：ShardCtrler

源码位置：`src/shardctrler/common.go`、`src/shardctrler/server.go`

### 1. 配置结构 `Config`

```go
Config {
  Num
  Shards [NShards]int     // shard -> gid
  Groups map[int][]string // gid -> servers
}
```

这就是系统的“元数据真相”：当前每个 shard 应该由哪个 group 服务。

### 2. 控制器支持的操作

```go
OpType = { QUERY, JOIN, LEAVE, MOVE }
```

- `Join`：新 group 加入
- `Leave`：旧 group 离开
- `Move`：人工迁移某个 shard
- `Query`：查询配置

### 3. 基于当前实现的关键方法

#### `handleJoin()`

```go
newConfig = copy(lastConfig)
newConfig.Num++
add new groups
balanceShards(newConfig)
append newConfig to configs
```

#### `handleLeave()`

```go
newConfig = copy(lastConfig)
newConfig.Num++
remove leaving groups
set their shards to 0
balanceShards(newConfig)
append newConfig
```

#### `balanceShards()`

```go
while maxGroupShards - minGroupShards > 1:
    move one shard from max group to min group
```

当前实现里专门对 gid 排序，以确保不同副本在 Go `map` 无序遍历下仍能得到同样的平衡结果。

---

## 第二部分：ShardKV

源码位置：`src/shardkv/common.go`、`src/shardkv/shard.go`、`src/shardkv/server.go`

### 1. 每个 shard 的本地状态

```go
Shard {
  Data map[string]string
  LastRequestIdPerClient map[int64]int64
  Status
}
```

### 2. shard 状态机

```go
ShardStatus = {
  NotServing,
  Serving,
  Pulling,
  BePulling,
  GCingForDeletePeerShard
}
```

这 5 个状态非常关键：

- `Serving`：当前 group 正常对外服务该 shard
- `Pulling`：当前 group 应该接管，但数据还没拉到
- `BePulling`：当前 group 旧配置里拥有该 shard，正在等待新 owner 拉走
- `GCingForDeletePeerShard`：新 owner 已拿到数据，等待旧 owner 删除旧副本确认
- `NotServing`：当前 group 不负责该 shard

### 3. ShardKV 核心结构

```go
ShardKV {
  rf
  applyCh
  gid
  shards [NShards]Shard
  lastConfig
  currentConfig
  sc            // shardctrler clerk
  commitSubs
}
```

---

## 基于当前实现的关键方法

### 1. 普通请求处理：先判断能否服务

```go
canServe(shardId):
  return currentConfig.Shards[shardId] == gid &&
         (status == Serving || status == GCingForDeletePeerShard)
```

这条判断很重要：迁移中的 shard 即使理论归当前 group，也不能立刻对外服务。

### 2. 普通请求进入 Raft

```go
Get/PutAppend:
  op = NormalOperation
  rf.Start(op)
  wait commitSubs[logIndex]
```

和 Lab3 一样，客户端请求不能直接改状态机，必须先进入组内 Raft。

### 3. `applyConfigureOperation()`：应用新配置

```go
if currentConfig.Num + 1 == nextConfig.Num:
  for shard in currentConfig owned by me:
      if nextConfig no longer assigns it to me:
          status = BePulling

  for shard in nextConfig owned by me:
      if currentConfig did not assign it to me:
          status = Pulling

  lastConfig = currentConfig
  currentConfig = nextConfig
```

这一步把“配置变化”翻译成“每个 shard 进入什么迁移状态”。

### 4. `shardsMigrationAction()`：拉取新 shard

```go
for each shard with status Pulling:
  group by old gid
  send GetShards RPC to old owner
  if reply OK:
      rf.Start(ShardsMigrationOperation(reply))
```

注意：收到 `GetShards` 结果后，没有直接修改内存，而是再次进入 Raft，保证本组所有副本一致安装新 shard。

### 5. `applyShardsMigrationOperation()`：安装迁移来的 shard

```go
if configNum matches currentConfig:
  for each shard in reply:
      if shard status == Pulling:
          install shard data
          status = GCingForDeletePeerShard
```

### 6. `gcAction()`：通知旧 owner 删除旧 shard

```go
for each shard with status GCingForDeletePeerShard:
  send DeleteShards RPC to old owner
  if reply OK:
      rf.Start(GCOperation(args, reply))
```

### 7. `applyGCOperation()`：完成迁移闭环

```go
if shard status == GCingForDeletePeerShard:
    status = Serving
else if shard status == BePulling:
    shard = NewShard(NotServing)
```

含义：

- 对新 owner：迁移结束，正式开始服务
- 对旧 owner：对方已经接管，彻底停止服务并清空本地 shard

---

## 结构图

```mermaid
flowchart LR
    SC[ShardCtrler<br/>Config Service] -->|Query Config| G1[Group G1]
    SC -->|Query Config| G2[Group G2]

    G1 -->|GetShards / DeleteShards| G2
    G2 -->|GetShards / DeleteShards| G1

    C[Client] -->|key2shard + config lookup| G1
    C -->|key2shard + config lookup| G2

    classDef ctrl fill:#E8F5E9,stroke:#43A047,color:#1B5E20,stroke-width:2px;
    classDef group fill:#E3F2FD,stroke:#1E88E5,color:#0D47A1,stroke-width:2px;
    classDef client fill:#FFF3E0,stroke:#FB8C00,color:#E65100,stroke-width:2px;

    class SC ctrl;
    class G1,G2 group;
    class C client;
```

---

## 分片迁移状态图

```mermaid
stateDiagram-v2
    [*] --> NotServing
    NotServing --> Serving: 初始配置分配给当前group
    Serving --> BePulling: 新配置把shard迁出
    NotServing --> Pulling: 新配置把shard迁入
    Pulling --> GCingForDeletePeerShard: 拉取数据并安装成功
    GCingForDeletePeerShard --> Serving: 旧owner删除确认完成
    BePulling --> NotServing: 新owner接管且删除流程完成

    classDef s1 fill:#ECEFF1,stroke:#607D8B,color:#263238;
    classDef s2 fill:#E3F2FD,stroke:#1E88E5,color:#0D47A1;
    classDef s3 fill:#FFF3E0,stroke:#FB8C00,color:#E65100;
    classDef s4 fill:#F3E5F5,stroke:#8E24AA,color:#4A148C;

    class NotServing s1;
    class Serving s2;
    class Pulling,BePulling s3;
    class GCingForDeletePeerShard s4;
```

---

## 精简案例

假设有两个 group：

- `G1`：旧 owner
- `G2`：新 owner

某个时刻配置从 `Config 5` 变为 `Config 6`，其中 **shard 3 从 G1 迁移到 G2**。

### 第一步：ShardCtrler 生成新配置

`Config 6` 中记录：

```txt
shard 3 -> G2
```

### 第二步：两个 group 轮询到新配置

- `G1` 应用新配置后，把 `shard 3` 状态改为 `BePulling`
- `G2` 应用新配置后，把 `shard 3` 状态改为 `Pulling`

此时：

- `G1` 不再对外正常服务该 shard
- `G2` 也还不能立刻服务，因为数据还没拉到

### 第三步：G2 拉取 shard 3

`G2` 执行 `shardsMigrationAction()`：

- 向 `G1` 发送 `GetShards(ConfigNum=6, ShardIds=[3])`
- `G1` 返回 shard 3 的完整数据与去重表

### 第四步：G2 通过 Raft 安装 shard

`G2` 不直接改内存，而是把返回结果封成 `ShardsMigrationOperation` 再交给本组 Raft。

apply 后：

- `shard 3` 数据正式安装成功
- 状态变为 `GCingForDeletePeerShard`

### 第五步：G2 通知 G1 删除旧副本

`G2` 执行 `gcAction()`：

- 向 `G1` 发送 `DeleteShards(ConfigNum=6, ShardIds=[3])`
- `G1` 通过本组 Raft 一致处理删除

### 第六步：迁移完成

- `G1` 把 `shard 3` 变为 `NotServing`
- `G2` 把 `shard 3` 变为 `Serving`

最终，只有 `G2` 对外服务 shard 3，请求路由也会落到 `G2`。

---

## 简历可讲的实现点

- 在单组 KV 基础上扩展实现分片 KV 服务，引入 `ShardCtrler + ShardKV` 双层架构
- 使用配置版本 `Config` 管理 shard 到副本组映射，并实现确定性 shard 重平衡逻辑
- 设计 `Pulling / BePulling / GCingForDeletePeerShard` 分片状态机，精确表达迁移阶段
- 将配置变更、分片安装、旧副本删除确认统一纳入组内 Raft，保证重配置期间组内副本状态一致
- 迁移时同时传递 shard 数据和去重元数据，保证跨组迁移后仍满足 at-most-once 语义

---

## 复习时最该记住的点

1. `ShardCtrler` 管的是“配置”，`ShardKV` 管的是“数据”
2. 配置变化不是直接改内存，而是先进入 Raft
3. 新 owner 拉 shard 后，也必须通过 Raft 一致安装
4. 旧 owner 删除 shard 前，新 owner 还处于过渡状态
5. 整个 Lab4 的本质，是把“重配置”和“分片迁移”也做成复制状态机的一部分
