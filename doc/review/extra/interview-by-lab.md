# 项目面试口述稿（按 Lab 拆分）

> 导航：[总目录](../README.md) | [核心入口](../core/README.md) | [扩展入口](README.md) | [上一篇：项目主讲稿](interview-master.md) | [下一篇：模拟面试](mock-interview.md)

这份文档用于面试时直接口述。每个 Lab 都给两版：

- **30 秒版**：适合先快速开场
- **90 秒版**：适合面试官追问后展开

整体建议：优先讲 Lab2、Lab3、Lab4；Lab1 作为项目起点简要带过即可。

---

# Lab1：MapReduce

## 30 秒版

Lab1 做的是一个简化版分布式 MapReduce 框架。整体上 Coordinator 负责维护 Map/Reduce 两阶段任务状态，Worker 通过 RPC 主动拉取任务。Map 阶段把输入文件转换成中间键值对并按 `ihash(key) % nReduce` 分桶，写成 `mr-X-Y` 中间文件；Reduce 阶段再把同一分区的中间文件聚合起来调用 `reducef`，输出 `mr-out-X`。实现里还做了任务超时重派，解决 Worker 宕机或卡住的问题。

## 90 秒版

Lab1 的重点不是业务逻辑，而是分布式任务调度。Coordinator 内部维护 `TaskType + TaskStatus + phase` 任务状态机，先初始化所有 Map 任务，每个输入文件对应一个 Map task。Worker 启动后进入循环，通过 `GetTask` RPC 主动拉任务，如果拿到 Map 任务，就读取输入文件、执行 `mapf`、把输出按 Reduce 分区写成 `mr-X-Y`；如果拿到 Reduce 任务，就读取属于该分区的所有中间文件、排序分组并执行 `reducef`，最后写成 `mr-out-X`。任务完成后通过 `CompleteTask` RPC 回报，Coordinator 在检测到本阶段任务全部完成后推进到下一阶段。实现里额外处理了 10 秒超时重派，以及临时文件加原子重命名，避免半成品输出被读取。

---

# Lab2：Raft

## 30 秒版

Lab2 实现的是一个完整的 Raft 共识模块。2A 完成选主和心跳，2B 完成日志复制和提交，2C 完成持久化恢复，2D 完成快照压缩。整体结构上，每个节点维护任期、投票、日志、提交位置以及 Leader 专属的 `nextIndex/matchIndex`。Leader 接收上层命令后写入日志并复制到多数节点，日志提交后通过 `applyCh` 交给上层状态机执行。

## 90 秒版

Lab2 是整个项目的核心。选举部分通过随机超时触发 Candidate 发起投票，请求里不仅带任期，还带最后日志索引和任期，保证只有日志至少一样新的候选人才能拿到票。日志复制部分由 Leader 处理，`Start(command)` 会把命令追加到本地日志，并通过 `AppendEntries` 复制给 Followers；Followers 会检查 `PrevLogIndex/PrevLogTerm` 是否匹配，不匹配时返回冲突索引和冲突任期，用于 Leader 快速回退。Leader 只有在当前任期的日志被多数副本确认时才推进 `commitIndex`，然后通过 `applyCh` 顺序交给上层。持久化部分把 `currentTerm/votedFor/log` 和快照边界一起编码保存；快照部分支持服务层调用 `Snapshot()` 截断日志，也支持 Leader 在 Follower 落后过多时发送 `InstallSnapshot`。当前实现里还专门做了日志索引和切片索引的转换，以及事件循环拆分选举、提交和心跳流程。

---

# Lab3：KV + Raft

## 30 秒版

Lab3 是把 Raft 接成一个真正可用的强一致 KV 服务。客户端侧 Clerk 负责缓存 Leader 并在失败时重试；服务端把 `Get/Put/Append` 请求封装成 `Op` 交给 Raft，只有日志提交后才真正作用到 KV 状态机。实现里用 `ClientId + RequestId` 做请求去重，并设计了 `commitSubs` 提交订阅机制，把日志提交结果精准回传给对应 RPC 处理线程。

## 90 秒版

Lab3 的核心思想是“请求先进入 Raft，再执行状态机”。KVServer 收到 `Get/Put/Append` 以后，不会直接改内存 map，而是先把请求封成 `Op`，调用 `rf.Start(op)` 写入 Raft 日志。如果当前节点不是 Leader，就直接返回 `ErrWrongLeader`；如果是 Leader，就为对应的日志索引注册一个一次性提交订阅 `commitSubs[logIndex]`，阻塞等待日志真正提交。后台 `runUpdater()` 持续从 `applyCh` 读取已提交日志，把 `Op` 应用到 `DataStore`，同时更新 `lastRequestIdPerClient` 去重表，并把执行结果写回订阅通道。这套设计的关键价值在于，RPC 返回结果与日志提交事件是精确绑定的，不需要忙等或轮询。3B 又进一步加入快照，把 KV 数据和去重元数据一起编码保存，这样节点重启后不仅能恢复数据，还能继续保证写请求至多执行一次。

---

# Lab4：ShardKV

## 30 秒版

Lab4 在 Lab3 的基础上实现了支持动态重配置的分片 KV 系统。整体上由 `ShardCtrler` 和 `ShardKV` 两部分组成：`ShardCtrler` 负责维护 shard 到 group 的配置；`ShardKV` 每个副本组内部继续使用 Raft，但只负责部分 shard。配置变化、分片安装和旧副本删除都作为组内 Raft 日志处理，从而保证迁移过程的一致性。

## 90 秒版

Lab4 的难点是“重配置期间如何保证一致性”。`ShardCtrler` 本身是一个 Raft 服务，维护一串 `Config`，通过 `Join/Leave/Move/Query` 更新 shard 到 gid 的映射，并使用确定性平衡逻辑重新分配 shard。`ShardKV` 这边，每个 shard 都维护自己的 KV 数据、去重表和状态，状态包括 `Serving / Pulling / BePulling / GCingForDeletePeerShard / NotServing`。当 leader 轮询到新配置后，会把配置变化作为 `ConfigureOperation` 提交到组内 Raft，统一更新每个 shard 的迁移状态：旧 owner 把要迁出的 shard 标成 `BePulling`，新 owner 把要接管的 shard 标成 `Pulling`。随后新 owner 会向旧 owner 发 `GetShards` RPC 拉取 shard 数据，但收到数据后不会直接安装，而是再次封装成 `ShardsMigrationOperation` 进入本组 Raft，保证所有副本一致接管。接管完成后状态进入 `GCingForDeletePeerShard`，再由新 owner 触发 `DeleteShards` 通知旧 owner 清理旧副本。整个流程里，配置变化、数据迁移、垃圾回收三类动作都通过 Raft 串到同一状态机里，核心目标就是保证任何时刻都只有正确的 group 对外服务该 shard。

---

# 项目整体 30 秒版

这个项目是 MIT 6.824 的一整套分布式系统实验，整体主线是从 MapReduce 调度框架一路做到基于 Raft 的强一致 KV，再扩展到支持动态重配置和分片迁移的 ShardKV。实现过程中覆盖了任务调度、领导者选举、日志复制、快照压缩、请求去重、配置管理和跨组数据迁移等一系列典型分布式系统问题。

# 项目整体 90 秒版

整个项目可以理解成四层递进。Lab1 先实现一个带容错能力的 MapReduce 框架，主要解决任务调度、阶段推进和 Worker 故障重试；Lab2 独立实现 Raft 共识模块，解决选主、日志复制、提交推进、持久化和快照问题；Lab3 把 Raft 接成线性一致的 KV 服务，请求先进入 Raft 日志，提交后再执行到状态机，并通过去重机制保证客户端重试下写请求不会重复执行；Lab4 再把单组 KV 扩展成多组分片 KV，引入 `ShardCtrler` 管理配置，并让配置变化、分片安装和旧副本删除全部进入组内 Raft，从而保证重配置和迁移过程中系统仍然一致。整体上，这个项目能比较完整地体现对分布式一致性、状态机复制和工程实现细节的理解。

---

# 使用建议

- 如果面试时间短：直接讲“项目整体 30 秒版 + Lab2 30 秒版 + Lab4 30 秒版”
- 如果面试官问实现细节：优先展开 Lab2 和 Lab4
- 如果面试官偏后端：重点讲 Lab3 的 `commitSubs`、去重与快照
- 如果面试官偏分布式：重点讲 Lab2 的日志复制与 Lab4 的迁移状态机
