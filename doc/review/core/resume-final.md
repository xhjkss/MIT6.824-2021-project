# 最终简历项目条目版

> 导航：[总目录](../README.md) | [核心入口](README.md) | [扩展入口](../extra/README.md) | [上一篇：面试最短路径](interview-fasttrack.md) | [下一篇：一页纸话术](interview-onepage.md)

这份文档用于直接生成简历中的项目条目。下面给出多个可直接使用的版本，可根据版面和岗位方向选择。

---

# 版本一：推荐版（适中长度）

## 项目名

**MIT 6.824 Distributed Systems Labs（Go）**

## 项目描述

基于 Go 实现分布式系统核心组件，逐步完成 MapReduce 调度框架、Raft 共识模块、强一致 KV 服务以及支持动态重配置的分片 KV 系统。

## 项目亮点

- 实现分布式 MapReduce 框架，支持 Map/Reduce 两阶段调度、Worker 超时重派与中间文件分桶输出
- 独立实现 Raft 共识协议，覆盖领导者选举、日志复制、冲突回退、持久化恢复与快照压缩
- 基于 Raft 构建线性一致 KV 服务，将 `Get/Put/Append` 请求映射为复制日志，并通过 `ClientId + RequestId` 保证写请求至多一次执行
- 设计 `commitSubs` 提交订阅机制，将日志提交结果精准回传至 RPC 处理线程，避免忙等
- 实现 `ShardCtrler + ShardKV` 分片架构，支持 shard 重平衡、跨组迁移与旧副本清理，并将配置变更与迁移过程统一纳入组内 Raft

---

# 版本二：偏分布式 / 基础架构岗位

## 项目名

**基于 Go 的分布式一致性与分片 KV 系统**

## 项目描述

围绕复制状态机思路，从零实现 Raft 共识协议，并在其上构建强一致 KV 服务与支持动态重配置的分片 KV 系统。

## 项目亮点

- 从零实现 Raft，涵盖 Follower/Candidate/Leader 状态切换、随机超时选举、日志复制与提交推进
- 支持基于 `ConflictTerm/ConflictIndex` 的快速日志回退，以及 `Snapshot / InstallSnapshot / CondInstallSnapshot` 全链路快照机制
- 将客户端请求封装为状态机日志，提交后再驱动 KV 执行，保证线性一致性
- 设计分片迁移状态机 `Serving / Pulling / BePulling / GCingForDeletePeerShard`，保证重配置期间服务边界正确
- 实现配置中心 `ShardCtrler`，支持 shard 到 group 的确定性重平衡与历史配置查询

---

# 版本三：偏后端开发岗位

## 项目名

**基于 Go 的分布式 KV / ShardKV 服务**

## 项目描述

基于 Go 完成一套带一致性与容错能力的 KV 服务系统，涵盖请求调度、共识复制、幂等去重、快照恢复与分片迁移。

## 项目亮点

- 基于 RPC 实现 MapReduce 调度框架，支持任务状态管理与失败重试
- 使用 Raft 实现多副本日志一致性，将业务请求映射为复制状态机命令
- 通过 `ClientId + RequestId` 实现请求幂等去重，并通过提交订阅机制将日志提交与 RPC 返回解耦
- 将 KV 数据与去重元数据纳入快照，支持节点重启后的快速恢复
- 实现多组分片 KV 架构，支持配置变更、跨组数据迁移与旧副本回收

---

# 版本四：极简版（适合版面很紧）

## 项目名

**MIT 6.824 Distributed Systems Labs（Go）**

## 项目亮点

- 实现 MapReduce 调度、Raft 共识、强一致 KV 与分片 KV 系统
- 覆盖领导者选举、日志复制、快照压缩、请求去重、分片迁移等关键机制
- 将配置变更与分片安装统一纳入组内 Raft，保证重配置期间一致性

---

# 版本五：可直接粘贴到简历中的最终推荐条目

**MIT 6.824 Distributed Systems Labs（Go）**  
基于 Go 实现分布式系统核心组件，逐步完成 MapReduce 调度框架、Raft 共识模块、强一致 KV 服务以及支持动态重配置的分片 KV 系统。  
- 实现分布式 MapReduce 框架，支持 Map/Reduce 两阶段调度、Worker 超时重派与中间文件分桶输出  
- 独立实现 Raft 共识协议，覆盖领导者选举、日志复制、持久化恢复与快照压缩  
- 基于 Raft 构建线性一致 KV 服务，并通过 `ClientId + RequestId` 保证客户端重试下写请求至多一次执行  
- 设计 `commitSubs` 提交订阅机制，将日志提交事件与 RPC 返回结果精准关联  
- 实现 `ShardCtrler + ShardKV` 架构，支持 shard 重平衡、跨组迁移与旧副本清理

---

# 如果只保留 3 条，推荐这样裁剪

**MIT 6.824 Distributed Systems Labs（Go）**  
基于 Go 实现分布式系统核心组件，完成 MapReduce 调度、Raft 共识、强一致 KV 与分片 KV 系统。  
- 独立实现 Raft，覆盖领导者选举、日志复制、持久化恢复与快照压缩  
- 基于 Raft 构建线性一致 KV 服务，实现请求去重与提交订阅机制  
- 实现 `ShardCtrler + ShardKV` 分片架构，支持动态重配置、跨组迁移与旧副本清理

---

# 使用建议

- 如果简历目标是后端/服务端：优先保留 Lab3、Lab4 相关表述
- 如果目标是分布式/基础架构：优先突出 Raft、快照、Shard 迁移
- 如果版面有限：Lab1 一句带过即可，重点放 Lab2/3/4
- 面试时可按“Raft → KV → ShardKV”的顺序展开，逻辑最清楚
