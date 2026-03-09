# 知识点索引版

> 导航：[总目录](../README.md) | [核心入口](README.md) | [扩展入口](../extra/README.md) | [上一篇：Lab4](lab4-shardkv.md) | [下一篇：面试最短路径](interview-fasttrack.md)

这份文档用于按关键词快速定位复习内容。适合在面试前按知识点查漏补缺。

---

# 一、整体主线索引

## MapReduce

关键词：

- Coordinator
- Worker
- `mapf/reducef`
- `mr-X-Y`
- `mr-out-X`
- 超时重派

对应文档：

- [Lab1：MapReduce 项目介绍与复习](lab1-mapreduce.md)

## Raft

关键词：

- Follower / Candidate / Leader
- `currentTerm`
- `votedFor`
- `commitIndex`
- `lastApplied`
- `nextIndex`
- `matchIndex`
- `AppendEntries`
- `RequestVote`
- `Snapshot`
- `InstallSnapshot`

对应文档：

- [Lab2：Raft 项目介绍与复习](lab2-raft.md)

## KV + Raft

关键词：

- `Op`
- `commitSubs`
- `runUpdater`
- `ClientId + RequestId`
- 去重
- 快照恢复

对应文档：

- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)

## ShardKV

关键词：

- `ShardCtrler`
- `Config`
- shard 重平衡
- `Pulling`
- `BePulling`
- `GCingForDeletePeerShard`
- `GetShards`
- `DeleteShards`
- 配置变更进入 Raft

对应文档：

- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)

---

# 二、按问题索引

## 1. 为什么 Worker 是主动拉任务？

看：
- [Lab1：MapReduce 项目介绍与复习](lab1-mapreduce.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 主动拉模型
- 调度简化
- 故障处理

## 2. `nMap` 和 `nReduce` 分别是什么？

看：
- [Lab1：MapReduce 项目介绍与复习](lab1-mapreduce.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- Map 任务数
- Reduce 任务数
- 中间文件矩阵

## 3. 为什么中间文件命名为 `mr-X-Y`？

看：
- [Lab1：MapReduce 项目介绍与复习](lab1-mapreduce.md)

关键词：
- Map 输出分桶
- Reduce 输入定位

## 4. 为什么 Raft 需要 Leader？

看：
- [Lab2：Raft 项目介绍与复习](lab2-raft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 单写入口
- 日志顺序
- 多主冲突避免

## 5. `commitIndex` 和 `lastApplied` 区别是什么？

看：
- [Lab2：Raft 项目介绍与复习](lab2-raft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 已提交
- 已执行

## 6. 为什么只提交当前任期的日志？

看：
- [Lab2：Raft 项目介绍与复习](lab2-raft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- Raft 安全性
- Leader Completeness

## 7. `nextIndex` 和 `matchIndex` 分别做什么？

看：
- [Lab2：Raft 项目介绍与复习](lab2-raft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 复制进度
- 提交统计

## 8. 为什么需要快照？

看：
- [Lab2：Raft 项目介绍与复习](lab2-raft.md)
- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)

关键词：
- 日志压缩
- 快速恢复

## 9. 为什么 `Get` 也要进入 Raft？

看：
- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 线性一致性
- 避免旧读

## 10. 为什么不能在 RPC handler 里直接改 KV？

看：
- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)

关键词：
- 状态机复制
- 顺序一致

## 11. `commitSubs` 是什么？

看：
- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 提交订阅
- RPC 返回关联

## 12. 为什么要用 `ClientId + RequestId` 去重？

看：
- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 客户端重试
- 幂等
- at-most-once

## 13. 为什么快照里还要保存去重表？

看：
- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 去重状态恢复

## 14. `ShardCtrler` 是做什么的？

看：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)

关键词：
- 配置中心
- shard -> gid
- 重平衡

## 15. 为什么 `ShardCtrler` 自己也要用 Raft？

看：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 配置一致性

## 16. 为什么配置变化也要进入 ShardKV 的组内 Raft？

看：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)

关键词：
- 组内一致视图
- 服务边界一致

## 17. 为什么拉到 shard 数据后还要再写一次本组 Raft？

看：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 组内一致安装

## 18. shard 状态机里 `Pulling / BePulling / GCingForDeletePeerShard` 分别表示什么？

看：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 迁移阶段
- 服务边界控制

## 19. 为什么还要有 `DeleteShards` 这一步？

看：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)

关键词：
- 旧副本清理
- 迁移闭环

## 20. Lab4 最难的点是什么？

看：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)
- [项目面试高频问答（精简版）](interview-qa.md)

关键词：
- 重配置一致性
- 分片迁移状态机

---

# 三、按“最值得背”的实现细节索引

## 1. Lab1 最值得背的点

- Coordinator 的阶段推进
- Worker 超时重派
- `mr-X-Y` 中间文件设计

文档：
- [Lab1：MapReduce 项目介绍与复习](lab1-mapreduce.md)

## 2. Lab2 最值得背的点

- 日志冲突回退
- `commitIndex / lastApplied`
- 快照安装链路

文档：
- [Lab2：Raft 项目介绍与复习](lab2-raft.md)

## 3. Lab3 最值得背的点

- `commitSubs`
- 去重机制
- 快照中包含去重表

文档：
- [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)

## 4. Lab4 最值得背的点

- `ShardCtrler` 的重平衡
- shard 迁移状态机
- 配置变更/迁移/清理都进入组内 Raft

文档：
- [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)

---

# 四、按用途索引

## 简历表达

- [项目简历写法（按 Lab 拆分）](../extra/resume-by-lab.md)
- [最终简历项目条目版](resume-final.md)

## 面试口述

- [项目面试口述稿（按 Lab 拆分）](../extra/interview-by-lab.md)
- [项目主讲稿终稿](../extra/interview-master.md)

## 面试问答

- [项目面试高频问答（精简版）](interview-qa.md)

---

# 五、推荐复习顺序

如果只剩半小时：

1. [最终简历项目条目版](resume-final.md)
2. [项目主讲稿终稿](../extra/interview-master.md)
3. [项目面试高频问答（精简版）](interview-qa.md)

如果还有 1~2 小时：

1. [Lab2：Raft 项目介绍与复习](lab2-raft.md)
2. [Lab3：KV + Raft 项目介绍与复习](lab3-kvraft.md)
3. [Lab4：ShardKV 项目介绍与复习](lab4-shardkv.md)
4. [项目主讲稿终稿](../extra/interview-master.md)
