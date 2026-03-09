# Lab2：Raft 项目介绍与复习

> 导航：[总目录](../README.md) | [核心入口](README.md) | [扩展入口](../extra/README.md) | [上一篇：Lab1](lab1-mapreduce.md) | [下一篇：Lab3](lab3-kvraft.md)

## 一句话介绍

这个 Lab 完成的是一个可用于上层服务的 Raft 共识模块，核心能力包括：领导者选举、日志复制、持久化恢复、快照压缩。

## 口述版

这个 Lab 里，核心工作是实现 Raft 复制状态机协议。整体结构上，每个节点维护任期、投票信息、日志、提交位置以及 Leader 专属的复制进度。2A 完成领导者选举和心跳；2B 完成日志复制与提交；2C 完成持久化恢复；2D 完成快照和日志压缩。当前实现里还额外做了较完整的冲突回退、日志索引与切片索引转换，以及 `applyCh` 驱动的状态机应用流程。

---

## 解决的问题

- 集群如何在故障情况下选出唯一 Leader
- Leader 如何把日志复制到多数节点
- 日志何时算提交，何时能交给上层状态机执行
- 节点重启后如何恢复任期、投票、日志与快照状态
- 日志过长时如何通过快照进行压缩

---

## 基于当前实现的核心结构

源码位置：`src/raft/raft.go`

### 1. 节点状态

```go
Raft {
  currentTerm
  votedFor
  log
  lastIncludedIndex
  lastIncludedTerm

  state           // Follower / Candidate / Leader
  commitIndex
  lastApplied

  nextIndex       // leader only
  matchIndex      // leader only

  applyCh
  logCommitEventCh
  startCommandCh
}
```

这份实现比较完整地映射了论文 Figure 2：

- `currentTerm/votedFor/log` 是持久状态
- `commitIndex/lastApplied` 驱动状态机应用
- `nextIndex/matchIndex` 负责 Leader 端复制推进

### 2. `ApplyMsg`

```go
ApplyMsg {
  CommandValid
  Command
  CommandIndex

  SnapshotValid
  Snapshot
  SnapshotTerm
  SnapshotIndex
}
```

这个结构是 Raft 和上层服务之间的桥。上层 KV/ShardKV 都通过它接收已提交日志或快照。

---

## 基于当前实现的关键方法

### 1. `startElection()`：发起选举

```go
startElection():
  state = Candidate
  currentTerm++
  votedFor = me
  persist()

  send RequestVote RPC to all peers
  if votes > majority:
      startLeader()
```

关键点：

- 先自增任期，再给自己投票
- 选举结果基于多数票
- 如果收到更高任期回复，会退回 Follower

### 2. `RequestVote()`：投票判定

```go
RequestVote(args):
  if args.Term < currentTerm:
      reject

  if args.Term > currentTerm:
      becomeFollower(args.Term)

  if not voted yet and candidate log is at least as new:
      grant vote
      persist()
```

关键点：

- 不只看任期，还要比较候选人的日志新旧
- “日志至少一样新”是 Raft 安全性的核心之一

### 3. `Start()`：接收上层新命令

```go
Start(command):
  if state != Leader:
      return not leader

  append command to log
  persist()
  notify heartbeat goroutine to replicate immediately
```

当前实现用 `startCommandCh` 触发快速复制，避免只靠固定心跳周期。

### 4. `AppendEntries()`：日志复制与心跳

```go
AppendEntries(args):
  if args.Term < currentTerm:
      reject

  if args.Term >= currentTerm:
      becomeFollower if needed
      reset election timeout

  if prev log not match:
      return conflict info

  append / overwrite entries
  update commitIndex from leader
```

当前实现支持：

- 心跳与日志复制复用同一个 RPC
- 冲突任期/冲突索引返回，便于 Leader 快速回退

### 5. `updateCommitIndex()`：Leader 推进提交位置

```go
updateCommitIndex():
  for each possible log index i:
      if log[i].term == currentTerm and replicated on majority:
          commitIndex = i
```

关键点：**只提交当前任期的日志**。

### 6. `logCommitEventLoop()`：交给上层状态机执行

```go
while alive:
  if commitIndex > lastApplied:
      entries = log[lastApplied+1 : commitIndex]
      lastApplied = commitIndex
      for entry in entries:
          applyCh <- ApplyMsg{CommandValid:true, ...}
```

这一步把“日志已提交”变成“上层可以执行命令”。

### 7. `persist()/readPersist()`：持久化恢复

```go
persist():
  encode currentTerm, votedFor, log,
         lastIncludedIndex, lastIncludedTerm
  save to Persister

readPersist():
  decode saved state
  recover commitIndex / lastApplied to snapshot boundary
```

### 8. `Snapshot()/InstallSnapshot()/CondInstallSnapshot()`：快照链路

```go
Snapshot(index, snapshot):
  trim log before index
  update lastIncludedIndex/Term
  save state + snapshot

InstallSnapshot(args):
  if newer snapshot:
      send snapshot as ApplyMsg to service

CondInstallSnapshot(...):
  if snapshot not stale:
      trim log
      install snapshot
```

---

## 结构图

```mermaid
flowchart TB
    C1[Client Command] --> L[Leader]
    L -->|AppendEntries| F1[Follower 1]
    L -->|AppendEntries| F2[Follower 2]
    F1 -->|Ack| L
    F2 -->|Ack| L
    L -->|commitIndex推进| A[applyCh]
    A --> S[State Machine]

    classDef leader fill:#E3F2FD,stroke:#1E88E5,color:#0D47A1,stroke-width:2px;
    classDef follower fill:#E8F5E9,stroke:#43A047,color:#1B5E20,stroke-width:2px;
    classDef service fill:#FFF3E0,stroke:#FB8C00,color:#E65100,stroke-width:2px;

    class L leader;
    class F1,F2 follower;
    class A,S service;
```

---

## 精简案例

假设有 3 个节点：`S0、S1、S2`。

### 场景 1：选主

- 初始都为 Follower
- 一段时间没收到心跳后，`S0` 超时
- `S0` 执行：`currentTerm = 1`，给自己投票，并向 `S1、S2` 发 `RequestVote`
- `S1、S2` 发现 `S0` 任期更新且日志不落后，于是投票
- `S0` 获得 2/3 多数票，成为 Leader

### 场景 2：复制一条日志

上层调用：

```go
S0.Start(Put(x,1))
```

处理过程：

1. `S0` 把 `Put(x,1)` 追加到本地日志 index=1
2. `S0` 向 `S1/S2` 发 `AppendEntries`
3. `S1/S2` 校验前缀匹配后追加这条日志
4. `S1/S2` 回复成功
5. `S0` 发现该日志已复制到多数节点，推进 `commitIndex=1`
6. `S0` 和其他节点依次把 index=1 通过 `applyCh` 交给上层状态机执行

### 场景 3：快照

假设日志已经执行到 index=100，状态机决定做快照：

- 服务层调用 `Snapshot(100, snapshotBytes)`
- Raft 截掉 100 之前的旧日志，保留 `lastIncludedIndex=100`
- 如果某个 follower 只同步到 index=20，Leader 不再从 21 一条条补日志，而是直接发 `InstallSnapshot`

---

## 简历可讲的实现点

- 独立实现 Raft 共识模块，覆盖 Leader 选举、日志复制、持久化恢复与快照压缩
- 设计 `commitIndex + lastApplied + applyCh` 提交流程，将已提交日志安全交付上层状态机
- 实现基于 `ConflictTerm/ConflictIndex` 的日志冲突快速回退，提高落后副本追赶效率
- 支持 `Snapshot / InstallSnapshot / CondInstallSnapshot` 全链路快照机制，解决日志无限增长问题
- 通过事件循环拆分选举、复制、提交三类后台流程，降低并发逻辑复杂度

---

## 复习时最该记住的点

1. 2A 解决“谁是 Leader”
2. 2B 解决“Leader 如何复制并提交日志”
3. 2C 解决“节点重启后如何恢复”
4. 2D 解决“日志过长如何压缩”
5. `commitIndex` 表示已提交，`lastApplied` 表示已真正交给上层执行
