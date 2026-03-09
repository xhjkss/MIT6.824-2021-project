# Lab1：MapReduce 项目介绍与复习

> 导航：[总目录](../README.md) | [核心入口](README.md) | [扩展入口](../extra/README.md) | 上一篇：无 | [下一篇：Lab2](lab2-raft.md)

## 一句话介绍

这个 Lab 完成的是一个简化版分布式 MapReduce 框架：Coordinator 负责分配任务与失败重试，Worker 负责执行 `Map/Reduce` 并读写中间文件。

## 口述版

这个 Lab 里，核心工作是实现一个带容错能力的 MapReduce 框架。整体上由 Coordinator 和 Worker 两部分组成。Coordinator 维护任务状态，按 Map 阶段、Reduce 阶段依次调度；Worker 通过 RPC 主动拉取任务，执行 `mapf/reducef`，把 Map 输出写成中间文件 `mr-X-Y`，把 Reduce 输出写成最终文件 `mr-out-X`。如果某个 Worker 超时 10 秒未完成任务，Coordinator 会重新派发对应任务。

---

## 解决的问题

- 输入文件如何拆成多个 Map 任务
- Map 输出如何分桶给不同 Reduce 任务
- Worker 宕机或卡死时任务如何重试
- Reduce 如何收集所有 Map 产生的中间结果

---

## 基于当前实现的核心结构

源码位置：`src/mr/task.go`、`src/mr/coordinator.go`、`src/mr/worker.go`

### 1. 任务抽象

```go
// 伪代码化摘录
TaskType = { MAP_TASK, REDUCE_TASK, WAIT_TASK, COMPLETED_TASK }
TaskStatus = { IDLE, IN_PROGRESS, COMPLETED }

Task {
  taskType
  taskNo
  startTime
  taskStatus
  files
  waitTime
}
```

这套抽象很关键：

- `taskType` 决定当前是 Map、Reduce、等待还是退出
- `taskStatus` 决定任务是否空闲、执行中、已完成
- `startTime` 用于超时重发

### 2. Coordinator 状态

```go
Coordinator {
  mu
  tasks     // 当前阶段的任务表
  nReduce
  nMap
  phase     // MAP_PHASE / REDUCE_PHASE / COMPLETED_PHASE
}
```

这里的设计重点是：**Coordinator 不是同时调度 Map 和 Reduce，而是阶段推进**。

---

## 基于当前实现的关键方法

### 1. `GetTask()`：Worker 拉取任务

```go
GetTask():
  if phase == COMPLETED_PHASE:
      return COMPLETED_TASK

  for task in tasks:
      if task is IDLE:
          mark task IN_PROGRESS
          return task
      if task is IN_PROGRESS and timed out > 10s:
          reassign task
          return task

  return WAIT_TASK
```

这个方法体现了整个 Lab1 的核心：

- Worker 主动拉任务，不是 Coordinator 主动推任务
- 任务超时后可重派，保证失败恢复

### 2. `CompleteTask()`：Worker 汇报完成

```go
CompleteTask(taskNo):
  mark task COMPLETED
  if all tasks in current phase completed:
      move to next phase
```

### 3. `DoMapTask()`：执行 Map

```go
DoMapTask(taskNo, filename, nReduce, mapf):
  content = read(filename)
  kva = mapf(filename, content)

  create nReduce temp files
  for kv in kva:
      bucket = ihash(kv.Key) % nReduce
      json.encode(kv) into bucket-file

  rename temp files to mr-taskNo-bucket
```

### 4. `DoReduceTask()`：执行 Reduce

```go
DoReduceTask(taskNo, files, reducef):
  kva = []
  for f in files:
      decode all kv from f
      append to kva

  sort by key
  for each same key group:
      output = reducef(key, values)
      write "key output" to mr-out-taskNo
```

---

## 结构图

```mermaid
flowchart TB
    C[Coordinator] -->|GetTask RPC| W1[Worker 1]
    C -->|GetTask RPC| W2[Worker 2]
    W1 -->|CompleteTask RPC| C
    W2 -->|CompleteTask RPC| C

    W1 --> M1[mr-X-Y 中间文件]
    W2 --> M2[mr-X-Y 中间文件]
    M1 --> R[Reduce Worker]
    M2 --> R
    R --> O[mr-out-X 最终文件]

    classDef center fill:#E8F5E9,stroke:#43A047,color:#1B5E20,stroke-width:2px;
    classDef worker fill:#E3F2FD,stroke:#1E88E5,color:#0D47A1,stroke-width:2px;
    classDef file fill:#FFF3E0,stroke:#FB8C00,color:#E65100,stroke-width:2px;

    class C center;
    class W1,W2,R worker;
    class M1,M2,O file;
```

---

## 精简案例

假设输入文件有两个：

- `fileA.txt`：`cat dog cat`
- `fileB.txt`：`dog fish`

并且：

- `nMap = 2`
- `nReduce = 2`

### Map 阶段

#### Map0 处理 `fileA.txt`

`mapf(fileA, "cat dog cat")` 输出：

```go
[(cat,1), (dog,1), (cat,1)]
```

按 `ihash(key) % 2` 分桶后，假设：

- `cat -> bucket 0`
- `dog -> bucket 1`

得到：

- `mr-0-0`：`(cat,1) (cat,1)`
- `mr-0-1`：`(dog,1)`

#### Map1 处理 `fileB.txt`

输出：

```go
[(dog,1), (fish,1)]
```

假设：

- `fish -> bucket 0`
- `dog -> bucket 1`

得到：

- `mr-1-0`：`(fish,1)`
- `mr-1-1`：`(dog,1)`

### Reduce 阶段

#### Reduce0 读取

- `mr-0-0`
- `mr-1-0`

合并后：

```go
(cat,1) (cat,1) (fish,1)
```

执行 `reducef` 后生成：

- `mr-out-0`
  - `cat 2`
  - `fish 1`

#### Reduce1 读取

- `mr-0-1`
- `mr-1-1`

合并后：

```go
(dog,1) (dog,1)
```

执行 `reducef` 后生成：

- `mr-out-1`
  - `dog 2`

最终结果合并后为：

```txt
cat 2
dog 2
fish 1
```

---

## 简历可讲的实现点

- 实现基于 RPC 的 MapReduce 调度框架，支持 Map/Reduce 两阶段任务流转
- 设计 `TaskType + TaskStatus + phase` 任务状态机，支持阶段推进与并发调度
- 使用超时重派机制处理 Worker 故障，避免任务永久卡住
- 采用 `mr-X-Y` 中间文件命名规范与 JSON 编解码，实现 Map 输出到 Reduce 输入的可靠衔接
- 通过临时文件 + 原子重命名避免输出半成品被读取

---

## 复习时最该记住的点

1. Coordinator 只做三件事：分配、重试、推进阶段
2. Worker 只做三件事：拉任务、执行、汇报
3. Map 负责“生成中间键值对并分桶”，Reduce 负责“按 key 聚合并输出”
4. `mr-X-Y` 的 `X` 是 map task 编号，`Y` 是 reduce 分区编号
