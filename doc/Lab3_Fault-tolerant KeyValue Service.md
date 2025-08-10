# 容错键值服务

### 介绍

在这个实验中，你将使用 [lab 2](http://nil.csail.mit.edu/6.824/2021/labs/lab-raft.html) 中的 Raft 库构建一个容错的键值存储服务。你的键值服务将是一个复制状态机，由多个使用 Raft 进行复制的键值服务器组成。只要大多数服务器存活并能够通信，你的键值服务就应该能够继续处理客户端请求，即使面临其他故障或网络分区。完成 Lab3 后，你将实现 [Raft 交互图](http://nil.csail.mit.edu/6.824/2021/notes/raft_diagram.pdf) 中显示的所有部分（Clerk、Service 和 Raft）。

该服务支持三种操作：Put(key, value)、Append(key, arg) 和 Get(key)。它维护一个简单的键值对数据库。键和值都是字符串。Put() 替换数据库中特定键的值，Append(key, arg) 将 arg 追加到键的值后面，Get() 获取键的当前值。对不存在键的 Get 操作应返回空字符串。对不存在键的 Append 操作应该像 Put 一样工作。每个客户端通过一个具有 Put/Append/Get 方法的 Clerk 与服务通信。Clerk 管理与服务器的 RPC 交互。

你的服务必须为应用程序调用 Clerk 的 Get/Put/Append 方法提供强一致性。以下是我们对强一致性的定义。如果逐个调用，Get/Put/Append 方法应该表现得就像系统只有一个状态副本，每次调用都应该观察到前面调用序列对状态的修改。对于并发调用，返回值和最终状态必须与操作按某种顺序逐个执行的结果相同。如果调用在时间上重叠，则称为并发调用，例如客户端 X 调用 Clerk.Put()，然后客户端 Y 调用 Clerk.Append()，然后客户端 X 的调用返回。此外，一个调用必须观察到在该调用开始之前已完成的所有调用的效果（所以我们在技术上要求线性化）。

强一致性对应用程序很方便，因为它意味着非正式地说，所有客户端看到相同的状态，并且都看到最新的状态。为单个服务器提供强一致性相对容易。如果服务是复制的，这就更困难了，因为所有服务器必须为并发请求选择相同的执行顺序，并且必须避免使用不是最新状态回复客户端。

这个实验有两个部分。在 A 部分，你将实现服务而不用担心 Raft 日志可能无限增长。在 B 部分，你将实现快照（论文第 7 节），这将允许 Raft 丢弃旧的日志条目。请在相应的截止日期前提交每个部分。

你应该重读 [扩展 Raft 论文](http://nil.csail.mit.edu/6.824/2021/papers/raft-extended.pdf)，特别是第 7 节和第 8 节。为了获得更广泛的视角，请查看 Chubby、Paxos Made Live、Spanner、Zookeeper、Harp、Viewstamped Replication 和 [Bolosky et al.](http://static.usenix.org/event/nsdi11/tech/full_papers/Bolosky.pdf)

请尽早开始。

### 开始

我们在 src/kvraft 中为你提供了骨架代码和测试。你需要修改 kvraft/client.go、kvraft/server.go，可能还有 kvraft/common.go。

要启动并运行，执行以下命令。不要忘记 git pull 来获取最新软件。

```
$ cd ~/6.824
$ git pull
...
$ cd src/kvraft
$ go test -race
...
$
```

### A 部分：无快照的键值服务

你的每个键值服务器（"kvservers"）都将有一个关联的 Raft 对等体。Clerk 向其关联的 Raft 是领导者的 kvserver 发送 Put()、Append() 和 Get() RPC。kvserver 代码将 Put/Append/Get 操作提交给 Raft，使得 Raft 日志保存 Put/Append/Get 操作序列。所有 kvserver 按顺序执行来自 Raft 日志的操作，将操作应用到它们的键值数据库；目的是让服务器维护键值数据库的相同副本。

Clerk 有时不知道哪个 kvserver 是 Raft 领导者。如果 Clerk 向错误的 kvserver 发送 RPC，或者无法到达 kvserver，Clerk 应该通过向不同的 kvserver 发送来重试。如果键值服务将操作提交到其 Raft 日志（因此将操作应用到键值状态机），领导者通过响应其 RPC 向 Clerk 报告结果。如果操作未能提交（例如，如果领导者被替换），服务器报告错误，Clerk 用不同的服务器重试。

你的 kvserver 不应该直接通信；它们应该只通过 Raft 相互交互。

你的第一个任务是实现一个在没有丢失消息和没有失败服务器时工作的解决方案。

你需要在 client.go 中的 Clerk Put/Append/Get 方法中添加 RPC 发送代码，并在 server.go 中实现 PutAppend() 和 Get() RPC 处理程序。这些处理程序应该使用 Start() 在 Raft 日志中输入一个 Op；你应该在 server.go 中填写 Op 结构定义，使其描述 Put/Append/Get 操作。每个服务器应该在 Raft 提交 Op 命令时执行它们，即当它们出现在 applyCh 上时。RPC 处理程序应该注意到 Raft 何时提交其 Op，然后回复 RPC。

当你**可靠地**通过测试套件中的第一个测试："One client"时，你就完成了这个任务。

+ 调用 Start() 后，你的 kvserver 需要等待 Raft 完成协议。已达成一致的命令到达 applyCh。你的代码需要在 PutAppend() 和 Get() 处理程序使用 Start() 向 Raft 日志提交命令时继续读取 applyCh。注意 kvserver 和其 Raft 库之间的死锁。
+ 你可以向 Raft ApplyMsg 添加字段，并向 Raft RPC（如 AppendEntries）添加字段，但对于大多数实现来说这不是必需的。
+ 如果 kvserver 不是大多数的一部分，它不应该完成 Get() RPC（这样它就不会提供过时数据）。一个简单的解决方案是将每个 Get()（以及每个 Put() 和 Append()）都输入 Raft 日志。你不必实现第 8 节中描述的只读操作优化。
+ 最好从一开始就添加锁定，因为避免死锁的需要有时会影响整体代码设计。使用 go test -race 检查你的代码是否无竞争。

现在你应该修改你的解决方案以在面临网络和服务器故障时继续工作。你将面临的一个问题是 Clerk 可能必须多次发送 RPC，直到找到一个积极回复的 kvserver。如果领导者在将条目提交到 Raft 日志后立即失败，Clerk 可能不会收到回复，因此可能会向另一个领导者重新发送请求。每次调用 Clerk.Put() 或 Clerk.Append() 应该只执行一次，所以你必须确保重新发送不会导致服务器执行请求两次。

添加代码来处理故障，并处理重复的 Clerk 请求，包括 Clerk 在一个任期内向 kvserver 领导者发送请求、等待回复超时、然后在另一个任期内向新领导者重新发送请求的情况。请求应该只执行一次。你的代码应该通过 go test -run 3A -race 测试。

+ 你的解决方案需要处理已为 Clerk 的 RPC 调用 Start() 但在请求提交到日志之前失去领导权的领导者。在这种情况下，你应该安排 Clerk 向其他服务器重新发送请求，直到找到新领导者。一种方法是让服务器检测它已失去领导权，通过注意到在 Start() 返回的索引处出现了不同的请求，或者 Raft 的任期已更改。如果前领导者被单独分区，它不会知道新领导者；但同一分区中的任何客户端也无法与新领导者通信，所以在这种情况下，服务器和客户端无限期等待直到分区愈合是可以的。
+ 你可能必须修改你的 Clerk 以记住哪个服务器在上次 RPC 中成为领导者，并首先向该服务器发送下一个 RPC。这将避免在每个 RPC 上浪费时间搜索领导者，这可能帮助你足够快地通过一些测试。
+ 你需要唯一标识客户端操作，以确保键值服务只执行每个操作一次。
+ 你的重复检测方案应该快速释放服务器内存，例如通过让每个 RPC 暗示客户端已看到其前一个 RPC 的回复。假设客户端一次只会对 Clerk 进行一次调用是可以的。

你的代码现在应该通过 Lab 3A 测试，如下所示：

```
$ go test -run 3A -race
Test: one client (3A) ...
  ... Passed --  15.5  5  4576  903
Test: ops complete fast enough (3A) ...
  ... Passed --  15.7  3  3022    0
Test: many clients (3A) ...
  ... Passed --  15.9  5  5884 1160
Test: unreliable net, many clients (3A) ...
  ... Passed --  19.2  5  3083  441
Test: concurrent append to same key, unreliable (3A) ...
  ... Passed --   2.5  3   218   52
Test: progress in majority (3A) ...
  ... Passed --   1.7  5   103    2
Test: no progress in minority (3A) ...
  ... Passed --   1.0  5   102    3
Test: completion after heal (3A) ...
  ... Passed --   1.2  5    70    3
Test: partitions, one client (3A) ...
  ... Passed --  23.8  5  4501  765
Test: partitions, many clients (3A) ...
  ... Passed --  23.5  5  5692  974
Test: restarts, one client (3A) ...
  ... Passed --  22.2  5  4721  908
Test: restarts, many clients (3A) ...
  ... Passed --  22.5  5  5490 1033
Test: unreliable net, restarts, many clients (3A) ...
  ... Passed --  26.5  5  3532  474
Test: restarts, partitions, many clients (3A) ...
  ... Passed --  29.7  5  6122 1060
Test: unreliable net, restarts, partitions, many clients (3A) ...
  ... Passed --  32.9  5  2967  317
Test: unreliable net, restarts, partitions, random keys, many clients (3A) ...
  ... Passed --  35.0  7  8249  746
PASS
ok  	6.824/kvraft	290.184s
```

每个 Passed 后面的数字是实际时间（秒）、对等体数量、发送的 RPC 数量（包括客户端 RPC）和执行的键值操作数量（Clerk Get/Put/Append 调用）。

### B 部分：带快照的键值服务

按照你的代码目前的情况，重启的服务器重放完整的 Raft 日志以恢复其状态。然而，对于长期运行的服务器来说，永远记住完整的 Raft 日志是不实际的。相反，你将修改 kvserver 与 Raft 合作，使用 lab 2D 中 Raft 的 Snapshot() 和 CondInstallSnapshot 来节省空间。

测试器将 maxraftstate 传递给你的 StartKVServer()。maxraftstate 表示你的持久 Raft 状态的最大允许大小（字节）（包括日志，但不包括快照）。你应该将 maxraftstate 与 persister.RaftStateSize() 进行比较。每当你的键值服务器检测到 Raft 状态大小接近此阈值时，它应该使用 Snapshot 保存快照，Snapshot 反过来使用 persister.SaveRaftState()。如果 maxraftstate 是 -1，你不必快照。maxraftstate 适用于你的 Raft 传递给 persister.SaveRaftState() 的 GOB 编码字节。

修改你的 kvserver，使其检测持久化 Raft 状态何时变得太大，然后将快照交给 Raft。当 kvserver 服务器重启时，它应该从 persister 读取快照并从快照恢复其状态。

+ 考虑 kvserver 何时应该快照其状态以及快照中应该包含什么。Raft 使用 SaveStateAndSnapshot() 将每个快照与相应的 Raft 状态一起存储在 persister 对象中。你可以使用 ReadSnapshot() 读取最新存储的快照。
+ 你的 kvserver 必须能够检测跨检查点日志中的重复操作，所以你用于检测它们的任何状态都必须包含在快照中。
+ 将存储在快照中的结构的所有字段大写。
+ 你的 Raft 库中可能有这个实验暴露的错误。如果你对 Raft 实现进行更改，请确保它继续通过所有 Lab 2 测试。
+ Lab 3 测试的合理时间是 400 秒实际时间和 700 秒 CPU 时间。此外，go test -run TestSnapshotSize 应该花费少于 20 秒的实际时间。

你的代码应该通过 3B 测试（如这里的示例）以及 3A 测试（你的 Raft 必须继续通过 Lab 2 测试）。

```
$ go test -run 3B -race
Test: InstallSnapshot RPC (3B) ...
  ... Passed --   4.0  3   289   63
Test: snapshot size is reasonable (3B) ...
  ... Passed --   2.6  3  2418  800
Test: ops complete fast enough (3B) ...
  ... Passed --   3.2  3  3025    0
Test: restarts, snapshots, one client (3B) ...
  ... Passed --  21.9  5 29266 5820
Test: restarts, snapshots, many clients (3B) ...
  ... Passed --  21.5  5 33115 6420
Test: unreliable net, snapshots, many clients (3B) ...
  ... Passed --  17.4  5  3233  482
Test: unreliable net, restarts, snapshots, many clients (3B) ...
  ... Passed --  22.7  5  3337  471
Test: unreliable net, restarts, partitions, snapshots, many clients (3B) ...
  ... Passed --  30.4  5  2725  274
Test: unreliable net, restarts, partitions, snapshots, random keys, many clients (3B) ...
  ... Passed --  37.7  7  8378  681
PASS
ok  	6.824/kvraft	161.538s
```