# Raft 实验指导

### 介绍

这是构建容错键值存储系统系列实验的第一个。在这个实验中，你将实现 Raft，一个复制状态机协议。在下一个实验中，你将在 Raft 之上构建键值服务。然后你将把服务"分片"到多个复制状态机上以获得更高的性能。

复制服务通过在多个副本服务器上存储其状态（即数据）的完整副本来实现容错。复制允许服务即使在某些服务器发生故障（崩溃或网络中断或不稳定）时也能继续运行。挑战在于故障可能导致副本持有不同的数据副本。

Raft 将客户端请求组织成一个序列，称为日志，并确保所有副本服务器看到相同的日志。每个副本按日志顺序执行客户端请求，将它们应用到服务状态的本地副本。由于所有活跃的副本看到相同的日志内容，它们都以相同的顺序执行相同的请求，因此继续拥有相同的服务状态。如果服务器故障但后来恢复，Raft 会负责使其日志保持最新。只要至少大多数服务器是活跃的并且可以相互通信，Raft 就会继续运行。如果没有这样的多数，Raft 将不会有进展，但一旦多数可以再次通信，它将从中断的地方继续。

在这个实验中，你将把 Raft 实现为一个带有相关方法的 Go 对象类型，旨在用作更大服务中的模块。一组 Raft 实例通过 RPC 相互通信以维护复制的日志。你的 Raft 接口将支持无限序列的编号命令，也称为日志条目。条目用*索引号*编号。具有给定索引的日志条目最终将被提交。此时，你的 Raft 应该将日志条目发送给更大的服务以供其执行。

你应该遵循[扩展 Raft 论文](http://nil.csail.mit.edu/6.824/2021/papers/raft-extended.pdf)中的设计，特别注意图 2。你将实现论文中的大部分内容，包括保存持久状态并在节点故障然后重启后读取它。你不会实现集群成员变更（第 6 节）。

你可能会发现这个[指南](https://thesquareplanet.com/blog/students-guide-to-raft/)很有用，以及关于并发的[锁定](http://nil.csail.mit.edu/6.824/2021/labs/raft-locking.txt)和[结构](http://nil.csail.mit.edu/6.824/2021/labs/raft-structure.txt)的建议。从更广阔的角度来看，可以看看 Paxos、Chubby、Paxos Made Live、Spanner、Zookeeper、Harp、Viewstamped Replication 和 [Bolosky et al.](http://static.usenix.org/event/nsdi11/tech/full_papers/Bolosky.pdf)（注意：学生指南是几年前写的，特别是第 2D 部分已经发生了变化。在盲目遵循之前，确保你理解为什么特定的实现策略是有意义的！）

我们还提供了一个 [Raft 交互图](http://nil.csail.mit.edu/6.824/2021/notes/raft_diagram.pdf)，可以帮助澄清你的 Raft 代码如何与其上层交互。

这个实验分为四个部分。你必须在相应的截止日期提交每个部分。

### 开始

如果你已经完成了实验 1，你已经有了实验源代码的副本。如果没有，你可以在[实验 1 说明](http://nil.csail.mit.edu/6.824/2021/labs/lab-mr.html)中找到通过 git 获取源代码的说明。

我们为你提供了骨架代码 src/raft/raft.go。我们还提供了一组测试，你应该用它们来驱动你的实现工作，我们也将用它们来评分你提交的实验。测试在 src/raft/test_test.go 中。

要启动和运行，执行以下命令。不要忘记 git pull 来获取最新的软件。

```
$ cd ~/6.824
$ git pull
...
$ cd src/raft
$ go test -race
Test (2A): initial election ...
--- FAIL: TestInitialElection2A (5.04s)
        config.go:326: expected one leader, got none
Test (2A): election after network failure ...
--- FAIL: TestReElection2A (5.03s)
        config.go:326: expected one leader, got none
...
$
```

### 代码

通过向 raft/raft.go 添加代码来实现 Raft。在该文件中，你将找到骨架代码，以及如何发送和接收 RPC 的示例。

你的实现必须支持以下接口，测试器和（最终）你的键值服务器将使用它。你可以在 raft.go 的注释中找到更多详细信息。

```
// 创建新的 Raft 服务器实例：
rf := Make(peers, me, persister, applyCh)

// 开始对新日志条目的协商：
rf.Start(command interface{}) (index, term, isleader)

// 询问 Raft 的当前任期，以及它是否认为自己是领导者
rf.GetState() (term, isLeader)

// 每次新条目提交到日志时，每个 Raft 对等体
// 应该向服务（或测试器）发送 ApplyMsg。
type ApplyMsg
```

服务调用 Make(peers,me,…) 来创建 Raft 对等体。peers 参数是 Raft 对等体（包括这个）的网络标识符数组，用于 RPC。me 参数是该对等体在 peers 数组中的索引。Start(command) 要求 Raft 开始处理将命令附加到复制日志的过程。Start() 应该立即返回，而不等待日志附加完成。服务期望你的实现为每个新提交的日志条目向 Make() 的 applyCh 通道参数发送 ApplyMsg。

raft.go 包含发送 RPC（sendRequestVote()）和处理传入 RPC（RequestVote()）的示例代码。你的 Raft 对等体应该使用 labrpc Go 包（源代码在 src/labrpc）交换 RPC。测试器可以告诉 labrpc 延迟 RPC、重新排序它们并丢弃它们以模拟各种网络故障。虽然你可以临时修改 labrpc，但确保你的 Raft 与原始 labrpc 一起工作，因为这是我们将用来测试和评分你的实验的。你的 Raft 实例必须仅通过 RPC 交互；例如，它们不允许使用共享的 Go 变量或文件进行通信。

后续实验建立在这个实验之上，所以给自己足够的时间编写可靠的代码是很重要的。

### 第 2A 部分：领导者选举

实现 Raft 领导者选举和心跳（没有日志条目的 AppendEntries RPC）。第 2A 部分的目标是选举出单个领导者，如果没有故障，领导者保持领导者地位，如果旧领导者故障或与旧领导者的数据包丢失，新领导者接管。运行 go test -run 2A -race 来测试你的 2A 代码。

+ 你不能直接轻松运行你的 Raft 实现；相反，你应该通过测试器运行它，即 go test -run 2A -race。
+ 遵循论文的图 2。此时你关心发送和接收 RequestVote RPC、与选举相关的服务器规则以及与领导者选举相关的状态。
+ 将图 2 的领导者选举状态添加到 raft.go 中的 Raft 结构。你还需要定义一个结构来保存每个日志条目的信息。
+ 填写 RequestVoteArgs 和 RequestVoteReply 结构。修改 Make() 以创建一个后台 goroutine，当它有一段时间没有收到其他对等体的消息时，通过发送 RequestVote RPC 定期启动领导者选举。这样，对等体将了解谁是领导者（如果已经有领导者），或者自己成为领导者。实现 RequestVote() RPC 处理程序，以便服务器相互投票。
+ 要实现心跳，定义一个 AppendEntries RPC 结构（尽管你可能还不需要所有参数），并让领导者定期发送它们。编写一个 AppendEntries RPC 处理程序方法，重置选举超时，这样当已经选出领导者时，其他服务器不会作为领导者站出来。
+ 确保不同对等体的选举超时不总是同时触发，否则所有对等体只会为自己投票，没有人会成为领导者。
+ 测试器要求领导者每秒发送心跳 RPC 不超过十次。
+ 测试器要求你的 Raft 在旧领导者故障后五秒内选出新领导者（如果大多数对等体仍然可以通信）。但是，请记住，在分票的情况下，领导者选举可能需要多轮（如果数据包丢失或候选者不幸选择相同的随机退避时间，这可能发生）。你必须选择足够短的选举超时（以及心跳间隔），使得即使需要多轮，选举也很可能在不到五秒内完成。
+ 论文的第 5.2 节提到了 150 到 300 毫秒范围内的选举超时。这样的范围只有在领导者发送心跳的频率远高于每 150 毫秒一次时才有意义。因为测试器限制你每秒 10 次心跳，你将不得不使用比论文的 150 到 300 毫秒更大的选举超时，但不要太大，因为那样你可能无法在五秒内选出领导者。
+ 你可能会发现 Go 的 [rand](https://golang.org/pkg/math/rand/) 很有用。
+ 你需要编写定期或在时间延迟后执行操作的代码。最简单的方法是创建一个带有调用 [time.Sleep()](https://golang.org/pkg/time/#Sleep) 的循环的 goroutine；（参见 Make() 为此目的创建的 ticker() goroutine）。不要使用 Go 的 time.Timer 或 time.Ticker，它们很难正确使用。
+ [指导页面](http://nil.csail.mit.edu/6.824/2021/labs/guidance.html)有一些关于如何开发和调试代码的提示。
+ 如果你的代码在通过测试时遇到困难，请再次阅读论文的图 2；领导者选举的完整逻辑分布在图的多个部分。
+ 不要忘记实现 GetState()。
+ 当永久关闭实例时，测试器调用你的 Raft 的 rf.Kill()。你可以使用 rf.killed() 检查是否调用了 Kill()。你可能想在所有循环中执行此操作，以避免死的 Raft 实例打印令人困惑的消息。
+ Go RPC 只发送名称以大写字母开头的结构字段。子结构也必须有大写的字段名称（例如，数组中日志记录的字段）。labgob 包会警告你这一点；不要忽略警告。

确保在提交第 2A 部分之前通过 2A 测试，这样你会看到类似这样的内容：

```
$ go test -run 2A -race
Test (2A): initial election ...
  ... Passed --   4.0  3   32    9170    0
Test (2A): election after network failure ...
  ... Passed --   6.1  3   70   13895    0
PASS
ok      raft    10.187s
$
```

每个"Passed"行包含五个数字；这些是测试花费的时间（秒）、Raft 对等体的数量（通常是 3 或 5）、测试期间发送的 RPC 数量、RPC 消息中的总字节数，以及 Raft 报告已提交的日志条目数量。你的数字将与这里显示的不同。如果你愿意，你可以忽略这些数字，但它们可能帮助你对实现发送的 RPC 数量进行合理性检查。对于所有实验 2、3 和 4，如果所有测试（go test）花费超过 600 秒，或者任何单个测试花费超过 120 秒，评分脚本将使你的解决方案失败。

### 第 2B 部分：日志

实现领导者和跟随者代码以附加新的日志条目，使得 go test -run 2B -race 测试通过。

+ 运行 git pull 获取最新的实验软件。
+ 你的第一个目标应该是通过 TestBasicAgree2B()。首先实现 Start()，然后编写代码通过 AppendEntries RPC 发送和接收新的日志条目，遵循图 2。
+ 你需要实现选举限制（论文第 5.4.1 节）。
+ 在早期的实验 2B 测试中未能达成一致的一种方法是即使领导者还活着也举行重复选举。寻找选举计时器管理中的错误，或在赢得选举后不立即发送心跳。
+ 你的代码可能有重复检查某些事件的循环。不要让这些循环连续执行而不暂停，因为这会使你的实现变慢到足以使测试失败。使用 Go 的[条件变量](https://golang.org/pkg/sync/#Cond)，或在每次循环迭代中插入 time.Sleep(10 * time.Millisecond)。
+ 为了将来的实验，为自己做个好事，编写（或重写）干净清晰的代码。有关想法，请重新访问我们的[指导页面](http://nil.csail.mit.edu/6.824/2021/labs/guidance.html)，其中有关于如何开发和调试代码的提示。
+ 如果你的测试失败，查看 config.go 和 test_test.go 中测试的代码，以更好地理解测试在测试什么。config.go 还说明了测试器如何使用 Raft API。

即将到来的实验的测试如果运行太慢可能会使你的代码失败。你可以使用 time 命令检查你的解决方案使用了多少实时和 CPU 时间。这是典型的输出：

```
$ time go test -run 2B
Test (2B): basic agreement ...
  ... Passed --   1.6  3   18    5158    3
Test (2B): RPC byte count ...
  ... Passed --   3.3  3   50  115122   11
Test (2B): agreement despite follower disconnection ...
  ... Passed --   6.3  3   64   17489    7
Test (2B): no agreement if too many followers disconnect ...
  ... Passed --   4.9  5  116   27838    3
Test (2B): concurrent Start()s ...
  ... Passed --   2.1  3   16    4648    6
Test (2B): rejoin of partitioned leader ...
  ... Passed --   8.1  3  111   26996    4
Test (2B): leader backs up quickly over incorrect follower logs ...
  ... Passed --  28.6  5 1342  953354  102
Test (2B): RPC counts aren't too high ...
  ... Passed --   3.4  3   30    9050   12
PASS
ok      raft    58.142s

real    0m58.475s
user    0m2.477s
sys     0m1.406s
$
```

"ok raft 58.142s"意味着 Go 测量 2B 测试花费的时间是 58.142 秒的实时（挂钟）时间。"user 0m2.477s"意味着代码消耗了 2.477 秒的 CPU 时间，或实际执行指令所花费的时间（而不是等待或睡眠）。如果你的解决方案对 2B 测试使用超过一分钟的实时时间，或超过 5 秒的 CPU 时间，你以后可能会遇到麻烦。寻找睡眠或等待 RPC 超时、运行而不睡眠或等待条件或通道消息的循环，或发送大量 RPC 所花费的时间。

### 第 2C 部分：持久化

如果基于 Raft 的服务器重启，它应该从中断的地方恢复服务。这要求 Raft 保持在重启后存活的持久状态。论文的图 2 提到了哪些状态应该是持久的。

真正的实现会在 Raft 的持久状态每次改变时将其写入磁盘，并在重启后从磁盘读取状态。你的实现不会使用磁盘；相反，它将从 Persister 对象保存和恢复持久状态（参见 persister.go）。调用 Raft.Make() 的人提供一个 Persister，它最初保存 Raft 最近持久化的状态（如果有的话）。Raft 应该从该 Persister 初始化其状态，并且应该在状态改变时使用它来保存其持久状态。使用 Persister 的 ReadRaftState() 和 SaveRaftState() 方法。

通过添加代码来保存和恢复持久状态，完成 raft.go 中的 persist() 和 readPersist() 函数。你需要将状态编码（或"序列化"）为字节数组，以便将其传递给 Persister。使用 labgob 编码器；参见 persist() 和 readPersist() 中的注释。labgob 类似于 Go 的 gob 编码器，但如果你尝试编码具有小写字段名称的结构，它会打印错误消息。

在你的实现改变持久状态的地方插入对 persist() 的调用。一旦你完成了这个，你应该通过剩余的测试。

为了避免内存不足，Raft 必须定期丢弃旧的日志条目，但你**不必**担心这个直到下一个实验。

+ 运行 git pull 获取最新的实验软件。
+ 许多 2C 测试涉及服务器故障和网络丢失 RPC 请求或回复。这些事件是不确定的，你可能会幸运并通过测试，即使你的代码有错误。通常多次运行测试会暴露这些错误。
+ 你可能需要优化，一次回退 nextIndex 超过一个条目。查看[扩展 Raft 论文](http://nil.csail.mit.edu/6.824/2021/papers/raft-extended.pdf)从第 7 页底部和第 8 页顶部开始（用灰线标记）。论文对细节很模糊；你需要填补空白，也许在 6.824 Raft 讲座的帮助下。
+ 虽然 2C 只要求你实现持久化和快速日志回退，但 2C 测试失败可能与你实现的前面部分有关。即使你始终通过 2A 和 2B 测试，你仍然可能有在 2C 测试中暴露的选举或日志错误。

你的代码应该通过所有 2C 测试（如下所示），以及 2A 和 2B 测试。

```
$ go test -run 2C -race
Test (2C): basic persistence ...
  ... Passed --   7.2  3  206   42208    6
Test (2C): more persistence ...
  ... Passed --  23.2  5 1194  198270   16
Test (2C): partitioned leader and one follower crash, leader restarts ...
  ... Passed --   3.2  3   46   10638    4
Test (2C): Figure 8 ...
  ... Passed --  35.1  5 9395 1939183   25
Test (2C): unreliable agreement ...
  ... Passed --   4.2  5  244   85259  246
Test (2C): Figure 8 (unreliable) ...
  ... Passed --  36.3  5 1948 4175577  216
Test (2C): churn ...
  ... Passed --  16.6  5 4402 2220926 1766
Test (2C): unreliable churn ...
  ... Passed --  16.5  5  781  539084  221
PASS
ok      raft    142.357s
$ 
```

在提交之前多次运行测试并检查每次运行都打印 PASS 是一个好主意。

```
$ for i in {0..10}; do go test; done
```

### 第 2D 部分：日志压缩

就你的代码目前的情况而言，重启的服务重放完整的 Raft 日志以恢复其状态。但是，对于长期运行的服务来说，永远记住完整的 Raft 日志是不实际的。相反，你将修改 Raft 以合作节省空间：服务将不时持久存储其当前状态的"快照"，Raft 将丢弃快照之前的日志条目。当服务远远落后于领导者并且必须追赶时，服务首先安装快照，然后重放快照创建点之后的日志条目。[扩展 Raft 论文](http://nil.csail.mit.edu/6.824/2021/papers/raft-extended.pdf)的第 7 节概述了该方案；你将必须设计细节。

你可能会发现参考 [Raft 交互图](http://nil.csail.mit.edu/6.824/2021/notes/raft_diagram.pdf)有助于理解复制服务和 Raft 如何通信。

为了支持快照，我们需要服务和 Raft 库之间的接口。Raft 论文没有指定这个接口，几种设计是可能的。为了允许简单的实现，我们决定了服务和 Raft 之间的以下接口：

+ Snapshot(index int, snapshot []byte)
+ CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool

服务调用 Snapshot() 将其状态的快照传达给 Raft。快照包括直到并包括索引的所有信息。这意味着相应的 Raft 对等体不再需要通过（并包括）索引的日志。你的 Raft 实现应该尽可能多地修剪其日志。你必须修改你的 Raft 代码以在仅存储日志尾部时运行。

如扩展 Raft 论文中所讨论的，Raft 领导者有时必须告诉滞后的 Raft 对等体通过安装快照来更新其状态。当这种情况出现时，你需要实现 InstallSnapshot RPC 发送者和处理程序来安装快照。这与 AppendEntries 形成对比，后者发送然后由服务逐一应用的日志条目。

注意 InstallSnapshot RPC 是在 Raft 对等体*之间*发送的，而提供的骨架函数 Snapshot/CondInstallSnapshot 是由服务用来与 Raft 通信的。

当跟随者接收并处理 InstallSnapshot RPC 时，它必须使用 Raft 将包含的快照交给服务。InstallSnapshot 处理程序可以使用 applyCh 将快照发送给服务，通过将快照放入 ApplyMsg。服务从 applyCh 读取，并使用快照调用 CondInstallSnapshot 来告诉 Raft 服务正在切换到传入的快照状态，并且 Raft 应该同时更新其日志。（参见 config.go 中的 applierSnap() 以了解测试器服务如何执行此操作）

如果快照是旧快照（即，如果 Raft 在快照的 lastIncludedTerm/lastIncludedIndex 之后处理了条目），CondInstallSnapshot 应该拒绝安装快照。这是因为 Raft 可能在处理 InstallSnapshot RPC 之后以及服务调用 CondInstallSnapshot 之前处理其他 RPC 并在 applyCh 上发送消息。Raft 回到较旧的快照是不可以的，所以必须拒绝较旧的快照。当你的实现拒绝快照时，CondInstallSnapshot 应该只返回 false，这样服务就知道它不应该切换到快照。

如果快照是最近的，那么 Raft 应该修剪其日志，持久化新状态，返回 true，服务应该在处理 applyCh 上的下一条消息之前切换到快照。

CondInstallSnapshot 是更新 Raft 和服务状态的一种方式；服务和 raft 之间的其他接口也是可能的。这种特殊的设计允许你的实现在一个地方检查是否必须安装快照，并原子地将服务和 Raft 都切换到快照。你可以自由地以 CondInstallSnapShot 总是可以返回 true 的方式实现 Raft；如果你的实现通过测试，你将获得满分。

修改你的 Raft 代码以支持快照：实现 Snapshot、CondInstallSnapshot 和 InstallSnapshot RPC，以及对 Raft 的更改以支持这些（例如，继续使用修剪的日志运行）。当它通过 2D 测试和所有实验 2 测试时，你的解决方案就完成了。（注意实验 3 将比实验 2 更彻底地测试快照，因为实验 3 有一个真正的服务来压力测试 Raft 的快照。）

+ 在单个 InstallSnapshot RPC 中发送整个快照。不要实现图 13 的用于分割快照的偏移机制。
+ Raft 必须以允许 Go 垃圾收集器释放和重用内存的方式丢弃旧的日志条目；这要求没有对丢弃的日志条目的可达引用（指针）。
+ Raft 日志不能再使用日志条目的位置或日志的长度来确定日志条目索引；你需要使用独立于日志位置的索引方案。
+ 即使日志被修剪，你的实现仍然需要在 AppendEntries RPC 中正确发送新条目之前的条目的任期和索引；这可能需要保存和引用最新快照的 lastIncludedTerm/lastIncludedIndex（考虑这是否应该持久化）。
+ Raft 必须使用 SaveStateAndSnapshot() 在持久化器对象中存储每个快照。
+ 完整的实验 2 测试集（2A+2B+2C+2D）消耗的合理时间是 8 分钟的实时时间和一分半钟的 CPU 时间。