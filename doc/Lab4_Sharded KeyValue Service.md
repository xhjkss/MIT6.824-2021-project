# 分片键值存储系统

### 简介

你可以选择基于自己的想法完成一个[期末项目](http://nil.csail.mit.edu/6.824/2021/project.html)，或者完成本次实验。

在本次实验中，你将构建一个键/值存储系统，该系统将键“分片”或分区到一组副本组中。分片是键/值对的子集；例如，所有以“a”开头的键可能是一个分片，所有以“b”开头的键是另一个分片，依此类推。分片的原因是为了提高性能。每个副本组只处理少数分片的 Put 和 Get 操作，并且这些组并行操作；因此，总系统吞吐量（单位时间内的 Put 和 Get 操作）与组的数量成比例增加。

你的分片键/值存储将有两个主要组件。首先，是一组副本组。每个副本组负责分片的一个子集。一个副本由少数服务器组成，这些服务器使用 Raft 复制该组的分片。第二个组件是“分片控制器”。分片控制器决定哪个副本组应该服务每个分片；这些信息称为配置。配置会随时间变化。客户端咨询分片控制器以查找键的副本组，副本组咨询控制器以了解要服务哪些分片。整个系统只有一个分片控制器，它使用 Raft 作为容错服务实现。

分片存储系统必须能够在副本组之间移动分片。一个原因是某些组可能比其他组负载更重，因此需要移动分片以平衡负载。另一个原因是副本组可能会加入和离开系统：可以添加新的副本组以增加容量，或者可以将现有副本组下线进行维修或退役。

本次实验的主要挑战将是处理重新配置——分片到组的分配变化。在一个副本组内，所有组成员必须就重新配置相对于客户端 Put/Append/Get 请求何时发生达成一致。例如，一个 Put 可能在大致与重新配置同时到达，该重新配置导致副本组停止负责持有 Put 键的分片。组中的所有副本必须就 Put 是在重新配置之前还是之后发生达成一致。如果是在之前，Put 应该生效，并且分片的新所有者将看到其效果；如果是在之后，Put 将不会生效，并且客户端必须在新的所有者处重试。建议的方法是让每个副本组使用 Raft 记录不仅是 Put、Append 和 Get 的序列，而且是重新配置的序列。你需要确保在任何时候最多只有一个副本组为每个分片提供请求。

重新配置还需要副本组之间的交互。例如，在配置 10 中，组 G1 可能负责分片 S1。在配置 11 中，组 G2 可能负责分片 S1。在从 10 到 11 的重新配置期间，G1 和 G2 必须使用 RPC 将分片 S1 的内容（键/值对）从 G1 移动到 G2。

只有 RPC 才能用于客户端和服务器之间的交互。例如，不允许你的服务器的不同实例共享 Go 变量或文件。

本次实验使用“配置”来指代分片到副本组的分配。这与 Raft 集群成员资格更改不同。你不需要实现 Raft 集群成员资格更改。

本次实验的总体架构（一个配置服务和一组副本组）遵循 Flat Datacenter Storage、BigTable、Spanner、FAWN、Apache HBase、Rosebud、Spinnaker 和许多其他系统的相同通用模式。然而，这些系统在许多细节上与本次实验不同，并且通常也更复杂和更强大。例如，本次实验不演化每个 Raft 组中的对等集；其数据和查询模型非常简单；并且分片移交速度慢，不允许并发客户端访问。

你的 Lab 4 分片服务器、Lab 4 分片控制器和 Lab 3 kvraft 都必须使用相同的 Raft 实现。我们将重新运行 Lab 2 和 Lab 3 的测试作为 Lab 4 评分的一部分，并且你在旧测试中的分数将计入你的 Lab 4 总分。**这些测试在你的 Lab 4 总分中占 10 分。**

### 入门

执行 `git pull` 以获取最新的实验软件。

我们为你提供了 `src/shardctrler` 和 `src/shardkv` 中的骨架代码和测试。

要启动并运行，请执行以下命令：

```
$ cd ~/6.824
$ git pull
...
$ cd src/shardctrler
$ go test
--- FAIL: TestBasic (0.00s)
        test_test.go:11: wanted 1 groups, got 0
FAIL
exit status 1
FAIL    shardctrler     0.008s
$
```

完成后，你的实现应该通过 `src/shardctrler` 目录中的所有测试，以及 `src/shardkv` 中的所有测试。

### A 部分：分片控制器（30 分）([简单](http://nil.csail.mit.edu/6.824/2021/labs/guidance.html))

首先，你将在 `shardctrler/server.go` 和 `client.go` 中实现分片控制器。完成后，你应该通过 `shardctrler` 目录中的所有测试：

```
$ cd ~/6.824/src/shardctrler
$ go test -race
Test: Basic leave/join ...
  ... Passed
Test: Historical queries ...
  ... Passed
Test: Move ...
  ... Passed
Test: Concurrent leave/join ...
  ... Passed
Test: Minimal transfers after joins ...
  ... Passed
Test: Minimal transfers after leaves ...
  ... Passed
Test: Multi-group join/leave ...
  ... Passed
Test: Concurrent multi leave/join ...
  ... Passed
Test: Minimal transfers after multijoins ...
  ... Passed
Test: Minimal transfers after multileaves ...
  ... Passed
Test: Check Same config on servers ...
  ... Passed
PASS
ok  	6.824/shardctrler	5.863s
$
```

分片控制器管理一系列带编号的配置。每个配置描述一组副本组以及分片到副本组的分配。每当此分配需要更改时，分片控制器都会创建一个包含新分配的新配置。键/值客户端和服务器在想要知道当前（或过去的）配置时联系分片控制器。

你的实现必须支持 `shardctrler/common.go` 中描述的 RPC 接口，该接口由 `Join`、`Leave`、`Move` 和 `Query` RPC 组成。这些 RPC 旨在允许管理员（和测试）控制分片控制器：添加新的副本组、删除副本组以及在副本组之间移动分片。

`Join` RPC 由管理员用于添加新的副本组。它的参数是从唯一的非零副本组标识符 (GID) 到服务器名称列表的映射集。分片控制器应该通过创建一个包含新副本组的新配置来响应。新配置应该尽可能均匀地将分片分配给所有组，并且应该移动尽可能少的分片以实现该目标。分片控制器应该允许重用 GID，如果它不是当前配置的一部分（即，允许 GID 加入，然后离开，然后再次加入）。

`Leave` RPC 的参数是以前加入的组的 GID 列表。分片控制器应该创建一个不包含这些组的新配置，并将这些组的分片分配给剩余的组。新配置应该尽可能均匀地将分片分配给组，并且应该移动尽可能少的分片以实现该目标。

`Move` RPC 的参数是分片号和 GID。分片控制器应该创建一个新配置，其中分片分配给该组。`Move` 的目的是允许我们测试你的软件。在 `Move` 之后进行 `Join` 或 `Leave` 可能会撤销 `Move`，因为 `Join` 和 `Leave` 会重新平衡。

`Query` RPC 的参数是配置号。分片控制器回复具有该编号的配置。如果编号为 -1 或大于已知最大配置编号，分片控制器应该回复最新配置。`Query(-1)` 的结果应该反映分片控制器在收到 `Query(-1)` RPC 之前完成处理的每个 `Join`、`Leave` 或 `Move` RPC。

第一个配置应该编号为零。它不应该包含任何组，并且所有分片都应该分配给 GID 零（一个无效的 GID）。下一个配置（响应 `Join` RPC 创建）应该编号为 1，依此类推。分片通常会比组多得多（即，每个组将服务多个分片），以便负载可以以相当精细的粒度进行转移。

你的任务是在 `shardctrler/` 目录中的 `client.go` 和 `server.go` 中实现上面指定的接口。你的分片控制器必须是容错的，使用你的 Lab 2/3 的 Raft 库。请注意，在对 Lab 4 进行评分时，我们将重新运行 Lab 2 和 Lab 3 的测试，因此请确保你没有在 Raft 实现中引入错误。当你通过 `shardctrler/` 中的所有测试时，你就完成了此任务。

- 从你的 kvraft 服务器的精简副本开始。
- 你应该为分片控制器的 RPC 实现重复客户端请求检测。分片控制器测试不测试这一点，但 shardkv 测试稍后将在不可靠的网络上使用你的分片控制器；如果你的分片控制器不筛选重复的 RPC，你可能难以通过 shardkv 测试。
- 你的状态机中执行分片重新平衡的代码需要是确定性的。在 Go 中，map 迭代顺序是[不确定性的](https://blog.golang.org/maps#TOC_7.)。
- Go map 是引用。如果你将一个 map 类型的变量赋值给另一个，则两个变量都引用同一个 map。因此，如果你想基于前一个 `Config` 创建一个新的 `Config`，你需要创建一个新的 map 对象（使用 `make()`）并单独复制键和值。
- Go 竞争检测器（`go test -race`）可能会帮助你发现错误。

### B 部分：分片键/值服务器（60 分）([困难](http://nil.csail.mit.edu/6.824/2021/labs/guidance.html))

执行 `git pull` 以获取最新的实验软件。

现在你将构建 shardkv，一个分片容错键/值存储系统。你将修改 `shardkv/client.go`、`shardkv/common.go` 和 `shardkv/server.go`。

每个 shardkv 服务器都作为副本组的一部分运行。每个副本组为部分键空间分片提供 `Get`、`Put` 和 `Append` 操作。使用 `client.go` 中的 `key2shard()` 来查找键属于哪个分片。多个副本组协作以服务完整的分片集。`shardctrler` 服务的一个实例将分片分配给副本组；当此分配发生变化时，副本组必须相互移交分片，同时确保客户端不会看到不一致的响应。

你的存储系统必须为使用其客户端接口的应用程序提供线性化接口。也就是说，应用程序对 `shardkv/client.go` 中的 `Clerk.Get()`、`Clerk.Put()` 和 `Clerk.Append()` 方法的已完成调用必须看起来以相同的顺序影响所有副本。`Clerk.Get()` 应该看到最近对同一键的 `Put`/`Append` 写入的值。即使 `Get` 和 `Put` 在配置更改的同时到达，这也必须是正确的。

你的每个分片只需要在分片的 Raft 副本组中的大多数服务器都处于活动状态并可以相互通信，并且可以与大多数 `shardctrler` 服务器通信时才能取得进展。即使某些副本组中的少数服务器死亡、暂时不可用或速度慢，你的实现也必须能够运行（服务请求并能够根据需要重新配置）。

shardkv 服务器只属于一个副本组。给定副本组中的服务器集永远不会改变。

我们为你提供了 `client.go` 代码，该代码将每个 RPC 发送到负责 RPC 键的副本组。如果副本组表示它不负责该键，它会重试；在这种情况下，客户端代码会向分片控制器请求最新配置并再次尝试。你必须修改 client.go 作为你处理重复客户端 RPC 的支持的一部分，就像在 kvraft 实验中一样。

完成后，你的代码应该通过除挑战测试之外的所有 shardkv 测试：

```
$ cd ~/6.824/src/shardkv
$ go test -race
Test: static shards ...
  ... Passed
Test: join then leave ...
  ... Passed
Test: snapshots, join, and leave ...
  ... Passed
Test: servers miss configuration changes...
  ... Passed
Test: concurrent puts and configuration changes...
  ... Passed
Test: more concurrent puts and configuration changes...
  ... Passed
Test: concurrent configuration change and restart...
  ... Passed
Test: unreliable 1...
  ... Passed
Test: unreliable 2...
  ... Passed
Test: unreliable 3...
  ... Passed
Test: shard deletion (challenge 1) ...
  ... Passed
Test: unaffected shard access (challenge 2) ...
  ... Passed
Test: partial migration shard access (challenge 2) ...
  ... Passed
PASS
ok  	6.824/shardkv	101.503s
$
```

你的服务器不应该调用分片控制器的 `Join()` 处理程序。测试器将在适当的时候调用 `Join()`。

你的第一个任务是通过第一个 shardkv 测试。在这个测试中，只有一个分片分配，所以你的代码应该与你的 Lab 3 服务器非常相似。最大的修改是让你的服务器检测到配置何时发生，并开始接受其键与它现在拥有的分片匹配的请求。

现在你的解决方案适用于静态分片情况，是时候解决配置更改问题了。你需要让你的服务器监视配置更改，当检测到更改时，启动分片迁移过程。如果副本组丢失了一个分片，它必须立即停止为该分片中的键提供请求，并开始将该分片的数据迁移到接管所有权的副本组。如果副本组获得一个分片，它需要等待前一个所有者发送旧分片数据，然后才能接受该分片的请求。

在配置更改期间实现分片迁移。确保副本组中的所有服务器在它们执行的操作序列中的同一点进行迁移，以便它们都接受或拒绝并发客户端请求。你应该专注于通过第二个测试（“join then leave”），然后再进行后面的测试。当你通过所有测试（不包括 `TestDelete`）时，你就完成了此任务。

你的服务器需要定期轮询分片控制器以了解新配置。测试期望你的代码大约每 100 毫秒轮询一次；更频繁是可以的，但更不频繁可能会导致问题。

服务器需要相互发送 RPC 以在配置更改期间传输分片。分片控制器的 `Config` 结构包含服务器名称，但你需要一个 `labrpc.ClientEnd` 才能发送 RPC。你应该使用传递给 `StartServer()` 的 `make_end()` 函数将服务器名称转换为 `ClientEnd`。`shardkv/client.go` 包含执行此操作的代码。

- 在 `server.go` 中添加代码，以定期从分片控制器获取最新配置，并添加代码以拒绝客户端请求，如果接收组不负责客户端键的分片。你仍然应该通过第一个测试。
- 你的服务器应该对客户端 RPC 返回 `ErrWrongGroup` 错误，如果服务器不负责该键（即，如果该键的分片未分配给服务器的组）。确保你的 `Get`、`Put` 和 `Append` 处理程序在并发重新配置的情况下正确做出此决定。
- 依次处理重新配置。
- 如果测试失败，请检查 gob 错误（例如，“gob: type not registered for interface ...”）。Go 不认为 gob 错误是致命的，尽管它们对实验来说是致命的。
- 你需要为跨分片移动的客户端请求提供至多一次语义（重复检测）。
- 考虑 shardkv 客户端和服务器应该如何处理 `ErrWrongGroup`。如果客户端收到 `ErrWrongGroup`，它应该更改序列号吗？如果服务器在执行 `Get`/`Put` 请求时返回 `ErrWrongGroup`，它应该更新客户端状态吗？
- 服务器移动到新配置后，它可以继续存储它不再拥有的分片（尽管在实际系统中这将是令人遗憾的）。这可能有助于简化你的服务器实现。
- 在配置更改期间，当组 G1 需要从 G2 获取分片时，G2 在处理日志条目期间何时将分片发送给 G1 是否重要？
- 你可以在 RPC 请求或回复中发送整个 map，这可能有助于保持分片传输代码的简单性。
- 如果你的某个 RPC 处理程序在其回复中包含一个 map（例如，键/值 map），并且该 map 是你服务器状态的一部分，你可能会因为竞争而出现错误。RPC 系统必须读取 map 才能将其发送给调用者，但它没有持有覆盖该 map 的锁。然而，你的服务器可能会在 RPC 系统读取 map 时继续修改同一个 map。解决方案是让 RPC 处理程序在回复中包含 map 的副本。
- 如果你将 map 或 slice 放入 Raft 日志条目中，并且你的键/值服务器随后在 `applyCh` 上看到该条目并将对 map/slice 的引用保存在你的键/值服务器的状态中，你可能会出现竞争。制作 map/slice 的副本，并将副本存储在你的键/值服务器的状态中。竞争发生在你键/值服务器修改 map/slice 和 Raft 在持久化其日志时读取它之间。
- 在配置更改期间，一对组可能需要在它们之间双向移动分片。如果你看到死锁，这可能是一个来源。

### 无学分挑战练习

如果你要构建一个用于生产的此类系统，这两个功能将是必不可少的。

#### 状态的垃圾回收

当副本组失去对分片的拥有权时，该副本组应该从其数据库中删除它丢失的键。保留它不再拥有且不再为其提供请求的值是浪费的。然而，这给迁移带来了一些问题。假设我们有两个组 G1 和 G2，并且有一个新配置 C 将分片 S 从 G1 移动到 G2。如果 G1 在转换为 C 时从其数据库中清除 S 中的所有键，那么当 G2 尝试转换为 C 时，G2 如何获取 S 的数据？

使每个副本组保留旧分片的时间不超过绝对必要的时间。即使像 G1 这样的副本组中的所有服务器都崩溃然后重新启动，你的解决方案也必须有效。如果你通过 `TestChallenge1Delete`，你就完成了此挑战。

#### 配置更改期间的客户端请求

处理配置更改最简单的方法是禁止所有客户端操作，直到转换完成。虽然概念上简单，但这种方法在生产级系统中是不可行的；它会导致机器进出时所有客户端长时间暂停。最好在配置更改期间继续服务未受影响的分片。

修改你的解决方案，以便在配置更改期间，未受影响分片中的键的客户端操作继续执行。如果你通过 `TestChallenge2Unaffected`，你就完成了此挑战。

虽然上述优化很好，但我们仍然可以做得更好。假设某个副本组 G3 在转换为 C 时需要 G1 的分片 S1 和 G2 的分片 S2。我们真正希望 G3 一旦收到必要的状态就立即开始服务分片，即使它仍在等待其他一些分片。例如，如果 G1 关闭，G3 仍然应该在从 G2 收到适当数据后立即开始服务 S2 的请求，尽管转换为 C 尚未完成。

修改你的解决方案，以便副本组在能够服务分片时立即开始服务分片，即使配置仍在进行中。如果你通过 `TestChallenge2Partial`，你就完成了此挑战。

### 提交程序

提交前，请最后一次运行*所有*测试。

另外，请注意，你的 Lab 4 分片服务器、Lab 4 分片控制器和 Lab 3 kvraft 都必须使用相同的 Raft 实现。我们将重新运行 Lab 2 和 Lab 3 的测试作为 Lab 4 评分的一部分。

提交前，请仔细检查你的解决方案是否适用于：

```
$ go test raft/...
$ go test kvraft/...
$ go test shardctrler/...
$ go test shardkv/...
```