# MapReduce：大型集群上的简化数据处理

## 摘要

MapReduce 是一种用于处理和生成大型数据集的编程模型和相关实现。用户指定一个 `map` 函数，该函数处理一个键/值对以生成一组中间键/值对，以及一个 `reduce` 函数，该函数合并与相同中间键关联的所有中间值。正如本文所示，许多实际任务都可以用这种模型表达。

以这种函数式风格编写的程序会自动并行化并在大型商用机器集群上执行。运行时系统负责输入数据的分区、程序在机器集上的执行调度、机器故障处理以及所需的机器间通信等细节。这使得没有并行和分布式系统经验的程序员也能轻松利用大型分布式系统的资源。

我们的 MapReduce 实现运行在大型商用机器集群上，并且具有高度可伸缩性：一个典型的 MapReduce 计算可以在数千台机器上处理数 TB 的数据。程序员发现该系统易于使用：Google 的集群上已经实现了数百个 MapReduce 程序，每天执行超过一千个 MapReduce 作业。

## 1 引言

在过去的五年里，作者和 Google 的许多其他同事已经实现了数百个专门的计算程序，这些程序处理大量的原始数据，例如爬取的文档、Web 请求日志等，以计算各种派生数据，例如倒排索引、Web 文档图结构的各种表示、每个主机爬取页面数量的摘要、给定日期最常查询的集合等。大多数此类计算在概念上是直截了当的。然而，输入数据通常很大，计算必须分布在数百或数千台机器上才能在合理的时间内完成。如何并行化计算、分发数据以及处理故障等问题，使得原本简单的计算被大量复杂的代码所掩盖，以应对这些问题。

为了应对这种复杂性，我们设计了一种新的抽象，允许我们表达我们试图执行的简单计算，但隐藏了并行化、容错、数据分布和负载平衡的繁琐细节。我们的抽象受到了 Lisp 和许多其他函数式语言中 `map` 和 `reduce` 原语的启发。我们意识到我们的大多数计算都涉及对输入中的每个逻辑“记录”应用 `map` 操作，以计算一组中间键/值对，然后对所有共享相同键的值应用 `reduce` 操作，以适当地组合派生数据。我们使用带有用户指定 `map` 和 `reduce` 操作的函数式模型，使我们能够轻松并行化大型计算，并使用重新执行作为容错的主要机制。

这项工作的主要贡献是一个简单而强大的接口，它能够自动并行化和分发大规模计算，并结合了该接口的实现，该实现可以在大型商用 PC 集群上实现高性能。

第 2 节描述了基本的编程模型并给出了一些示例。第 3 节描述了针对我们基于集群的计算环境定制的 MapReduce 接口实现。第 4 节描述了我们发现有用的一些编程模型改进。第 5 节提供了我们实现针对各种任务的性能测量。第 6 节探讨了 MapReduce 在 Google 内部的使用，包括我们将其作为生产索引系统重写基础的经验。第 7 节讨论了相关工作和未来工作。

## 2 编程模型

计算接受一组输入键/值对，并生成一组输出键/值对。MapReduce 库的用户将计算表示为两个函数：`Map` 和 `Reduce`。

`Map` 函数由用户编写，接受一个输入键/值对并生成一组中间键/值对。MapReduce 库将与相同中间键 I 关联的所有中间值分组，并将它们传递给 `Reduce` 函数。

`Reduce` 函数也由用户编写，接受一个中间键 I 和该键的一组值。它将这些值合并以形成一组可能更小的值。通常，每次 `Reduce` 调用只生成零个或一个输出值。中间值通过迭代器提供给用户的 `reduce` 函数。这使我们能够处理过大而无法放入内存的值列表。

### 2.1 示例

考虑计算大型文档集合中每个单词出现次数的问题。用户将编写类似于以下伪代码的代码：

```
map (String key, String value):
  // key: 文档名称
  // value: 文档内容
  for each word w in value:
    EmitIntermediate (w, "1");

reduce (String key, Iterator values):
  // key: 一个单词
  // values: 计数列表
  int result = 0;
  for each v in values:
    result += ParseInt(v);
  Emit (AsString (result));
```

`map` 函数发出每个单词及其关联的出现计数（在这个简单示例中只是“1”）。`reduce` 函数将特定单词发出的所有计数相加。

此外，用户编写代码以使用输入和输出文件的名称以及可选的调优参数填充 `mapreduce` 规范对象。然后用户调用 `MapReduce` 函数，并传递规范对象。用户的代码与 MapReduce 库（用 C++ 实现）链接在一起。附录 A 包含此示例的完整程序文本。

### 2.2 类型

尽管前面的伪代码是根据字符串输入和输出编写的，但用户提供的 `map` 和 `reduce` 函数在概念上具有关联的类型：

`map (k1,v1) → list (k2,v2)`
`reduce (k2,list(v2)) → list (v2)`

也就是说，输入键和值与输出键和值来自不同的域。此外，中间键和值与输出键和值来自相同的域。

我们的 C++ 实现将字符串传递给用户定义函数，并由用户代码负责在字符串和适当类型之间进行转换。

### 2.3 更多示例

以下是一些可以轻松表达为 MapReduce 计算的有趣程序的简单示例。

**分布式 Grep**：`map` 函数在匹配给定模式时发出一行。`reduce` 函数是一个标识函数，它只将提供的中间数据复制到输出。

**URL 访问频率计数**：`map` 函数处理 Web 页面请求日志并输出 `(URL, 1)`。`reduce` 函数将相同 URL 的所有值相加并发出 `(URL, total count)` 对。

**反向 Web 链接图**：`map` 函数为在名为 `source` 的页面中找到的指向 `target` URL 的每个链接输出 `(target, source)` 对。`reduce` 函数连接与给定 `target` URL 关联的所有 `source` URL 列表，并发出 `(target, list(source))` 对。

**每主机术语向量**：术语向量将文档或文档集中最重要的单词总结为 `(word, frequency)` 对列表。`map` 函数为每个输入文档（其中主机名从文档的 URL 中提取）发出 `(hostname, term vector)` 对。`reduce` 函数接收给定主机的所有文档术语向量。它将这些术语向量相加，丢弃不频繁的术语，然后发出最终的 `(hostname, term vector)` 对。

**倒排索引**：`map` 函数解析每个文档，并发出 `(word, document ID)` 对序列。`reduce` 函数接受给定单词的所有对，对相应的文档 ID 进行排序，并发出 `(word, list(document ID))` 对。所有输出对的集合形成一个简单的倒排索引。很容易增强此计算以跟踪单词位置。

**分布式排序**：`map` 函数从每个记录中提取键，并发出 `(key, record)` 对。`reduce` 函数发出所有未更改的对。此计算依赖于第 4.1 节中描述的分区功能和第 4.2 节中描述的排序属性。

## 3 实现

MapReduce 接口有许多不同的实现方式。正确的选择取决于环境。例如，一种实现可能适用于小型共享内存机器，另一种适用于大型 NUMA 多处理器，还有一种适用于更大的联网机器集合。

本节描述了针对 Google 广泛使用的计算环境的实现：连接到交换以太网 [4] 的大型商用 PC 集群。在我们的环境中：

1. 机器通常是双处理器 x86 处理器，运行 Linux，每台机器有 2-4 GB 内存。
2. 使用商用网络硬件——通常是机器级别的 100 兆比特/秒或 1 千兆比特/秒，但整体二分带宽平均远低于此。
3. 一个集群由数百或数千台机器组成，因此机器故障很常见。
4. 存储由直接连接到单个机器的廉价 IDE 磁盘提供。内部开发的分布式文件系统 [8] 用于管理这些磁盘上存储的数据。文件系统使用复制来在不可靠硬件之上提供可用性和可靠性。
5. 用户将作业提交到调度系统。每个作业由一组任务组成，调度程序将其映射到集群中一组可用的机器。

### 3.1 执行概述

`Map` 调用通过自动将输入数据分成 M 个分片来分布到多台机器上。输入分片可以由不同的机器并行处理。`Reduce` 调用通过使用分区函数（例如 `hash(key) mod R)` 将中间键空间分成 R 个部分来分布。分区（R）的数量和分区函数由用户指定。

![](./images/MapReduce-1.png)

图 1 显示了我们实现中 MapReduce 操作的整体流程。当用户程序调用 `MapReduce` 函数时，会发生以下一系列操作（图 1 中的编号标签对应于下面的列表中的编号）：

1. 用户程序中的 MapReduce 库首先将输入文件分成 M 份，每份通常为 16 兆字节到 64 兆字节（MB）（可通过可选参数由用户控制）。然后它在集群中的许多机器上启动程序的多个副本。
2. 程序的一个副本是特殊的——主控机。其余的是由主控机分配工作的 worker。有 M 个 map 任务和 R 个 reduce 任务要分配。主控机选择空闲 worker 并为每个 worker 分配一个 map 任务或一个 reduce 任务。
3. 被分配 map 任务的 worker 读取相应输入分片的内容。它从输入数据中解析键/值对，并将每个对传递给用户定义的 `Map` 函数。`Map` 函数产生的中间键/值对在内存中缓冲。
4. 定期地，缓冲的对被写入本地磁盘，并通过分区函数分成 R 个区域。这些缓冲对在本地磁盘上的位置被传回给主控机，主控机负责将这些位置转发给 reduce worker。
5. 当 reduce worker 被主控机通知这些位置时，它使用远程过程调用从 map worker 的本地磁盘读取缓冲数据。当 reduce worker 读取所有中间数据后，它按中间键对其进行排序，以便将相同键的所有出现分组在一起。排序是必需的，因为通常许多不同的键映射到相同的 reduce 任务。如果中间数据量太大无法放入内存，则使用外部排序。
6. reduce worker 迭代排序后的中间数据，对于遇到的每个唯一中间键，它将键和相应的中间值集传递给用户的 `Reduce` 函数。`Reduce` 函数的输出被附加到此 reduce 分区的最终输出文件。
7. 当所有 map 任务和 reduce 任务都完成后，主控机唤醒用户程序。此时，用户程序中的 `MapReduce` 调用返回到用户代码。

成功完成后，mapreduce 执行的输出可在 R 个输出文件中获得（每个 reduce 任务一个，文件名由用户指定）。通常，用户不需要将这 R 个输出文件合并为一个文件——他们通常将这些文件作为另一个 MapReduce 调用的输入，或者从能够处理分片输入的其他分布式应用程序中使用它们。

### 3.2 Master 数据结构

Master 维护几个数据结构。对于每个 map 任务和 reduce 任务，它存储状态（空闲、进行中或已完成）以及 worker 机器的标识（对于非空闲任务）。

Master 是中间文件区域位置从 map 任务传播到 reduce 任务的通道。因此，对于每个已完成的 map 任务，Master 存储 map 任务产生的 R 个中间文件区域的位置和大小。当 map 任务完成后，会收到此位置和大小信息的更新。信息会逐步推送到正在进行 reduce 任务的 worker。

### 3.3 容错

由于 MapReduce 库旨在帮助使用数百或数千台机器处理大量数据，因此该库必须优雅地容忍机器故障。

**Worker 故障**

主控机定期 ping 每个 worker。如果在一定时间内没有收到 worker 的响应，主控机将该 worker 标记为失败。该 worker 完成的任何 map 任务都会被重置回其初始空闲状态，因此可以重新调度到其他 worker。类似地，失败 worker 上正在进行的任何 map 任务或 reduce 任务也会被重置为空闲状态，并可以重新调度。

已完成的 map 任务在故障时会重新执行，因为它们的输出存储在失败机器的本地磁盘上，因此无法访问。已完成的 reduce 任务不需要重新执行，因为它们的输出存储在全局文件系统中。

当 map 任务首先由 worker A 执行，然后由于 A 失败而由 worker B 执行时，执行 reduce 任务的所有 worker 都会收到重新执行的通知。任何尚未从 worker A 读取数据的 reduce 任务都将从 worker B 读取数据。

MapReduce 对大规模 worker 故障具有弹性。例如，在一次 MapReduce 操作期间，运行集群上的网络维护导致一次有 80 台机器变得无法访问数分钟。MapReduce Master 只是重新执行了无法访问的 worker 机器完成的工作，并继续向前推进，最终完成了 MapReduce 操作。

**Master 故障**

Master 很容易定期对上述主控机数据结构进行检查点。如果 Master 任务死亡，可以从上次检查点状态启动一个新的副本。然而，鉴于只有一个 Master，其故障的可能性很小；因此，我们当前的实现会在 Master 故障时中止 MapReduce 计算。客户端可以检查此条件并根据需要重试 MapReduce 操作。

**在失效方面的处理机制(原文为"semantics in the presence of failures")**

当用户提供的 `map` 和 `reduce` 操作是其输入值的确定性函数时，我们的分布式实现会产生与整个程序的非故障顺序执行所产生的相同输出。

我们依靠 `map` 和 `reduce` 任务输出的原子提交来实现此属性。每个进行中的任务将其输出写入私有临时文件。一个 `reduce` 任务产生一个这样的文件，一个 `map` 任务产生 R 个这样的文件（每个 `reduce` 任务一个）。当 `map` 任务完成时，worker 向主控机发送一条消息，其中包含 R 个临时文件的名称。如果主控机收到已完成 `map` 任务的完成消息，它会忽略该消息。否则，它会在主控机数据结构中记录 R 个文件的名称。

当一个 `reduce` 任务完成时，`reduce` worker 会原子地将其临时输出文件重命名为最终输出文件。如果相同的 `reduce` 任务在多台机器上执行，则会对相同的最终输出文件执行多个重命名调用。我们依靠底层文件系统提供的原子重命名操作来保证最终文件系统状态只包含一个 `reduce` 任务执行产生的数据。

我们绝大多数 `map` 和 `reduce` 操作是确定性的，在这种情况下，我们的语义与顺序执行等效，这使得程序员很容易推理其程序的行为。当 `map` 和/或 `reduce` 操作是非确定性时，我们提供较弱但仍然合理的语义。在非确定性操作存在的情况下，特定 `reduce` 任务 R1 的输出等效于非确定性程序顺序执行 R1 所产生的输出。但是，不同 `reduce` 任务 R2 的输出可能对应于非确定性程序不同顺序执行 R2 所产生的输出。

考虑 `map` 任务 M 和 `reduce` 任务 R1 和 R2。令 e(Ri) 为已提交的 Ri 的执行（只有一个这样的执行）。较弱的语义出现是因为 e(R1) 可能读取了 M 的一次执行产生的输出，而 e(R2) 可能读取了 M 的不同执行产生的输出。

### 3.4 存储位置

在我们的计算环境中，网络带宽是一种相对稀缺的资源。我们通过利用输入数据（由 GFS [8] 管理）存储在组成我们集群的机器的本地磁盘上这一事实来节省网络带宽。GFS 将每个文件分成 64 MB 块，并在不同机器上存储每个块的多个副本（通常是 3 个副本）。MapReduce 主控机考虑输入文件的位置信息，并尝试在包含相应输入数据副本的机器上调度 `map` 任务。如果失败，它会尝试在靠近该任务输入数据副本的机器上调度 `map` 任务（例如，在与包含数据的机器位于同一网络交换机上的 worker 机器上）。当在集群中相当一部分 worker 上运行大型 MapReduce 操作时，大多数输入数据都是本地读取的，并且不消耗网络带宽。

### 3.5 任务粒度

我们将 `map` 阶段分成 M 块，将 `reduce` 阶段分成 R 块，如上所述。理想情况下，M 和 R 应该远大于 worker 机器的数量。让每个 worker 执行许多不同的任务可以改善动态负载平衡，并在 worker 失败时加快恢复速度：它已完成的许多 `map` 任务可以分散到所有其他 worker 机器上。

在我们的实现中，M 和 R 的大小受到实际限制，因为主控机必须做出 O(M + R) 个调度决策，并在内存中维护 O(M * R) 个状态，如上所述。（但是，内存使用的常数因子很小：状态的 O(M * R) 部分大约是每个 `map` 任务/`reduce` 任务对一个字节的数据。）

此外，R 通常受到用户的限制，因为每个 `reduce` 任务的输出最终会成为一个单独的输出文件。在实践中，我们倾向于选择 M，以便每个单独的任务大约有 16 MB 到 64 MB 的输入数据（以便上述局部性优化最有效），并且我们使 R 成为我们预期使用的 worker 机器数量的一个小数倍。我们经常使用 2000 台 worker 机器执行 MapReduce 计算，M = 200,000，R = 5,000。

### 3.6 备份任务

延长 MapReduce 操作总时间的一个常见原因是“拖延者”：一台机器完成计算中最后几个 `map` 或 `reduce` 任务之一的时间异常长。拖延者可能由于各种原因而出现。例如，磁盘损坏的机器可能会遇到频繁的可纠正错误，从而使其读取性能从 30 MB/s 降至 1 MB/s。集群调度系统可能已在机器上调度了其他任务，导致它由于 CPU、内存、本地磁盘或网络带宽的竞争而更慢地执行 MapReduce 代码。我们最近遇到的一个问题是机器初始化代码中的一个错误导致处理器缓存被禁用：受影响机器上的计算速度减慢了一百多倍。

我们有一种通用的机制来缓解拖延者问题。当 MapReduce 操作接近完成时，主控机调度剩余进行中任务的备份执行。当主执行或备份执行完成时，任务就被标记为完成。我们已经调整了这种机制，使其通常只会增加操作使用的计算资源几个百分点。我们发现这显著减少了完成大型 MapReduce 操作所需的时间。例如，第 5.3 节中描述的排序程序在禁用备份任务机制时需要多 44% 的时间才能完成。

## 4 改进

尽管通过简单地编写 `Map` 和 `Reduce` 函数提供的基本功能足以满足大多数需求，但我们发现一些扩展很有用。本节将对此进行描述。

### 4.1 分区函数

MapReduce 的用户指定他们想要的 `reduce` 任务/输出文件数量（R）。数据使用中间键上的分区函数（例如“`hash(key) mod R`”）在这些任务之间进行分区。提供了默认分区函数，它倾向于产生相当均衡的分区。但在某些情况下，按键的其他函数来分区数据很有用。例如，有时输出键是 URL，我们希望单个主机的所有条目都落在同一个输出文件中。为了支持这种情况，MapReduce 库的用户可以提供一个特殊的分区函数。例如，使用“`hash(Hostname(urlkey)) mod R`”作为分区函数，会导致来自同一主机的所有 URL 都落在同一个输出文件中。

### 4.2 顺序保证

我们保证在给定分区内，中间键/值对按键的递增顺序处理。这种排序保证使得为每个分区生成排序输出文件变得容易，这在输出文件格式需要支持按键高效随机查找，或者输出用户发现数据排序方便时很有用。

### 4.3 Combiner 函数

在某些情况下，每个 `map` 任务产生的中间键存在大量重复，并且用户指定的 `Reduce` 函数是可交换和可结合的。一个很好的例子是第 2.1 节中的单词计数示例。由于单词频率倾向于遵循 Zipf 分布，每个 `map` 任务将产生数百或数千个 `<the, 1>` 形式的记录。所有这些计数都将通过网络发送到单个 `reduce` 任务，然后由 `Reduce` 函数相加以产生一个数字。我们允许用户指定一个可选的 `Combiner` 函数，该函数在数据通过网络发送之前对其进行部分合并。

`Combiner` 函数在执行 `map` 任务的每台机器上执行。通常，相同的代码用于实现 `combiner` 和 `reduce` 函数。`reduce` 函数和 `combiner` 函数之间的唯一区别是 MapReduce 库如何处理函数的输出。`reduce` 函数的输出写入最终输出文件。`combiner` 函数的输出写入将发送到 `reduce` 任务的中间文件。

部分合并显著加快了某些 MapReduce 操作的类别。附录 A 包含一个使用 `combiner` 的示例。

### 4.4 输入和输出类型

MapReduce 库支持以多种不同格式读取输入数据。例如，“文本”模式输入将每行视为一个键/值对：键是文件中行的偏移量，值是行的内容。另一种常见的支持格式存储按键排序的键/值对序列。每种输入类型实现都知道如何将自身分成有意义的范围以作为单独的 `map` 任务进行处理（例如，文本模式的范围分割确保范围分割只发生在行边界）。用户可以通过提供一个简单的 `reader` 接口的实现来添加对新输入类型的支持，尽管大多数用户只使用少数预定义输入类型之一。

`reader` 不一定需要提供从文件读取的数据。例如，很容易定义一个从数据库或内存映射数据结构中读取记录的 `reader`。

类似地，我们支持一组用于以不同格式生成数据的输出类型，并且用户代码很容易添加对新输出类型的支持。

### 4.5 副作用

在某些情况下，MapReduce 用户发现将辅助文件作为 `map` 和/或 `reduce` 操作的额外输出很方便。我们依赖应用程序编写者使此类副作用具有原子性和幂等性。通常，应用程序写入临时文件，并在完全生成后原子地重命名此文件。

我们不支持单个任务产生的多个输出文件的原子两阶段提交。因此，产生多个输出文件且具有跨文件一致性要求的任务应该是确定性的。这种限制在实践中从未成为问题。

### 4.6 跳过不良记录

有时用户代码中的错误会导致 `Map` 或 `Reduce` 函数在某些记录上确定性地崩溃。此类错误会阻止 MapReduce 操作完成。通常的做法是修复错误，但有时这不可行；也许错误在第三方库中，其源代码不可用。此外，有时可以忽略少量记录，例如在大型数据集上进行统计分析时。我们提供了一种可选的执行模式，其中 MapReduce 库检测哪些记录导致确定性崩溃并跳过这些记录以向前推进。

每个 worker 进程都安装了一个信号处理程序，用于捕获分段故障和总线错误。在调用用户 `Map` 或 `Reduce` 操作之前，MapReduce 库将参数的序列号存储在一个全局变量中。如果用户代码生成信号，信号处理程序会发送一个包含序列号的“最后一口气”UDP 数据包到 MapReduce 主控机。当主控机在一条记录上看到多次故障时，它会指示在发出相应 `Map` 或 `Reduce` 任务的下一次重新执行时应跳过该记录。

### 4.7 本地执行

调试 `Map` 或 `Reduce` 函数中的问题可能很棘手，因为实际计算发生在分布式系统中，通常在数千台机器上，工作分配决策由主控机动态做出。为了方便调试、分析和小型测试，我们开发了 MapReduce 库的替代实现，它在本地机器上顺序执行 MapReduce 操作的所有工作。提供了用户控制，以便计算可以限制在特定的 `map` 任务上。用户使用特殊标志调用他们的程序，然后可以轻松使用他们发现有用的任何调试或测试工具（例如 gdb）。

### 4.8 状态信息

主控机运行一个内部 HTTP 服务器，并导出了一组供人类使用的状态页面。状态页面显示计算的进度，例如已完成多少任务、正在进行多少任务、输入字节数、中间数据字节数、输出字节数、处理速率等。页面还包含指向每个任务生成的标准错误和标准输出文件的链接。用户可以使用这些数据来预测计算需要多长时间，以及是否应该为计算添加更多资源。这些页面还可以用于查明计算何时比预期慢得多。

此外，顶层状态页面显示哪些 worker 失败了，以及它们在失败时正在处理哪些 `map` 和 `reduce` 任务。此信息在尝试诊断用户代码中的错误时很有用。

### 4.9 计数器

MapReduce 库提供了一个计数器功能，用于计算各种事件的发生次数。例如，用户代码可能希望计算已处理的单词总数或已索引的德语文档数量等。

为了使用此功能，用户代码创建一个命名计数器对象，然后在 `Map` 和/或 `Reduce` 函数中适当地增加计数器。例如：

```
Counter* uppercase;
uppercase = GetCounter("uppercase");

map (String name, String contents):
  for each word w in contents:
    if (IsCapitalized(w)):
      uppercase->Increment();
    EmitIntermediate (w, "1");
```

单个 worker 机器的计数器值会定期传播到 master（通过 ping 响应捎带）。master 汇总成功 `map` 和 `reduce` 任务的计数器值，并在 MapReduce 操作完成后将其返回给用户代码。当前计数器值也显示在 master 状态页面上，以便人类可以观察实时计算的进度。在汇总计数器值时，master 消除了相同 `map` 或 `reduce` 任务重复执行的影响，以避免重复计数。（重复执行可能由于我们使用备份任务和因故障重新执行任务而产生。）

MapReduce 库会自动维护一些计数器值，例如已处理的输入键/值对数量和已产生的输出键/值对数量。

用户发现计数器功能对于健全性检查 MapReduce 操作的行为很有用。例如，在某些 MapReduce 操作中，用户代码可能希望确保产生的输出对数量恰好等于已处理的输入对数量，或者已处理的德语文档的比例在已处理文档总数的可容忍比例之内。

## 5 性能

本节我们将衡量 MapReduce 在大型机器集群上运行的两个计算的性能。一个计算搜索大约 1 TB 的数据以查找特定模式。另一个计算对大约 1 TB 的数据进行排序。

这两个程序代表了 MapReduce 用户编写的大量实际程序的一个子集——一类程序将数据从一种表示形式混洗到另一种表示形式，另一类程序从大型数据集中提取少量有趣数据。

### 5.1 集群配置

所有程序都在一个由大约 1800 台机器组成的集群上执行。每台机器都有两个 2GHz Intel Xeon 处理器，启用了超线程，4GB 内存，两个 160GB IDE 磁盘，以及一个千兆以太网链路。机器排列成两级树形交换网络，根部聚合带宽约为 100-200 Gbps。所有机器都在同一个托管设施中，因此任意两台机器之间的往返时间不到一毫秒。

在 4GB 内存中，大约 1-1.5GB 被集群上运行的其他任务保留。程序在周末下午执行，此时 CPU、磁盘和网络大部分空闲。

### 5.2 Grep

grep 程序扫描 $10^{10}$ 个 100 字节记录，搜索一个相对稀有的三字符模式（该模式出现在 92,337 条记录中）。输入被分成大约 64MB 的块（M = 15000），整个输出放在一个文件中（R = 1）。

![](./images/MapReduce-2.png)

图 2 显示了计算随时间推移的进度。Y 轴显示输入数据的扫描速率。随着更多机器分配给此 MapReduce 计算，速率逐渐提高，并在分配 1764 个 worker 时达到 30 GB/s 以上的峰值。随着 `map` 任务完成，速率开始下降，并在计算开始约 80 秒后降至零。整个计算从开始到结束大约需要 150 秒。这包括大约一分钟的启动开销。开销是由于程序传播到所有 worker 机器，以及与 GFS 交互以打开 1000 个输入文件并获取文件本地位置优化所需的信息而导致的延迟。

### 5.3 排序

排序程序对 $10^{10}$ 个 100 字节记录（大约 1 TB 数据）进行排序。该程序模仿了 TeraSort 基准 [10]。

排序程序的用户代码不到 50 行。一个三行的 `Map` 函数从文本行中提取一个 10 字节的排序键，并发出键和原始文本行作为中间键/值对。我们使用内置的 `Identity` 函数作为 `Reduce` 操作符。此函数将中间键/值对不变地作为输出键/值对传递。最终排序输出写入一组 2 路复制的 GFS 文件（即，作为程序输出写入 2 TB 数据）。

和以前一样，输入数据被分成 64MB 块（M = 15000）。我们将排序输出分成 4000 个文件（R = 4000）。分区函数使用键的初始字节将其分成 R 个部分之一。

我们用于此基准测试的分区函数内置了对键分布的了解。在一般的排序程序中，我们会添加一个预处理 MapReduce 操作，它会收集键的样本，并使用采样键的分布来计算最终排序过程的分裂点。

![](./images/MapReduce-3.png)

图 3 (a) 显示了排序程序正常执行的进度。左上图显示了输入读取速率。速率在约 13 GB/s 达到峰值，并相当快地下降，因为所有 `map` 任务在 200 秒内完成。请注意，输入速率低于 `grep`。这是因为排序 `map` 任务大约一半的时间和 I/O 带宽用于将中间输出写入其本地磁盘。`grep` 的相应中间输出大小可以忽略不计。

中左图显示了数据从 `map` 任务通过网络发送到 `reduce` 任务的速率。这种混洗在第一个 `map` 任务完成后立即开始。图中第一个高峰是针对第一批大约 1700 个 `reduce` 任务（整个 MapReduce 分配给大约 1700 台机器，每台机器最多执行一个 `reduce` 任务）。在计算大约 300 秒后，一些第一批 `reduce` 任务完成，我们开始为剩余的 `reduce` 任务混洗数据。所有混洗在大约 600 秒内完成。

左下图显示了 `reduce` 任务将排序数据写入最终输出文件的速率。在第一次混洗期结束和写入期开始之间存在延迟，因为机器正在忙于排序中间数据。写入以大约 2-4 GB/s 的速率持续一段时间。所有写入在大约 850 秒内完成。包括启动开销在内，整个计算需要 891 秒。这与 TeraSort 基准测试目前报告的最佳结果 1057 秒 [18] 相似。

需要注意的几点：输入速率高于混洗速率和输出速率，因为我们的局部性优化——大多数数据从本地磁盘读取，绕过了我们相对带宽受限的网络。混洗速率高于输出速率，因为输出阶段写入两份排序数据副本（我们为可靠性和可用性原因创建两份输出副本）。我们写入两份副本是因为这是我们底层文件系统提供的可靠性和可用性机制。如果底层文件系统使用纠删码 [14] 而不是复制，则写入数据所需的网络带宽将减少。

### 5.4 备份任务的影响

图 3 (b) 显示了禁用备份任务的排序程序执行。执行流程与图 3 (a) 所示相似，只是有一个非常长的尾部，几乎没有写入活动发生。960 秒后，除了 5 个 `reduce` 任务外，所有任务都已完成。然而，最后几个拖延者直到 300 秒后才完成。整个计算需要 1283 秒，耗时增加了 44%。

### 5.5 机器故障

图 3 (c) 显示了排序程序的执行，我们在计算开始几分钟后故意杀死了 1746 个 worker 进程中的 200 个。底层集群调度程序立即在这些机器上重新启动了新的 worker 进程（因为只杀死了进程，机器仍然正常运行）。

worker 死亡表现为负输入速率，因为一些先前完成的 `map` 工作消失了（因为相应的 `map` worker 被杀死），需要重新完成。`map` 工作的重新执行发生得相对较快。整个计算在 933 秒内完成，包括启动开销（仅比正常执行时间增加 5%）。

## 6 经验

我们于 2003 年 2 月编写了 MapReduce 库的第一个版本，并于 2003 年 8 月对其进行了重大增强，包括局部性优化、任务执行在 worker 机器之间的动态负载平衡等。从那时起，我们惊喜地发现 MapReduce 库在我们的工作问题上具有广泛的适用性。它已在 Google 内部的各种领域中使用，包括：

* 大规模机器学习问题，
* Google News 和 Froogle 产品的聚类问题，
* 提取用于生成热门查询报告的数据（例如 Google Zeitgeist），
* 提取网页属性以进行新实验和产品（例如，从大量网页语料库中提取地理位置以进行本地化搜索），以及
* 大规模图计算。

![](./images/MapReduce-4.png)

图 4 显示了 MapReduce 程序在我们的主要源代码管理系统中随着时间的推移显著增长，从 2003 年初的 0 个到 2004 年 9 月下旬的近 900 个独立实例。MapReduce 如此成功的原因在于它使得编写一个简单的程序并在半小时内高效地运行在数千台机器上成为可能，大大加快了开发和原型设计周期。此外，它允许没有分布式和/或并行系统经验的程序员轻松利用大量资源。

![](./images/MapReduce-5.png)

在每个作业结束时，MapReduce 库都会记录作业使用的计算资源的统计信息。在表 1 中，我们展示了 2004 年 8 月在 Google 运行的 MapReduce 作业子集的一些统计信息。

### 6.1 大规模索引

迄今为止，MapReduce 最重要的用途之一是对生产索引系统进行全面重写，该系统生成 Google Web 搜索服务使用的数据结构。索引系统将我们爬取系统检索到的大量文档作为输入，这些文档存储为一组 GFS 文件。这些文档的原始内容超过 20 TB。索引过程作为五到十个 MapReduce 操作序列运行。使用 MapReduce（而不是先前索引系统中临时分布式传递）带来了几个好处：

* 索引代码更简单、更小、更容易理解，因为处理容错、分布和并行化的代码隐藏在 MapReduce 库中。例如，当使用 MapReduce 表达时，计算的一个阶段的大小从大约 3800 行 C++ 代码减少到大约 700 行。
* MapReduce 库的性能足够好，我们可以将概念上不相关的计算分开，而不是将它们混合在一起以避免对数据进行额外的传递。这使得更改索引过程变得容易。例如，在我们旧的索引系统中需要几个月才能完成的一个更改，在新系统中只需几天即可实现。
* 索引过程变得更容易操作，因为机器故障、慢机器和网络中断引起的大多数问题都由 MapReduce 库自动处理，无需操作员干预。此外，通过向索引集群添加新机器，可以轻松提高索引过程的性能。

## 7 相关工作

许多系统都提供了受限的编程模型，并利用这些限制自动并行化计算。例如，可以通过并行前缀计算 [6, 9, 13] 在 N 个处理器上以 log N 时间计算 N 元素数组的所有前缀上的关联函数。MapReduce 可以被认为是这些模型的一些简化和提炼，基于我们处理大型实际计算的经验。更重要的是，我们提供了一个可伸缩到数千个处理器的容错实现。相比之下，大多数并行处理系统只在较小的规模上实现，并将处理机器故障的细节留给程序员。

批量同步编程 [17] 和一些 MPI 原语 [11] 提供了更高级别的抽象，使程序员更容易编写并行程序。这些系统与 MapReduce 的一个关键区别在于，MapReduce 利用受限的编程模型自动并行化用户程序并提供透明的容错。

我们的局部性优化借鉴了活动磁盘 [12, 15] 等技术，这些技术将计算推送到靠近本地磁盘的处理元素，以减少跨 I/O 子系统或网络发送的数据量。我们在商用处理器上运行，这些处理器直接连接少量磁盘，而不是直接在磁盘控制器处理器上运行，但总体方法是相似的。

我们的备份任务机制类似于 Charlotte 系统 [3] 中采用的急切调度机制。简单急切调度的一个缺点是，如果给定任务导致重复故障，整个计算将无法完成。我们通过跳过不良记录的机制修复了这个问题的一些实例。

MapReduce 实现依赖于内部集群管理系统，该系统负责在大量共享机器上分发和运行用户任务。虽然这不是本文的重点，但集群管理系统在精神上类似于 Condor [16] 等其他系统。

MapReduce 库中的排序功能与 NOW-Sort [1] 的操作类似。源机器（`map` worker）对要排序的数据进行分区，并将其发送给 R 个 `reduce` worker 之一。每个 `reduce` worker 在本地对其数据进行排序（如果可能在内存中）。当然，NOW-Sort 没有用户可定义的 `Map` 和 `Reduce` 函数，这使得我们的库具有广泛的适用性。

River [2] 提供了一个编程模型，其中进程通过分布式队列相互通信。与 MapReduce 类似，River 系统试图在异构硬件或系统扰动引入的不均匀性存在的情况下提供良好的平均性能。River 通过精心调度磁盘和网络传输来实现平衡的完成时间。MapReduce 有不同的方法。通过限制编程模型，MapReduce 框架能够将问题分成大量细粒度任务。这些任务在可用 worker 上动态调度，以便更快的 worker 处理更多任务。受限的编程模型还允许在作业结束时调度任务的冗余执行，这大大减少了在不均匀性（例如慢或卡住的 worker）存在情况下的完成时间。

BAD-FS [5] 与 MapReduce 有一个非常不同的编程模型，并且与 MapReduce 不同，它的目标是在广域网中执行作业。然而，有两个根本相似之处。(1) 两个系统都使用冗余执行来从故障导致的数据丢失中恢复。(2) 两个系统都使用局部性感知调度来减少跨拥塞网络链路发送的数据量。

TACC [7] 是一个旨在简化高可用性网络服务构建的系统。与 MapReduce 类似，它依赖于重新执行作为实现容错的机制。

## 8 结论

MapReduce 编程模型已在 Google 内部广泛用于许多不同目的。我们将此成功归因于几个原因。首先，该模型易于使用，即使对于没有并行和分布式系统经验的程序员也是如此，因为它隐藏了并行化、容错、局部性优化和负载平衡的细节。其次，各种问题都可以轻松地表达为 MapReduce 计算。例如，MapReduce 用于为 Google 的生产 Web 搜索服务生成数据、用于排序、用于数据挖掘、用于机器学习和许多其他系统。第三，我们开发了一个 MapReduce 实现，它可以扩展到包含数千台机器的大型集群。该实现高效利用了这些机器资源，因此适用于 Google 遇到的许多大型计算问题。

我们从这项工作中吸取了几个教训。首先，限制编程模型使得并行化和分发计算变得容易，并使此类计算具有容错能力。其次，网络带宽是一种稀缺资源。因此，我们系统中的许多优化旨在减少跨网络发送的数据量：局部性优化允许我们从本地磁盘读取数据，并将一份中间数据写入本地磁盘可以节省网络带宽。第三，冗余执行可以用于减少慢机器的影响，并处理机器故障和数据丢失。

## 致谢

Josh Levenberg 在修订和扩展用户级 MapReduce API 方面发挥了重要作用，并根据他使用 MapReduce 的经验和其他人的增强建议添加了许多新功能。MapReduce 从 Google 文件系统 [8] 读取输入并写入输出。我们要感谢 Mohit Aron、Howard Gobioff、Markus Gutschke、David Kramer、Shun-Tak Leung 和 Josh Redstone 在开发 GFS 方面所做的工作。我们还要感谢 Percy Liang 和 Olcan Sercinoglu 在开发 MapReduce 使用的集群管理系统方面所做的工作。Mike Burrows、Wilson Hsieh、Josh Levenberg、Sharon Perl、Rob Pike 和 Debby Wallach 对本文的早期草稿提供了有益的评论。匿名 OSDI 审阅者和我们的负责人 Eric Brewer 对本文可以改进的领域提供了许多有益的建议。最后，我们感谢 Google 工程组织内所有 MapReduce 用户提供的有益反馈、建议和错误报告。

## 参考文献

[1] Andrea C. Arpaci-Dusseau, Remzi H. Arpaci-Dusseau, David E. Culler, Joseph M. Hellerstein, and David A. Patterson. High-performance sorting on networks of workstations. In *Proceedings of the 1997 ACM SIGMOD International Conference on Management of Data*, Tucson, Arizona, May 1997.

[2] Remzi H. Arpaci-Dusseau, Eric Anderson, Noah Treuhaft, David E. Culler, Joseph M. Hellerstein, David Patterson, and Kathy Yelick. Cluster I/O with River: Making the fast case common. In *Proceedings of the Sixth Workshop on Input/Output in Parallel and Distributed Systems (IOPADS '99)*, pages 10-22, Atlanta, Georgia, May 1999.

[3] Arash Baratloo, Mehmet Karaul, Zvi Kedem, and Peter Wyckoff. Charlotte: Metacomputing on the web. In *Proceedings of the 9th International Conference on Parallel and Distributed Computing Systems*, 1996.

[4] Luiz A. Barroso, Jeffrey Dean, and Urs Hölzle. Web search for a planet: The Google cluster architecture. *IEEE Micro*, 23(2):22-28, April 2003.

[5] John Bent, Douglas Thain, Andrea C.Arpaci-Dusseau, Remzi H. Arpaci-Dusseau, and Miron Livny. Explicit control in a batch-aware distributed file system. In *Proceedings of the 1st USENIX Symposium on Networked Systems Design and Implementation NSDI*, March 2004.

[6] Guy E. Blelloch. Scans as primitive parallel operations. *IEEE Transactions on Computers*, C-38(11), November 1989.

[7] Armando Fox, Steven D. Gribble, Yatin Chawathe, Eric A. Brewer, and Paul Gauthier. Cluster-based scalable network services. In *Proceedings of the 16th ACM Symposium on Operating System Principles*, pages 78-91, Saint-Malo, France, 1997.

[8] Sanjay Ghemawat, Howard Gobioff, and Shun-Tak Leung. The Google file system. In *19th Symposium on Operating Systems Principles*, pages 29-43, Lake George, New York, 2003.

[9] S. Gorlatch. Systematic efficient parallelization of scan and other list homomorphisms. In L. Bouge, P. Fraigniaud, A. Mignotte, and Y. Robert, editors, *Euro-Par'96. Parallel Processing, Lecture Notes in Computer Science 1124*, pages 401-408. Springer-Verlag, 1996.

[10] Jim Gray. Sort benchmark home page. http://research.microsoft.com/barc/SortBenchmark/.

[11] William Gropp, Ewing Lusk, and Anthony Skjellum. *Using MPI: Portable Parallel Programming with the Message-Passing Interface*. MIT Press, Cambridge, MA, 1999.

[12] L. Huston, R. Sukthankar, R. Wickremesinghe, M. Satyanarayanan, G. R. Ganger, E. Riedel, and A. Ailamaki. Diamond: A storage architecture for early discard in interactive search. In *Proceedings of the 2004 USENIX File and Storage Technologies FAST Conference*, April 2004.

[13] Richard E. Ladner and Michael J. Fischer. Parallel prefix computation. *Journal of the ACM*, 27(4):831-838, 1980.

[14] Michael O. Rabin. Efficient dispersal of information for security, load balancing and fault tolerance. *Journal of the ACM*, 36(2):335-348, 1989.

[15] Erik Riedel, Christos Faloutsos, Garth A. Gibson, and David Nagle. Active disks for large-scale data processing. *IEEE Computer*, pages 68-74, June 2001.

[16] Douglas Thain, Todd Tannenbaum, and Miron Livny. Distributed computing in practice: The Condor experience. *Concurrency and Computation: Practice and Experience*, 2004.

[17] L. G. Valiant. A bridging model for parallel computation. *Communications of the ACM*, 33(8):103-111, 1997.

[18] Jim Wyllie. Spsort: How to sort a terabyte quickly. http://alme1.almaden.ibm.com/cs/spsort.pdf.

## A 词频

本节包含一个程序，用于计算命令行上指定的一组输入文件中每个唯一单词的出现次数。

```cpp
#include "mapreduce/mapreduce.h"

// 用户 map 函数
class WordCounter : public Mapper {
public:
  virtual void Map (const MapInput & input) {
    const string& text = input.value();
    const int n = text.size();
    for (int i = 0; i < n; ) {
      // 跳过开头的空白字符
      while ((i < n) && isspace (text[i]))
        i++;

      // 查找单词结尾
      int start = i;
      while ((i < n) && ! isspace (text[i]))
        i++;

      if (start < i)
        Emit (text.substr(start,i-start), "1");
    }
  }
};
REGISTER_MAPPER (WordCounter);

// 用户 reduce 函数
class Adder: public Reducer {
public:
  virtual void Reduce (ReduceInput* input) {
    // 迭代所有具有相同键的条目并添加值
    int64 value = 0;
    while (!input->done()) {
      value += StringToInt(input->value());
      input->NextValue();
    }

    // 为 input->key() 发出总和
    Emit (IntToString (value));
  }
};
REGISTER_REDUCER (Adder);

int main(int argc, char** argv) {
  ParseCommandLineFlags (argc, argv);

  MapReduceSpecification spec;

  // 将输入文件列表存储到 "spec" 中
  for (int i = 1; i < argc; i++) {
    MapReduceInput input = spec.add_input();
    input->set_format("text");
    input->set_filepattern (argv[i]);
    input->set_mapper_class("WordCounter");
  }

  // 指定输出文件：
  // /gfs/test/freq-00000-of-00100
  // /gfs/test/freq-00001-of-00100
  // ...
  MapReduceOutput* out = spec.output();
  out->set_filebase("/gfs/test/freq");
  out->set_num_tasks (100);
  out->set_format("text");
  out->set_reducer_class("Adder");

  // 可选：在 map 任务中进行部分求和以节省网络带宽
  out->set_combiner_class("Adder");

  // 调优参数：最多使用 2000 台机器，每个任务 100 MB 内存
  spec.set_machines (2000);
  spec.set_map_megabytes (100);
  spec.set_reduce_megabytes (100);

  // 现在运行它
  MapReduceResult result;
  if (!MapReduce (spec, &result)) abort();

  // 完成：“result”结构包含有关计数器、耗时、使用的机器数量等信息。
  return 0;
}
```