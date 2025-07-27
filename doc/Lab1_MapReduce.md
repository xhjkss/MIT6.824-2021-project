# MapReduce 实验

### 简介

在这个实验中，你将构建一个 MapReduce 系统。你需要实现一个工作进程，它调用应用程序的 Map 和 Reduce 函数并处理文件的读写，以及一个协调器进程，它向工作进程分配任务并处理失败的工作进程。你将构建类似于 [MapReduce 论文](http://research.google.com/archive/mapreduce-osdi04.pdf) 中描述的系统。（注意：实验使用"协调器"而不是论文中的"主节点"。）

### 开始

你需要为实验[设置 Go 环境](http://nil.csail.mit.edu/6.824/2021/labs/go.html)。

你将使用 [git](https://git-scm.com/)（版本控制系统）获取初始实验软件。要了解更多关于 git 的信息，请查看 [Pro Git 书籍](https://git-scm.com/book/en/v2) 或 [git 用户手册](http://www.kernel.org/pub/software/scm/git/docs/user-manual.html)。获取 6.824 实验软件：

```
$ git clone git://g.csail.mit.edu/6.824-golabs-2021 6.824
$ cd 6.824
$ ls
Makefile src
$
```

我们在 src/main/mrsequential.go 中为你提供了一个简单的顺序 mapreduce 实现。它在单个进程中依次运行 map 和 reduce。我们还提供了几个 MapReduce 应用程序：mrapps/wc.go 中的单词计数，以及 mrapps/indexer.go 中的文本索引器。你可以按如下方式顺序运行单词计数：

```
$ cd ~/6.824
$ cd src/main
$ go build -race -buildmode=plugin ../mrapps/wc.go
$ rm mr-out*
$ go run -race mrsequential.go wc.so pg*.txt
$ more mr-out-0
A 509
ABOUT 2
ACT 8
...
```

（注意：如果你不使用 \-race 编译，你将无法使用 \-race 运行）

mrsequential.go 将其输出保存在文件 mr-out-0 中。输入来自名为 pg-xxx.txt 的文本文件。

你可以自由地从 mrsequential.go 中借用代码。你还应该查看 mrapps/wc.go 以了解 MapReduce 应用程序代码的样子。

### 你的任务

你的任务是实现一个分布式 MapReduce，由两个程序组成：协调器和工作进程。将有一个协调器进程和一个或多个并行执行的工作进程。在真实系统中，工作进程会在不同的机器上运行，但在这个实验中，你将在单台机器上运行它们。工作进程将通过 RPC 与协调器通信。每个工作进程将向协调器请求任务，从一个或多个文件中读取任务输入，执行任务，并将任务输出写入一个或多个文件。协调器应该注意到工作进程是否在合理时间内（对于此实验，使用十秒）未完成任务，并将相同任务分配给不同的工作进程。

我们为你提供了一些起始代码。协调器和工作进程的"main"例程在 main/mrcoordinator.go 和 main/mrworker.go 中；不要更改这些文件。你应该将你的实现放在 mr/coordinator.go、mr/worker.go 和 mr/rpc.go 中。

以下是如何在单词计数 MapReduce 应用程序上运行你的代码。首先，确保单词计数插件是新构建的：

```
$ go build -race -buildmode=plugin ../mrapps/wc.go
```

在主目录中，运行协调器。

```
$ rm mr-out*
$ go run -race mrcoordinator.go pg-*.txt
```

mrcoordinator.go 的 pg-\*.txt 参数是输入文件；每个文件对应一个"分片"，是一个 Map 任务的输入。\-race 标志使用 Go 的竞态检测器运行。

在一个或多个其他窗口中，运行一些工作进程：

```
$ go run -race mrworker.go wc.so
```

当工作进程和协调器完成后，查看 mr-out-\* 中的输出。当你完成实验后，输出文件的排序联合应该与顺序输出匹配，如下所示：

```
$ cat mr-out-* | sort | more
A 509
ABOUT 2
ACT 8
...
```

我们在 main/test-mr.sh 中为你提供了一个测试脚本。测试检查 wc 和 indexer MapReduce 应用程序在给定 pg-xxx.txt 文件作为输入时是否产生正确输出。测试还检查你的实现是否并行运行 Map 和 Reduce 任务，以及你的实现是否能从运行任务时崩溃的工作进程中恢复。

如果你现在运行测试脚本，它会挂起，因为协调器永远不会完成：

```
$ cd ~/6.824/src/main
$ bash test-mr.sh
*** Starting wc test.
```

你可以在 mr/coordinator.go 的 Done 函数中将 ret := false 更改为 true，这样协调器会立即退出。然后：

```
$ bash test-mr.sh
*** Starting wc test.
sort: No such file or directory
cmp: EOF on mr-wc-all
--- wc output is not the same as mr-correct-wc.txt
--- wc test: FAIL
$
```

测试脚本期望在名为 mr-out-X 的文件中看到输出，每个 reduce 任务一个文件。mr/coordinator.go 和 mr/worker.go 的空实现不会产生这些文件（或做其他任何事情），所以测试失败。

当你完成后，测试脚本输出应该如下所示：

```
$ bash test-mr.sh
*** Starting wc test.
--- wc test: PASS
*** Starting indexer test.
--- indexer test: PASS
*** Starting map parallelism test.
--- map parallelism test: PASS
*** Starting reduce parallelism test.
--- reduce parallelism test: PASS
*** Starting crash test.
--- crash test: PASS
*** PASSED ALL TESTS
$
```

你还会看到来自 Go RPC 包的一些错误，如下所示：

```
2019/12/16 13:27:09 rpc.Register: method "Done" has 1 input parameters; needs exactly three
```

忽略这些消息；将协调器注册为 [RPC 服务器](https://golang.org/src/net/rpc/server.go) 会检查其所有方法是否适合 RPC（有 3 个输入）；我们知道 Done 不是通过 RPC 调用的。

### 一些规则：

+   map 阶段应该将中间键分成 nReduce 个 reduce 任务的桶，其中 nReduce 是 main/mrcoordinator.go 传递给 MakeCoordinator() 的参数。
+   工作进程实现应该将第 X 个 reduce 任务的输出放在文件 mr-out-X 中。
+   mr-out-X 文件应该每个 Reduce 函数输出包含一行。该行应该使用 Go 的 "%v %v" 格式生成，使用键和值调用。查看 main/mrsequential.go 中注释为"这是正确格式"的行。如果你的实现偏离此格式太多，测试脚本将失败。
+   你可以修改 mr/worker.go、mr/coordinator.go 和 mr/rpc.go。你可以临时修改其他文件进行测试，但确保你的代码与原始版本一起工作；我们将使用原始版本进行测试。
+   工作进程应该将中间 Map 输出放在当前目录的文件中，工作进程稍后可以将它们作为 Reduce 任务的输入读取。
+   main/mrcoordinator.go 期望 mr/coordinator.go 实现一个 Done() 方法，当 MapReduce 作业完全完成时返回 true；此时，mrcoordinator.go 将退出。
+   当作业完全完成时，工作进程应该退出。实现这一点的一个简单方法是使用 call() 的返回值：如果工作进程无法联系协调器，它可以假设协调器已退出，因为作业已完成，所以工作进程也可以终止。根据你的设计，你可能还会发现让协调器给工作进程一个"请退出"伪任务很有帮助。

### 提示

+   开始的一种方法是修改 mr/worker.go 的 Worker() 以向协调器发送 RPC 请求任务。然后修改协调器以响应尚未开始的 map 任务的文件名。然后修改工作进程以读取该文件并调用应用程序 Map 函数，如 mrsequential.go 中所示。
+   应用程序 Map 和 Reduce 函数在运行时使用 Go 插件包从名称以 .so 结尾的文件中加载。
+   如果你更改 mr/ 目录中的任何内容，你可能需要重新构建你使用的任何 MapReduce 插件，使用类似 go build -race -buildmode=plugin ../mrapps/wc.go 的命令
+   此实验依赖于工作进程共享文件系统。当所有工作进程在同一台机器上运行时这很简单，但如果工作进程在不同机器上运行，则需要像 GFS 这样的全局文件系统。
+   中间文件的合理命名约定是 mr-X-Y，其中 X 是 Map 任务编号，Y 是 reduce 任务编号。
+   工作进程的 map 任务代码需要一种方法将中间键/值对存储在文件中，以便在 reduce 任务期间可以正确读回。一种可能性是使用 Go 的 encoding/json 包。将键/值对写入 JSON 文件：

    ```
      enc := json.NewEncoder(file)
      for _, kv := ... {
        err := enc.Encode(&kv)
    ```

    并读回这样的文件：

    ```
      dec := json.NewDecoder(file)
      for {
        var kv KeyValue
        if err := dec.Decode(&kv); err != nil {
          break
        }
        kva = append(kva, kv)
      }
    ```

+   工作进程的 map 部分可以使用 ihash(key) 函数（在 worker.go 中）为给定键选择 reduce 任务。
+   你可以从 mrsequential.go 中借用一些代码来读取 Map 输入文件，对 Map 和 Reduce 之间的中间键/值对进行排序，以及将 Reduce 输出存储在文件中。
+   协调器作为 RPC 服务器将是并发的；不要忘记锁定共享数据。
+   使用 Go 的竞态检测器，使用 go build -race 和 go run -race。test-mr.sh 默认使用竞态检测器运行测试。
+   工作进程有时需要等待，例如 reduce 不能开始直到最后一个 map 完成。一种可能性是工作进程定期向协调器请求工作，在每个请求之间使用 time.Sleep() 休眠。另一种可能性是协调器中相关的 RPC 处理程序有一个等待循环，使用 time.Sleep() 或 sync.Cond。Go 在自己的线程中为每个 RPC 运行处理程序，所以一个处理程序等待不会阻止协调器处理其他 RPC。
+   协调器无法可靠地区分崩溃的工作进程、活着但因某种原因停滞的工作进程，以及正在执行但太慢而无用的工作进程。你能做的最好的是让协调器等待一段时间，然后放弃并将任务重新分配给不同的工作进程。对于此实验，让协调器等待十秒；之后协调器应该假设工作进程已死亡（当然，它可能没有）。
+   如果你选择实现备份任务（第 3.6 节），请注意我们测试你的代码在工作进程执行任务而不崩溃时不会调度多余的任务。备份任务应该只在相对较长的时间段（例如 10 秒）后调度。
+   要测试崩溃恢复，你可以使用 mrapps/crash.go 应用程序插件。它在 Map 和 Reduce 函数中随机退出。
+   为了确保在崩溃的情况下没有人观察到部分写入的文件，MapReduce 论文提到了使用临时文件并在完全写入后原子重命名的技巧。你可以使用 ioutil.TempFile 创建临时文件，使用 os.Rename 原子重命名它。
+   test-mr.sh 在子目录 mr-tmp 中运行所有进程，所以如果出现问题并且你想查看中间或输出文件，请在那里查看。你可以修改 test-mr.sh 在失败的测试后退出，这样脚本不会继续测试（并覆盖输出文件）。
+   test-mr-many.sh 提供了一个基本脚本，用于使用超时运行 test-mr.sh（这是我们测试你的代码的方式）。它以运行测试的次数作为参数。你不应该并行运行多个 test-mr.sh 实例，因为协调器会重用相同的套接字，导致冲突。


### 无学分挑战练习

+   实现你自己的 MapReduce 应用程序（参见 mrapps/\* 中的示例），例如分布式 Grep（MapReduce 论文第 2.3 节）。
+   让你的 MapReduce 协调器和工作进程在单独的机器上运行，就像在实践中一样。你需要设置你的 RPC 通过 TCP/IP 而不是 Unix 套接字进行通信（参见 Coordinator.server() 中的注释行），并使用共享文件系统读写文件。例如，你可以 ssh 到 MIT 的多个 [Athena 集群](http://kb.mit.edu/confluence/display/istcontrib/Getting+Started+with+Athena) 机器，它们使用 [AFS](http://kb.mit.edu/confluence/display/istcontrib/AFS+at+MIT+-+An+Introduction) 共享文件；或者你可以租用几个 AWS 实例并使用 [S3](https://aws.amazon.com/s3/) 进行存储。