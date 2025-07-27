package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "time"
import "os"
import "io/ioutil"
import "sort"
import "encoding/json"

// Map 函数返回一个 KeyValue 切片。
type KeyValue struct {
	Key   string
	Value string
}

// 用于按键排序。
type ByKey []KeyValue

// 用于按键排序。
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// 使用 ihash(key) % NReduce 来为 Map 输出的每个 KeyValue 选择 reduce 任务编号。
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go 调用此函数。
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// 您的 worker 实现在此处。
	for {
		getTaskArgs := GetTaskArgs{}
		getTaskReply := GetTaskReply{}
		ok := CallGetTask(&getTaskArgs, &getTaskReply)

		// 如果 RPC 调用失败，退出循环。
		if !ok {
			log.Fatalf("CallGetTask failed")
		}

		// 获取任务
		task := Task{
			taskType: getTaskReply.TaskType,
			taskNo:   getTaskReply.TaskNo,
			files:    getTaskReply.Files,
			waitTime: getTaskReply.WaitTime,
		}
		nReduce := getTaskReply.NReduce
		log.Printf("Received task: %v", task)
		switch task.taskType {
		// 处理 Map 任务
		case MAP_TASK:
			log.Printf("Processing Map task:%v", task)
			// 实际处理的动作
			DoMapTask(task.taskNo, task.files[0], nReduce, mapf)
			// 向协调器发送任务完成的通知
			completeTaskArgs := CompleteTaskArgs{
				TaskType: task.taskType,
				TaskNo:   task.taskNo,
			}
			completeTaskReply := CompleteTaskReply{}
			log.Printf("Complete Map task: %v", task)
			CallCompleteTask(&completeTaskArgs, &completeTaskReply)
		// 处理 Reduce 任务
		case REDUCE_TASK:
			log.Printf("Processing Reduce task:%v", task)
			// 实际处理的动作
			DoReduceTask(task.taskNo, task.files, reducef)
			// 向协调器发送任务完成的通知
			completeTaskArgs := CompleteTaskArgs{
				TaskType: task.taskType,
				TaskNo:   task.taskNo,
			}
			completeTaskReply := CompleteTaskReply{}
			log.Printf("Complete Reduce task: %v", task)
			CallCompleteTask(&completeTaskArgs, &completeTaskReply)
		// 处理 WAIT 任务
		case WAIT_TASK:
			log.Printf("Waiting for new tasks, will retry in %v", task.waitTime)
			// 等待一段时间后再次请求任务
			time.Sleep(task.waitTime)
		// 处理 COMPLETED 任务
		case COMPLETED_TASK:
			// 任务已完成，退出循环
			log.Println("All tasks completed.")
			return
		// 处理未知任务类型
		default:
			log.Fatalf("unknown task type: %v", task.taskType)
		}
	}
}

// 处理 Map 任务
func DoMapTask(taskNo int, filename string, nReduce int, mapf func(string, string) []KeyValue) {
	// 读取输入文件
	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("cannot open %v", filename)
	}
	// 读取文件内容
	content, err := ioutil.ReadAll(file)
	// 如果读取文件内容失败，记录错误并退出
	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}
	// 关闭文件
	file.Close()
	// 调用 Map 函数处理文件内容，结果是 KeyValue 切片
	kva := mapf(filename, string(content))

	// 声明 nReduce 个中间文件切片，根据 KeyValue 的哈希值将其分配到不同的文件中
	intermediateFiles := make([]*os.File, nReduce)
	// 声明中间文件的对应的 JSON 编码器
	jsonEncoders := make([]*json.Encoder, nReduce)
	// 创建 nReduce 个中间文件以及对应
	for i := 0; i < nReduce; i++ {
		// 创建中间文件，采用临时文件命名的目的是防止其他人在任务未完成时访问，任务完成后会将文件重命名
		intermediateFiles[i], err = ioutil.TempFile("", "mr-tmp*")
		if err != nil {
			log.Fatalf("cannot create temp file")
		}
		// 创建 JSON 编码器
		jsonEncoders[i] = json.NewEncoder(intermediateFiles[i])
	}

	// 将 KeyValue 切片中的每个元素编码到对应的中间文件中
	for _, kv := range kva {
		// 计算哈希值并确定对应的中间文件索引
		index := ihash(kv.Key) % nReduce
		// 将 KeyValue 编码到对应的中间文件
		err = jsonEncoders[index].Encode(&kv)
		if err != nil {
			log.Fatalf("cannot encode %v", kv)
		}
	}

	// 重命名中间文件，将其命名为 mr-out-taskNo-index
	for i := 0; i < nReduce; i++ {
		// 构造新的文件名
		filename := fmt.Sprintf("mr-%d-%d", taskNo, i)
		// 重命名临时文件为正式文件名
		err := os.Rename(intermediateFiles[i].Name(), filename)
		if err != nil {
			log.Fatalf("cannot rename %v to %v", intermediateFiles[i].Name(), filename)
		}
		log.Println("Renaming", intermediateFiles[i].Name(), "to", filename)
		// 关闭中间文件
		intermediateFiles[i].Close()
	}
}

// 处理 Reduce 任务
func DoReduceTask(taskNo int, files []string, reducef func(string, []string) string) {
	// 创建 Reduce 任务的键值对结果切片
	kva := make([]KeyValue, 0)
	// 遍历所有输入文件
	for _, filename := range files {
		// 打开输入文件
		file, err := os.Open(filename)
		if err != nil {
			log.Fatalf("cannot open %v", filename)
		}
		// 创建 JSON 解码器
		decoder := json.NewDecoder(file)
		var kv KeyValue
		// 逐个读取 KeyValue 对象并添加到结果切片中
		for decoder.Decode(&kv) == nil {
			kva = append(kva, kv)
		}
		file.Close()
	}

	// 创建一个临时文件用于存储 Reduce 结果，采用临时文件命名的目的是防止其他人在任务未完成时访问，任务完成后会将文件重命名
	outputFile, err := ioutil.TempFile("", "mr-out-tmp*")
	if err != nil {
		log.Fatalf("cannot create temp file for reduce output")
	}
	// 对结果切片按 Key 进行排序，更好地处理相同 Key 的值，执行 Reduce 函数
	sort.Sort(ByKey(kva))
	// 顺序遍历结果切片，对kva[]中的每个不同键调用Reduce函数，并将结果打印到mr-out-taskNo文件中。
	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)

		// 这是每行Reduce输出的正确格式。
		fmt.Fprintf(outputFile, "%v %v\n", kva[i].Key, output)

		i = j
	}

	// 重命名临时文件为正式的 Reduce 输出文件
	outputFilename := fmt.Sprintf("mr-out-%d", taskNo)
	err = os.Rename(outputFile.Name(), outputFilename)
	if err != nil {
		log.Fatalf("cannot rename %v to %v", outputFile.Name(), outputFilename)
	}
}

// 向协调器发起 GetTask RPC 调用
func CallGetTask(args *GetTaskArgs, reply *GetTaskReply) bool {
	// 发送 RPC 请求，等待回复。
	return call("Coordinator.GetTask", &args, &reply)
}

// 向协调器发起 CompleteTask RPC 调用
func CallCompleteTask(args *CompleteTaskArgs, reply *CompleteTaskReply) bool {
	// 发送 RPC 请求，等待回复。
	return call("Coordinator.CompleteTask", &args, &reply)
}

// 向协调器发送 RPC 请求，等待响应。
// 通常返回 true。
// 如果出现问题则返回 false。
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
