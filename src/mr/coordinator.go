package mr

import (
	"fmt"
	"log"
)
import "net"
import "os"
import "net/rpc"
import "net/http"
import "sync"
import "time"

type SchedulePhase int

const (
	MAP_PHASE SchedulePhase = iota
	REDUCE_PHASE
	COMPLETED_PHASE
)

type Coordinator struct {
	// 您的定义在此处。
	mu      sync.Mutex
	tasks   []Task
	nReduce int
	nMap    int
	phase   SchedulePhase
}

// 在这里编写你的代码 -- 供worker调用的RPC处理程序。

// GetTask 是协调器的 RPC 方法，用于工作节点获取任务。
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == COMPLETED_PHASE {
		// TODO:
		// 	踩坑记录，这里不能使用 reply = &GetTaskReply{} 代码赋值。
		// 	因为 reply 是指针类型，直接赋值会导致原来的指针内容被覆盖，最终返回的 reply 会是空的。
		reply.TaskType = COMPLETED_TASK
		log.Println("All tasks completed, no more tasks to assign")
		return nil
	}

	// 检查是否有空闲的任务
	for i := 0; i < len(c.tasks); i++ {
		if c.tasks[i].taskStatus == IDLE {
			// 找到一个空闲的任务
			c.tasks[i].taskStatus = IN_PROGRESS
			c.tasks[i].startTime = time.Now()
			// TODO:
			// 	踩坑记录，这里不能使用 reply = &GetTaskReply{} 代码赋值。
			// 	因为 reply 是指针类型，直接赋值会导致原来的指针内容被覆盖，最终返回的 reply 会是空的。
			reply.TaskType = c.tasks[i].taskType
			reply.TaskNo = c.tasks[i].taskNo
			reply.Files = c.tasks[i].files
			reply.NReduce = c.nReduce
			log.Printf("Assigning task %v to worker\n", c.tasks[i])
			return nil
		} else if c.tasks[i].taskStatus == IN_PROGRESS {
			currentTime := time.Now()
			// 检查任务是否超时
			if currentTime.Sub(c.tasks[i].startTime) > 10*time.Second {
				log.Printf("Resending task %v to worker due to timeout\n", c.tasks[i])
				// 任务超时，重新分配
				c.tasks[i].startTime = currentTime
				// TODO:
				// 	踩坑记录，这里不能使用 reply = &GetTaskReply{} 代码赋值。
				// 	因为 reply 是指针类型，直接赋值会导致原来的指针内容被覆盖，最终返回的 reply 会是空的。
				reply.TaskType = c.tasks[i].taskType
				reply.TaskNo = c.tasks[i].taskNo
				reply.Files = c.tasks[i].files
				reply.NReduce = c.nReduce
				// 更新任务的启动时间
				c.tasks[i].startTime = currentTime
				return nil
			}
		}
	}
	// 如果没有空闲任务，返回等待状态
	// TODO:
	// 	踩坑记录，这里不能使用 reply = &GetTaskReply{} 代码赋值。
	// 	因为 reply 是指针类型，直接赋值会导致原来的指针内容被覆盖，最终返回的 reply 会是空的。
	reply.TaskType = WAIT_TASK
	// 设置等待时间为1秒
	reply.WaitTime = 1 * time.Second
	return nil
}

// CompleteTask 是协调器的 RPC 方法，用于工作节点向协调器报告任务完成情况。
func (c *Coordinator) CompleteTask(args *CompleteTaskArgs, reply *CompleteTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// 根据任务类型更新任务状态
	if c.phase == MAP_PHASE {
		// 如果协调器处于 Map 阶段，但任务类型不是 Map，则忽略该错误请求
		if args.TaskType != MAP_TASK && args.TaskType != WAIT_TASK {
			return nil
		}
		// 检查任务编号是否有效
		if args.TaskNo < 0 || args.TaskNo >= len(c.tasks) {
			return nil
		}
		// 更新任务状态为已完成
		c.tasks[args.TaskNo].taskStatus = COMPLETED
		log.Printf("Task %v completed", c.tasks[args.TaskNo])
	} else if c.phase == REDUCE_PHASE {
		// 如果协调器处于 Reduce 阶段，但任务类型不是 Reduce，则忽略该错误请求
		if args.TaskType != REDUCE_TASK && args.TaskType != WAIT_TASK {
			return nil
		}
		// 检查任务编号是否有效
		if args.TaskNo < 0 || args.TaskNo >= len(c.tasks) {
			return nil
		}
		// 更新任务状态为已完成
		c.tasks[args.TaskNo].taskStatus = COMPLETED
		log.Printf("Task %v completed", c.tasks[args.TaskNo])
	} else {
		// 如果协调器处于已完成阶段，则忽略该错误请求
		return nil
	}
	// 检查当前任务是否全部完成
	if c.CheckCurrentTasksCompleted() {
		log.Println("All tasks in current phase completed, moving to next phase")
		c.NextPhase()
	}
	return nil
}

// 检查当前任务是否全部完成，使用时需要锁定协调器
func (c *Coordinator) CheckCurrentTasksCompleted() bool {
	for _, task := range c.tasks {
		if task.taskStatus != COMPLETED {
			return false
		}
	}
	return true
}

// 当前协调器进入下一个阶段，使用时需要锁定协调器
func (c *Coordinator) NextPhase() {
	if c.phase == MAP_PHASE {
		log.Println("Map phase to Reduce phase")
		c.InitReduceTasks()
		c.phase = REDUCE_PHASE
	} else if c.phase == REDUCE_PHASE {
		log.Println("Reduce phase to Completed phase")
		c.phase = COMPLETED_PHASE
	} else {
		// 如果当前阶段不是 Map 或 Reduce，则不进行任何操作
		log.Println("Unexpected phase transition")
	}
}

// 初始化 Reduce 任务，使用时需要锁定协调器
func (c *Coordinator) InitReduceTasks() {
	log.Println("Initializing Reduce tasks")
	tasks := make([]Task, c.nReduce)
	for i := 0; i < c.nReduce; i++ {
		tasks[i] = Task{
			taskType:   REDUCE_TASK,
			taskNo:     i,
			taskStatus: IDLE,
			files:      make([]string, c.nMap),
		}
		// 为每个 Reduce 任务分配输入文件
		for j := 0; j < c.nMap; j++ {
			filename := fmt.Sprintf("mr-%d-%d", j, i)
			tasks[i].files[j] = filename
		}
	}
	c.tasks = tasks
}

// 启动一个线程，用于监听来自worker.go的RPC请求
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go 会周期性地调用Done()以确定
// 整个作业是否已经完成。
func (c *Coordinator) Done() bool {
	ret := false

	// 锁定协调器以检查当前阶段
	c.mu.Lock()
	defer c.mu.Unlock()
	// 如果当前阶段是已完成阶段，则返回 true
	if c.phase == COMPLETED_PHASE {
		ret = true
	}
	return ret
}

// 初始化协调器。
func (c *Coordinator) Init(files []string, nReduce int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	log.Println("init coordinator")

	// 初始化 map 任务
	mapTasks := make([]Task, len(files))
	for i, file := range files {
		mapTasks[i] = Task{
			taskNo:     i,
			taskType:   MAP_TASK,
			taskStatus: IDLE,
			files:      []string{file},
			// 设置等待时间为1秒
			waitTime: 1 * time.Second,
		}
	}

	// 初始化相关参数
	c.phase = MAP_PHASE
	c.tasks = mapTasks
	c.nMap = len(files)
	c.nReduce = nReduce
}

// 创建一个协调器。
// main/mrcoordinator.go 调用此函数。
// nReduce 是要使用的 reduce 任务数量。
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// 在这里编写你的代码
	c.Init(files, nReduce)

	c.server()
	return &c
}
