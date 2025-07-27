package mr

//
// RPC 定义。
//
// 记住要将所有名称首字母大写。
//

import (
	"os"
	"time"
)
import "strconv"

// 在此处添加您的 RPC 定义。

// 获取任务的参数和回复结构体。
// TODO:踩坑记录，在 RPC 中，结构体的字段必须是导出的（首字母大写），否则 RPC 调用将无法正确工作。
type GetTaskArgs struct {
}

type GetTaskReply struct {
	// 任务类型
	TaskType TaskType
	// 任务编号
	TaskNo int
	// Map 和 Reduce 任务的输入文件，Map 任务对应一个文件，Reduce 任务对应多个文件
	Files []string
	// nReduce 任务的数量
	NReduce int
	// Wait 任务的等待时间
	WaitTime time.Duration
}

// 完成任务的参数和回复结构体。
type CompleteTaskArgs struct {
	TaskType TaskType
	TaskNo   int
}

type CompleteTaskReply struct {
}

// 为协调器在 /var/tmp 中创建一个相对唯一的 UNIX 域套接字名称。
// 不能使用当前目录，因为 Athena AFS 不支持 UNIX 域套接字。
func coordinatorSock() string {
	s := "/var/tmp/824-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
