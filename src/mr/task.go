package mr

import "time"

// TaskType 定义任务类型
type TaskType int

const (
	MAP_TASK TaskType = iota
	REDUCE_TASK
	WAIT_TASK
	COMPLETED_TASK
)

// TaskStatus 定义任务状态
type TaskStatus int

const (
	IDLE TaskStatus = iota
	IN_PROGRESS
	COMPLETED
)

// Task 定义任务结构体
type Task struct {
	// 任务类型
	taskType TaskType
	// 任务编号
	taskNo int
	// 任务开始时间
	startTime time.Time
	// 任务状态
	taskStatus TaskStatus
	// Map 和 Reduce 任务的输入文件，Map 任务对应一个文件，Reduce 任务对应多个文件
	files []string
	// Wait 任务的等待时间
	waitTime time.Duration
}
