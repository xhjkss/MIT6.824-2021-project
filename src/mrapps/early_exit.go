package main

//
// MapReduce 的单词计数应用程序"插件"。
//
// go build -buildmode=plugin wc_long.go
//

import (
	"strconv"
	"strings"
	"time"

	"6.824/mr"
)

// map 函数对每个输入文件调用一次。
// 这个 map 函数只是为每个文件返回 1
func Map(filename string, contents string) []mr.KeyValue {
	kva := []mr.KeyValue{}
	kva = append(kva, mr.KeyValue{filename, "1"})
	return kva
}

// reduce 函数对 map 任务生成的每个键调用一次，参数是所有 map 任务为该键创建的值的列表。
func Reduce(key string, values []string) string {
	// 一些 reduce 任务会休眠很长时间；可能是为了测试 worker 是否会意外提前退出
	if strings.Contains(key, "sherlock") || strings.Contains(key, "tom") {
		time.Sleep(time.Duration(3 * time.Second))
	}
	// 返回此文件的出现次数。
	return strconv.Itoa(len(values))
}
