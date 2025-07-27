package main

//
// MapReduce 的索引应用程序"插件"。
//
// go build -buildmode=plugin indexer.go
//

import "fmt"
import "6.824/mr"

import "strings"
import "unicode"
import "sort"

// Map 函数对输入的每个片段调用一次。
// 在这个框架中，key 是正在处理的文件名，value 是文件的内容。
// 返回值应该是一个 key/value 对的切片，每个都由 mr.KeyValue 表示。
func Map(document string, value string) (res []mr.KeyValue) {
	m := make(map[string]bool)
	words := strings.FieldsFunc(value, func(x rune) bool { return !unicode.IsLetter(x) })
	for _, w := range words {
		m[w] = true
	}
	for w := range m {
		kv := mr.KeyValue{w, document}
		res = append(res, kv)
	}
	return
}

// Reduce 函数对 Map 生成的每个 key 调用一次，传入该 key 的字符串值列表（合并所有输入）。
// 返回值应该是该 key 的单个输出值。
func Reduce(key string, values []string) string {
	sort.Strings(values)
	return fmt.Sprintf("%d %s", len(values), strings.Join(values, ","))
}
