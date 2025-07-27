package main

//
// 简单的顺序执行 MapReduce。
//
// go run mrsequential.go wc.so pg*.txt
//

import "fmt"
import "6.824/mr"
import "plugin"
import "os"
import "log"
import "io/ioutil"
import "sort"

// 用于按键排序。
type ByKey []mr.KeyValue

// 用于按键排序。
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "Usage: mrsequential xxx.so inputfiles...\n")
		os.Exit(1)
	}

	mapf, reducef := loadPlugin(os.Args[1])

	//
	// 读取每个输入文件，将其传递给Map函数，累积Map的中间输出结果。
	//
	intermediate := []mr.KeyValue{}
	for _, filename := range os.Args[2:] {
		file, err := os.Open(filename)
		if err != nil {
			log.Fatalf("cannot open %v", filename)
		}
		content, err := ioutil.ReadAll(file)
		if err != nil {
			log.Fatalf("cannot read %v", filename)
		}
		file.Close()
		kva := mapf(filename, string(content))
		intermediate = append(intermediate, kva...)
	}

	//
	// 与真正的MapReduce的一个重大区别是，所有的中间数据都在一个地方，即intermediate[]中，而不是被分区到NxM个桶中。
	//

	// TODO:
	// 		1.这里的ByKey(intermediate)不是函数调用，而是将intermediate切片（类型为[]mr.KeyValue）转换为ByKey类型。
	//			1.1 ByKey是在代码中定义的类型，本质上也是[]mr.KeyValue类型的别名，具体见代码type ByKey []mr.KeyValue。
	// 		2.在Go中，要使用sort.Sort()函数，需要传入一个实现了sort.Interface接口的值。这个接口要求实现三个方法：
	//			2.1 Len()：返回集合长度
	//			2.2 Less(i, j int) bool：比较第i个和第j个元素
	//			2.3 Swap(i, j int)：交换第i个和第j个元素
	sort.Sort(ByKey(intermediate))

	oname := "mr-out-0"
	ofile, _ := os.Create(oname)

	//
	// 对intermediate[]中的每个不同键调用Reduce函数，并将结果打印到mr-out-0文件中。
	//
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)

		// 这是每行Reduce输出的正确格式。
		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)

		i = j
	}

	ofile.Close()
}

// 从插件文件加载应用程序的Map和Reduce函数
// 例如从 ../mrapps/wc.so
func loadPlugin(filename string) (func(string, string) []mr.KeyValue, func(string, []string) string) {
	p, err := plugin.Open(filename)
	if err != nil {
		log.Fatalf("cannot load plugin %v", filename)
	}
	xmapf, err := p.Lookup("Map")
	if err != nil {
		log.Fatalf("cannot find Map in %v", filename)
	}
	mapf := xmapf.(func(string, string) []mr.KeyValue)
	xreducef, err := p.Lookup("Reduce")
	if err != nil {
		log.Fatalf("cannot find Reduce in %v", filename)
	}
	reducef := xreducef.(func(string, []string) string)

	return mapf, reducef
}
