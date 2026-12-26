// Command storage-check checks a private profile without using real recordings.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/zhangjf108/go-storage"
)

func main() {
	file := flag.String("config", "", "存储配置 JSON 路径")
	conditional := flag.Bool("conditional", false, "校验原子防覆盖")
	flag.Parse()
	profiles, err := storage.Load(*file)
	if err != nil || profiles.Active() == "" {
		fmt.Fprintln(os.Stderr, "未找到有效的活动实例")
		os.Exit(1)
	}
	prefix := profiles.Key("")
	target, err := profiles.Resolve(prefix + "probe")
	if err != nil {
		fmt.Fprintln(os.Stderr, "实例解析失败")
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	err = target.Check(ctx, prefix, *conditional)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "存储检查失败", err)
		os.Exit(1)
	}
	fmt.Println(profiles.Active(), "存储检查通过")
}
