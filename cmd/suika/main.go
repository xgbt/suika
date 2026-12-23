//go:build !desktop

package main

import (
	"flag"
	"os"

	"suika/internal/conf"

	"github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/file"
)

// flagconf 是配置文件路径的命令行参数。
var flagconf string

func init() {
	flag.StringVar(&flagconf, "conf", "./configs", "config directory (run from the project root)")
}

func main() {
	flag.Parse()
	logger := newLogger(os.Stdout)
	c := config.New(
		config.WithSource(
			file.NewSource(flagconf),
		),
	)
	defer c.Close()

	if err := c.Load(); err != nil {
		panic(err)
	}

	var bc conf.Bootstrap
	if err := c.Scan(&bc); err != nil {
		panic(err)
	}

	app, cleanup, err := wireApp(bc.Server, bc.Data, bc.Recorder, logger, nil)
	if err != nil {
		panic(err)
	}
	defer cleanup()

	// 启动应用并等待停止信号
	if err := app.Run(); err != nil {
		panic(err)
	}
}
