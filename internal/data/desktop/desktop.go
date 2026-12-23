// Package desktop 调用后端所在机器的文件管理器与默认程序。
package desktop

import (
	"bytes"
	"fmt"
	"os/exec"
	"path/filepath"
)

// Desktop 实现 biz.Desktop。
type Desktop struct{}

// Reveal 在文件管理器中定位文件。
func (Desktop) Reveal(path string) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	return reveal(abs)
}

// Open 用系统默认程序打开文件或目录。
func (Desktop) Open(path string) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	return open(abs)
}

// start 启动进程后不等待结束，仅回收。
func start(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

// run 等待命令结束，失败时带上其输出。
func run(cmd *exec.Cmd) error {
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w: %s", cmd.Args[0], err, bytes.TrimSpace(out))
	}
	return nil
}
