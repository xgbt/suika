package desktop

import (
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

func reveal(path string) error {
	cmd := exec.Command("explorer.exe")
	// explorer 不识别 Go 默认的整参数引号；成功时也返回非零退出码。
	cmd.SysProcAttr = &syscall.SysProcAttr{CmdLine: `explorer.exe /select,"` + path + `"`}
	return start(cmd)
}

func open(path string) error {
	file, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	verb, err := windows.UTF16PtrFromString("open")
	if err != nil {
		return err
	}
	return windows.ShellExecute(0, verb, file, nil, nil, windows.SW_SHOWNORMAL)
}
