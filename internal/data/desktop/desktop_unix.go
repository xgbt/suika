//go:build unix && !darwin

package desktop

import (
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
)

func reveal(path string) error {
	// dbus-send 按逗号拆分数组元素。
	uri := strings.ReplaceAll((&url.URL{Scheme: "file", Path: path}).String(), ",", "%2C")
	err := run(exec.Command("dbus-send", "--session", "--print-reply",
		"--dest=org.freedesktop.FileManager1", "/org/freedesktop/FileManager1",
		"org.freedesktop.FileManager1.ShowItems", "array:string:"+uri, "string:"))
	if err != nil {
		// 没有实现该接口的文件管理器时，退回打开所在目录。
		return open(filepath.Dir(path))
	}
	return nil
}

func open(path string) error {
	return start(exec.Command("xdg-open", path))
}
