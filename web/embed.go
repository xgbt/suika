//go:build desktop

// Package web 内嵌桌面应用使用的前端构建产物（npm run build）。
package web

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var dist embed.FS

// Assets 返回以 dist 为根的静态资源。
func Assets() (fs.FS, error) {
	return fs.Sub(dist, "dist")
}
