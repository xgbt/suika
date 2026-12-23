// Package middleware 放置 HTTP 传输层过滤器。
package middleware

import (
	"net"
	"net/http"
	"strings"
)

// LoopbackHost 在监听回环地址时拒绝其他域名的 Host，防止 DNS 重绑定。
// 监听非回环地址（如容器部署）时不做限制。
func LoopbackHost(listenAddr string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if !isLoopback(listenAddr) {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !isLoopback(r.Host) {
				http.Error(w, "forbidden host", http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func isLoopback(hostport string) bool {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		host = strings.Trim(hostport, "[]")
	}
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}
