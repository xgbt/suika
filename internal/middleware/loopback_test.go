package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLoopbackHost(t *testing.T) {
	ok := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	tests := []struct {
		listen, host string
		want         int
	}{
		{"127.0.0.1:8000", "localhost:5173", http.StatusOK},
		{"127.0.0.1:8000", "127.0.0.1:8000", http.StatusOK},
		{"127.0.0.1:8000", "[::1]:8000", http.StatusOK},
		{"127.0.0.1:8000", "evil.example:8000", http.StatusForbidden},
		{"0.0.0.0:8000", "nas.local:8000", http.StatusOK},
		{"", "nas.local:8000", http.StatusOK},
	}
	for _, tt := range tests {
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		req.Host = tt.host
		rec := httptest.NewRecorder()
		LoopbackHost(tt.listen)(ok).ServeHTTP(rec, req)
		if rec.Code != tt.want {
			t.Errorf("listen %q host %q = %d, want %d", tt.listen, tt.host, rec.Code, tt.want)
		}
	}
}
