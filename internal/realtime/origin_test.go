package realtime

import (
	"net/http/httptest"
	"testing"
)

func TestCheckOrigin(t *testing.T) {
	req := func(origin string) bool {
		r := httptest.NewRequest("GET", "/ws", nil)
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		return checkOrigin(r)
	}

	SetAllowedOrigins(nil)
	if !req("https://evil.example") {
		t.Fatal("unset list must allow all (old behavior)")
	}

	SetAllowedOrigins([]string{" https://App.example.com/ ", "http://localhost:3000"})
	t.Cleanup(func() { SetAllowedOrigins(nil) })
	if !req("https://app.example.com") || !req("http://localhost:3000") {
		t.Fatal("listed origin rejected")
	}
	if req("https://evil.example") {
		t.Fatal("unlisted origin accepted")
	}
	if !req("") {
		t.Fatal("non-browser client (no Origin) must be allowed")
	}
}
