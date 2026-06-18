package ws

import (
	"net/http"
	"os"
	"testing"
)

func TestAllowedOrigins_Default(t *testing.T) {
	os.Unsetenv("WS_ALLOWED_ORIGINS")
	origins := allowedOrigins()

	defaults := []string{
		"http://localhost",
		"http://localhost:3000",
		"http://127.0.0.1:5173",
	}
	for _, o := range defaults {
		if !origins[o] {
			t.Errorf("expected default origin %q to be allowed", o)
		}
	}
	if origins["https://evil.example.com"] {
		t.Error("unexpected origin should not be in defaults")
	}
}

func TestAllowedOrigins_CustomEnv(t *testing.T) {
	os.Setenv("WS_ALLOWED_ORIGINS", "https://app.example.com, http://localhost:3000")
	defer os.Unsetenv("WS_ALLOWED_ORIGINS")

	origins := allowedOrigins()

	if !origins["https://app.example.com"] {
		t.Error("custom origin 'https://app.example.com' should be allowed")
	}
	if !origins["http://localhost:3000"] {
		t.Error("custom origin 'http://localhost:3000' should be allowed")
	}
	if origins["http://localhost"] {
		t.Error("'http://localhost' should NOT be in custom set if not specified")
	}
}

func TestCheckOrigin_Allowed(t *testing.T) {
	os.Setenv("WS_ALLOWED_ORIGINS", "https://myapp.com")
	defer os.Unsetenv("WS_ALLOWED_ORIGINS")

	req, _ := http.NewRequest("GET", "/ws", nil)
	req.Header.Set("Origin", "https://myapp.com")

	if !checkOrigin(req) {
		t.Error("expected origin 'https://myapp.com' to be allowed")
	}
}

func TestCheckOrigin_Rejected(t *testing.T) {
	os.Setenv("WS_ALLOWED_ORIGINS", "https://myapp.com")
	defer os.Unsetenv("WS_ALLOWED_ORIGINS")

	req, _ := http.NewRequest("GET", "/ws", nil)
	req.Header.Set("Origin", "https://evil.example.com")

	if checkOrigin(req) {
		t.Error("expected origin 'https://evil.example.com' to be rejected")
	}
}

func TestCheckOrigin_EmptyOriginRejected(t *testing.T) {
	os.Setenv("WS_ALLOWED_ORIGINS", "https://myapp.com")
	defer os.Unsetenv("WS_ALLOWED_ORIGINS")

	req, _ := http.NewRequest("GET", "/ws", nil)
	// No Origin header set — browser clients must send it per RFC 6455

	if checkOrigin(req) {
		t.Error("expected empty Origin header to be rejected")
	}
}

func TestNewUpgrader_CheckOriginIntegrated(t *testing.T) {
	os.Setenv("WS_ALLOWED_ORIGINS", "https://myapp.com")
	defer os.Unsetenv("WS_ALLOWED_ORIGINS")

	u := newUpgrader()

	req, _ := http.NewRequest("GET", "/ws", nil)
	req.Header.Set("Origin", "https://myapp.com")
	if !u.CheckOrigin(req) {
		t.Error("upgrader should allow configured origin")
	}

	req2, _ := http.NewRequest("GET", "/ws", nil)
	req2.Header.Set("Origin", "https://evil.example.com")
	if u.CheckOrigin(req2) {
		t.Error("upgrader should reject unconfigured origin")
	}
}
