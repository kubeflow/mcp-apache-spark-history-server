package util

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func callApps(t *testing.T, serverYAML string) error {
	t.Helper()
	cfgPath := writeTempConfig(t, "servers:\n  local:\n    default: true\n"+serverYAML)
	c, err := NewSHSClient(cfgPath)
	if err != nil {
		t.Fatalf("NewSHSClient: %v", err)
	}
	resp, err := c.ListApplicationsWithResponse(context.Background(), nil)
	if err != nil {
		return err
	}
	if resp.StatusCode() != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode())
	}
	return nil
}

func TestNewSHSClient_VerifySSL(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()

	tests := []struct {
		name    string
		yaml    string
		wantErr bool
	}{
		{name: "false skips verification", yaml: "    verify_ssl: false\n", wantErr: false},
		{name: "true verifies cert", yaml: "    verify_ssl: true\n", wantErr: true},
		{name: "omitted defaults to true", yaml: "", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := callApps(t, "    url: "+srv.URL+"\n"+tc.yaml)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected TLS verification error against self-signed server")
				}
				if !strings.Contains(err.Error(), "certificate") {
					t.Fatalf("expected certificate error, got: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("expected request to succeed, got error: %v", err)
			}
		})
	}
}

func TestNewSHSClient_Auth(t *testing.T) {
	tests := []struct {
		name      string
		authYAML  string
		wantBasic bool
		wantUser  string
		wantPass  string
		wantAuth  string
	}{
		{
			name:      "basic auth",
			authYAML:  "    auth:\n      username: alice\n      password: secret\n",
			wantBasic: true,
			wantUser:  "alice",
			wantPass:  "secret",
		},
		{
			name:     "bearer token",
			authYAML: "    auth:\n      token: my-token\n",
			wantAuth: "Bearer my-token",
		},
		{
			name:      "basic auth precedence over token",
			authYAML:  "    auth:\n      username: alice\n      password: secret\n      token: my-token\n",
			wantBasic: true,
			wantUser:  "alice",
			wantPass:  "secret",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotAuth, gotUser, gotPass string
			var hasBasic bool

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotAuth = r.Header.Get("Authorization")
				gotUser, gotPass, hasBasic = r.BasicAuth()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`[]`))
			}))
			defer srv.Close()

			if err := callApps(t, "    url: "+srv.URL+"\n"+tc.authYAML); err != nil {
				t.Fatalf("ListApplicationsWithResponse: %v", err)
			}
			if tc.wantBasic {
				if !hasBasic || gotUser != tc.wantUser || gotPass != tc.wantPass {
					t.Fatalf("expected basic auth %s/%s, got Authorization=%q (hasBasic=%v, user=%q, pass=%q)",
						tc.wantUser, tc.wantPass, gotAuth, hasBasic, gotUser, gotPass)
				}
				return
			}
			if gotAuth != tc.wantAuth {
				t.Fatalf("expected Authorization %q, got %q", tc.wantAuth, gotAuth)
			}
		})
	}
}
