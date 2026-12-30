package util

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
)

func TestLatestAttemptIsTheDefault(t *testing.T) {
	const yarnApp = `{"id":"app","attempts":[{"attemptId":"9"},{"attemptId":"10"},{"attemptId":"1"}]}`
	const lookup = "/api/v1/applications/app"

	tests := []struct {
		name       string
		appID      string
		responses  map[string]string // path to body; any other path is a 404
		wantStatus int
		wantPaths  []string
	}{
		{
			name:       "no attempt given",
			appID:      "app",
			responses:  map[string]string{lookup: yarnApp, lookup + "/10/jobs": `[{"jobId":7}]`},
			wantStatus: 200,
			wantPaths:  []string{lookup + "/jobs?status=failed", lookup, lookup + "/10/jobs?status=failed"},
		},
		{
			name:       "explicit attempt",
			appID:      "app/9",
			responses:  map[string]string{lookup: yarnApp, lookup + "/9/jobs": `[]`},
			wantStatus: 200,
			wantPaths:  []string{lookup + "/9/jobs?status=failed"},
		},
		{
			name:       "explicit attempt without the resource",
			appID:      "app/9",
			responses:  map[string]string{lookup: yarnApp, lookup + "/10/jobs": `[]`},
			wantStatus: 404,
			wantPaths:  []string{lookup + "/9/jobs?status=failed", lookup},
		},
		{
			name:       "app without named attempts",
			appID:      "app",
			responses:  map[string]string{lookup: `{"id":"app","attempts":[{}]}`},
			wantStatus: 404,
			wantPaths:  []string{lookup + "/jobs?status=failed", lookup},
		},
		{
			name:       "unknown app",
			appID:      "app",
			wantStatus: 404,
			wantPaths:  []string{lookup + "/jobs?status=failed", lookup},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var paths []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				paths = append(paths, r.URL.RequestURI())
				body, ok := tt.responses[r.URL.Path]
				if !ok {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()

			cfg := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(cfg, []byte("servers:\n  local:\n    default: true\n    url: "+srv.URL+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := NewSHSClient(cfg)
			if err != nil {
				t.Fatal(err)
			}
			status := client.ListJobsParamsStatus("failed")
			resp, err := c.ListJobsWithResponse(context.Background(), tt.appID, &client.ListJobsParams{Status: &status})
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode() != tt.wantStatus {
				t.Errorf("status = %d, want %d", resp.StatusCode(), tt.wantStatus)
			}
			if !slices.Equal(paths, tt.wantPaths) {
				t.Errorf("requests = %q, want %q", paths, tt.wantPaths)
			}
		})
	}
}
