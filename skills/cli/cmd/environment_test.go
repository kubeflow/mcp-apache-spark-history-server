package cmd

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"
	"github.com/google/go-cmp/cmp"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
)

const environmentJSON = `{
  "runtime": {"javaHome": "/opt/java", "javaVersion": "17.0.1", "scalaVersion": "2.13.17"},
  "sparkProperties": [["spark.app.name", "etl"]],
  "systemProperties": [["os.name", "Linux"]],
  "hadoopProperties": [["fs.defaultFS", "file:///"]],
  "metricsProperties": [["*.sink.servlet.path", "/metrics/json"]],
  "classpathEntries": [["/opt/spark/jars/spark-core.jar", "System Classpath"]],
  "resourceProfiles": [
    {
      "id": 0,
      "executorResources": {"memory": {"resourceName": "memory", "amount": 1024, "discoveryScript": "", "vendor": ""}},
      "taskResources": {"cpus": {"resourceName": "cpus", "amount": 1.0}}
    },
    {
      "id": 1,
      "executorResources": {
        "gpu": {"resourceName": "gpu", "amount": 2, "discoveryScript": "/opt/gpus.sh", "vendor": "nvidia.com"},
        "cores": {"resourceName": "cores", "amount": 4, "discoveryScript": "", "vendor": ""}
      },
      "taskResources": {"gpu": {"resourceName": "gpu", "amount": 0.25}, "cpus": {"resourceName": "cpus", "amount": 2.0}}
    }
  ]
}`

// environmentSectionTests lists, per --section value, the JSON field it selects
// and a line of its text output.
var environmentSectionTests = []struct {
	section, field, header string
}{
	{"runtime", "runtime", "=== Runtime ==="},
	{"spark", "sparkProperties", "=== Spark Properties ==="},
	{"system", "systemProperties", "=== System Properties ==="},
	{"hadoop", "hadoopProperties", "=== Hadoop Properties ==="},
	{"metrics", "metricsProperties", "=== Metrics Properties ==="},
	{"classpath", "classpathEntries", "=== Classpath Entries ==="},
	{"resource-profiles", "resourceProfiles", "=== Resource Profiles ==="},
}

func runEnvironment(t *testing.T, body, format, section string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	c, err := client.NewClientWithResponses(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	oldApp, oldFormat := appID, outputFmt
	t.Cleanup(func() { appID, outputFmt = oldApp, oldFormat })
	appID, outputFmt = "app-1", format

	var out bytes.Buffer
	cmd := newEnvironmentCmd()
	cmd.SetOut(&out)
	cmd.SetContext(t.Context())
	if err := getEnvironment(cmd, c, section); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestEnvironment_SectionStructuredOutput(t *testing.T) {
	var all map[string]any
	if err := json.Unmarshal([]byte(environmentJSON), &all); err != nil {
		t.Fatal(err)
	}
	decoders := map[string]func([]byte, any) error{
		"json": json.Unmarshal,
		// Decode through JSON so that numbers compare equal.
		"yaml": func(b []byte, v any) error {
			j, err := yaml.YAMLToJSON(b)
			if err != nil {
				return err
			}
			return json.Unmarshal(j, v)
		},
	}
	for format, decode := range decoders {
		check := func(t *testing.T, section string, want map[string]any) {
			var got map[string]any
			out := runEnvironment(t, environmentJSON, format, section)
			if err := decode([]byte(out), &got); err != nil {
				t.Fatalf("invalid %s: %v\n%s", format, err, out)
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		}
		t.Run(format+"/all", func(t *testing.T) { check(t, "", all) })
		for _, tt := range environmentSectionTests {
			t.Run(format+"/"+tt.section, func(t *testing.T) {
				check(t, tt.section, map[string]any{tt.field: all[tt.field]})
			})
		}
	}
}

func TestEnvironment_SectionText(t *testing.T) {
	all := runEnvironment(t, environmentJSON, "txt", "")
	for _, tt := range environmentSectionTests {
		t.Run(tt.section, func(t *testing.T) {
			if !strings.Contains(all, tt.header) {
				t.Errorf("full output is missing %q:\n%s", tt.header, all)
			}
			got := runEnvironment(t, environmentJSON, "txt", tt.section)
			if !strings.HasPrefix(got, tt.header+"\n") || strings.Count(got, "===") != 2 {
				t.Errorf("want only %q, got:\n%s", tt.header, got)
			}
		})
	}
}

func TestEnvironment_ResourceProfilesText(t *testing.T) {
	var got []string
	for line := range strings.Lines(runEnvironment(t, environmentJSON, "txt", "resource-profiles")) {
		got = append(got, strings.Join(strings.Fields(line), " "))
	}
	want := []string{
		"=== Resource Profiles ===",
		"PROFILE SCOPE RESOURCE AMOUNT DISCOVERY SCRIPT VENDOR",
		"0 executor memory 1024",
		"0 task cpus 1",
		"1 executor cores 4",
		"1 executor gpu 2 /opt/gpus.sh nvidia.com",
		"1 task cpus 2",
		"1 task gpu 0.25",
		"",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

// Spark before 3.1 has no resource profiles.
func TestEnvironment_NoResourceProfiles(t *testing.T) {
	body := `{"sparkProperties": [["spark.app.name", "etl"]]}`
	if got := runEnvironment(t, body, "txt", ""); strings.Contains(got, "Resource Profiles") {
		t.Errorf("unexpected resource profiles:\n%s", got)
	}
}

func TestEnvironment_InvalidSection(t *testing.T) {
	cmd := newEnvironmentCmd()
	cmd.PreRunE = nil
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	cmd.SetArgs([]string{"--section", "resourceProfiles"})
	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "resource-profiles") {
		t.Errorf("want an error listing the valid sections, got %v", err)
	}
}
