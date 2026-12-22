package util

import (
	"cmp"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
)

const applicationsPath = "/api/v1/applications/"

// latestAttemptDoer retries a 404 with the application's latest attempt, because
// the History Server requires the attempt ID in the path when attempts are named (YARN).
type latestAttemptDoer struct {
	next client.HttpRequestDoer
}

func (d latestAttemptDoer) Do(req *http.Request) (*http.Response, error) {
	resp, err := d.next.Do(req)
	if err != nil || resp.StatusCode != http.StatusNotFound || req.Method != http.MethodGet {
		return resp, err
	}
	base, appPath, ok := strings.Cut(req.URL.Path, applicationsPath)
	if !ok {
		return resp, nil
	}
	app, resource, ok := strings.Cut(appPath, "/")
	if !ok {
		return resp, nil
	}

	attempts := d.attemptIDs(req, base+applicationsPath+app)
	requested, _, _ := strings.Cut(resource, "/")
	if len(attempts) == 0 || slices.Contains(attempts, requested) {
		return resp, nil
	}
	_ = resp.Body.Close()
	latest := slices.MaxFunc(attempts, compareAttemptIDs)
	return d.next.Do(withPath(req, base+applicationsPath+app+"/"+latest+"/"+resource))
}

// attemptIDs returns the application's named attempts, or nil if they cannot be read.
func (d latestAttemptDoer) attemptIDs(req *http.Request, path string) []string {
	lookup := withPath(req, path)
	lookup.URL.RawQuery = ""
	resp, err := d.next.Do(lookup)
	if err != nil {
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	var app client.Application
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&app) != nil {
		return nil
	}
	var ids []string
	for _, a := range Deref(app.Attempts) {
		if id := Deref(a.AttemptId); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

func withPath(req *http.Request, path string) *http.Request {
	r := req.Clone(req.Context())
	r.URL.Path, r.URL.RawPath = path, ""
	return r
}

// compareAttemptIDs orders numeric IDs by value, so that "10" comes after "9".
func compareAttemptIDs(a, b string) int {
	na, errA := strconv.Atoi(a)
	nb, errB := strconv.Atoi(b)
	if errA != nil || errB != nil {
		return strings.Compare(a, b)
	}
	return cmp.Compare(na, nb)
}
