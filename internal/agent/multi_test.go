package agent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"meeatwork-worspace-agent-golang/internal/agent"
	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

func TestMultiServerTriggerRoutingAndPerProjectEnv(t *testing.T) {
	var (
		mu      sync.Mutex
		uploads = make(map[string]string)
		results = make(map[string]string)
		doneCh  = make(chan string, 4)
	)

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/upload"):
			body, _ := io.ReadAll(r.Body)
			parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/backup-jobs/"), "/")
			mu.Lock()
			uploads[parts[0]] = strings.TrimSpace(string(body))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/result"):
			var req protocol.ResultRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/backup-jobs/"), "/")
			mu.Lock()
			results[parts[0]] = req.Status
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			doneCh <- parts[0]
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()

	makeEntry := func(name, key, token, mode string, env map[string]string) agent.ProjectEntry {
		return agent.ProjectEntry{
			Config: config.Config{
				Name:              name,
				MonitorURL:        api.URL,
				BackupKey:         key,
				TriggerToken:      token,
				AgentMode:         mode,
				BackupCommand:     `printf "%s:%s:%s" "$BACKUP_PROJECT_NAME" "$APP_TAG" "${BACKUP_KEY:-none}" > "$BACKUP_OUTPUT_FILE"`,
				BackupFileName:    name + ".tar.gz",
				ContentType:       "application/gzip",
				StorageType:       "local",
				TmpDir:            t.TempDir(),
				CommandTimeout:    5 * time.Second,
				HeartbeatInterval: time.Minute,
				Env:               env,
			},
			Client: protocol.NewClient(api.URL, key, nil),
		}
	}

	entries := []agent.ProjectEntry{
		makeEntry("laravel", "mw_laravel", "trig_laravel", "trigger", map[string]string{"APP_TAG": "php", "BACKUP_KEY": "should-not-leak"}),
		makeEntry("strapi", "mw_strapi", "trig_strapi", "both", map[string]string{"APP_TAG": "node"}),
		makeEntry("crononly", "mw_cron", "", "self", nil),
	}

	srv := agent.NewMultiServer(entries, 0, slog.New(slog.DiscardHandler))

	// 1. Token-based routing on POST /api/backup/trigger routes to laravel.
	req := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewBufferString(`{"job_id":"job-laravel"}`))
	req.Header.Set("Authorization", "Bearer trig_laravel")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /api/backup/trigger for laravel = %d, want 202", rec.Code)
	}

	// 2. Named route POST /api/projects/strapi/trigger rejects laravel's token with 401.
	reqBad := httptest.NewRequest(http.MethodPost, "/api/projects/strapi/trigger", bytes.NewBufferString(`{"job_id":"job-bad"}`))
	reqBad.Header.Set("Authorization", "Bearer trig_laravel")
	recBad := httptest.NewRecorder()
	srv.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusUnauthorized {
		t.Fatalf("POST /api/projects/strapi/trigger with wrong token = %d, want 401", recBad.Code)
	}

	// 3. Named route POST /api/projects/crononly/trigger returns 404 (self-only mode).
	reqSelf := httptest.NewRequest(http.MethodPost, "/api/projects/crononly/trigger", bytes.NewBufferString(`{"job_id":"job-self"}`))
	reqSelf.Header.Set("Authorization", "Bearer trig_laravel")
	recSelf := httptest.NewRecorder()
	srv.ServeHTTP(recSelf, reqSelf)
	if recSelf.Code != http.StatusNotFound {
		t.Fatalf("POST /api/projects/crononly/trigger = %d, want 404", recSelf.Code)
	}

	// 4. Named route POST /api/projects/strapi/trigger accepts strapi's token with 202.
	reqStrapi := httptest.NewRequest(http.MethodPost, "/api/projects/strapi/trigger", bytes.NewBufferString(`{"job_id":"job-strapi"}`))
	reqStrapi.Header.Set("Authorization", "Bearer trig_strapi")
	recStrapi := httptest.NewRecorder()
	srv.ServeHTTP(recStrapi, reqStrapi)
	if recStrapi.Code != http.StatusAccepted {
		t.Fatalf("POST /api/projects/strapi/trigger = %d, want 202", recStrapi.Code)
	}

	for range 2 {
		select {
		case <-doneCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for triggered jobs to complete")
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if got := uploads["job-laravel"]; got != "laravel:php:none" {
		t.Errorf("laravel upload = %q, want %q", got, "laravel:php:none")
	}
	if got := uploads["job-strapi"]; got != "strapi:node:none" {
		t.Errorf("strapi upload = %q, want %q", got, "strapi:node:none")
	}
	if results["job-laravel"] != "success" || results["job-strapi"] != "success" {
		t.Errorf("results = %v, want both success", results)
	}
}

func TestMultiServerMaxConcurrentJobs(t *testing.T) {
	var (
		active     atomic.Int32
		maxActive  atomic.Int32
		completed  atomic.Int32
		doneCh     = make(chan struct{}, 2)
		markerDir  = t.TempDir()
		releaseCh  = make(chan struct{})
		firstReady = make(chan struct{}, 1)
	)

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			select {
			case firstReady <- struct{}{}:
			default:
			}
			<-releaseCh
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/upload"):
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/result"):
			active.Add(-1)
			completed.Add(1)
			w.WriteHeader(http.StatusOK)
			doneCh <- struct{}{}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()

	makeEntry := func(name, token string) agent.ProjectEntry {
		return agent.ProjectEntry{
			Config: config.Config{
				Name:              name,
				MonitorURL:        api.URL,
				BackupKey:         "key-" + name,
				TriggerToken:      token,
				AgentMode:         "trigger",
				BackupCommand:     `echo ok > "$BACKUP_OUTPUT_FILE"`,
				BackupFileName:    name + ".tar.gz",
				ContentType:       "application/gzip",
				StorageType:       "local",
				TmpDir:            markerDir,
				CommandTimeout:    5 * time.Second,
				HeartbeatInterval: time.Minute,
			},
			Client: protocol.NewClient(api.URL, "key-"+name, nil),
		}
	}

	// Limit concurrency to 1 across 2 projects.
	srv := agent.NewMultiServer([]agent.ProjectEntry{
		makeEntry("app1", "tok1"),
		makeEntry("app2", "tok2"),
	}, 1, slog.New(slog.DiscardHandler))

	for _, tc := range []struct {
		token string
		jobID string
	}{
		{"tok1", "j1"},
		{"tok2", "j2"},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewBufferString(`{"job_id":"`+tc.jobID+`"}`))
		req.Header.Set("Authorization", "Bearer "+tc.token)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("trigger %s status = %d, want 202", tc.jobID, rec.Code)
		}
	}

	<-firstReady
	time.Sleep(50 * time.Millisecond)
	if got := maxActive.Load(); got != 1 {
		close(releaseCh)
		t.Fatalf("maxActive while blocked = %d, want 1", got)
	}
	close(releaseCh)

	for range 2 {
		select {
		case <-doneCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for jobs to finish")
		}
	}
	if got := completed.Load(); got != 2 {
		t.Fatalf("completed = %d, want 2", got)
	}
	if got := maxActive.Load(); got != 1 {
		t.Fatalf("maxActive = %d, want 1", got)
	}
}

func TestRunAllMultipleProjects(t *testing.T) {
	var (
		mu      sync.Mutex
		started []string
	)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/backup-jobs/start":
			key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			started = append(started, key)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-" + key})
		case strings.HasSuffix(r.URL.Path, "/upload"):
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/result"):
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()

	makeEntry := func(name, key string) agent.ProjectEntry {
		return agent.ProjectEntry{
			Config: config.Config{
				Name:              name,
				MonitorURL:        api.URL,
				BackupKey:         key,
				BackupCommand:     `echo ok > "$BACKUP_OUTPUT_FILE"`,
				BackupFileName:    name + ".tar.gz",
				ContentType:       "application/gzip",
				StorageType:       "local",
				TmpDir:            t.TempDir(),
				CommandTimeout:    5 * time.Second,
				HeartbeatInterval: time.Minute,
			},
			Client: protocol.NewClient(api.URL, key, nil),
		}
	}

	err := agent.RunAll(context.Background(), []agent.ProjectEntry{
		makeEntry("alpha", "k-alpha"),
		makeEntry("beta", "k-beta"),
	}, 2, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("RunAll returned error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(started) != 2 {
		t.Fatalf("started = %v, want 2 jobs", started)
	}
}
