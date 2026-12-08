//go:build fuse

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	omafs "github.com/devmarkpro/omagrive/daemon/internal/fs"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

func requireDaemonFUSE(t *testing.T) {
	t.Helper()
	var reasons []string
	if _, err := os.Stat("/dev/fuse"); err != nil {
		reasons = append(reasons, err.Error())
	}
	if _, err := omafs.FindFusermount3(); err != nil {
		reasons = append(reasons, err.Error())
	}
	if len(reasons) > 0 {
		msg := strings.Join(reasons, "; ")
		if os.Getenv("OMAGDRIVE_REQUIRE_FUSE") == "1" {
			t.Fatalf("OMAGDRIVE_REQUIRE_FUSE=1: live FUSE unavailable: %s", msg)
		}
		t.Skipf("live FUSE unavailable: %s", msg)
	}
}

func seedAuthenticatedAccount(t *testing.T, paths config.Paths, accountID, email string) {
	t.Helper()
	mgr := config.NewManager(paths)
	if err := mgr.SaveCredentials(config.Credentials{
		ClientID:     "synthetic-daemon-cid",
		ClientSecret: "GOCSPX-synthetic-daemon-secret",
	}); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	if err := mgr.SaveToken(config.Token{
		AccessToken:  "ya29.synthetic-daemon-access",
		TokenType:    "Bearer",
		RefreshToken: "1//synthetic-daemon-refresh",
		Expiry:       time.Now().Add(time.Hour).Round(time.Second),
		AccountID:    accountID,
		AccountEmail: email,
	}); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}
	cfg := config.DefaultConfig()
	cfg.AccountID = accountID
	cfg.AccountEmail = email
	if err := mgr.SaveConfig(cfg); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}
}

type daemonCrawlOutcome struct {
	res drive.CrawlResult
	err error
}

type testDaemonHandle struct {
	done   chan struct{}
	code   int
	stdout bytes.Buffer
	stderr bytes.Buffer
}

func newTestShutdownContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}

func startTestDaemon(t *testing.T, ctx context.Context, cancel context.CancelFunc, mountDir string, hooks *daemonHooks) (*testDaemonHandle, <-chan string, <-chan daemonCrawlOutcome) {
	t.Helper()
	mountedCh := make(chan string, 1)
	crawlCh := make(chan daemonCrawlOutcome, 1)
	wrappedHooks := *hooks
	wrappedHooks.onMounted = func(mnt string) {
		mountedCh <- mnt
	}
	wrappedHooks.onInitialCrawlDone = func(res drive.CrawlResult, err error) {
		crawlCh <- daemonCrawlOutcome{res: res, err: err}
	}

	h := &testDaemonHandle{done: make(chan struct{})}
	go func() {
		defer close(h.done)
		h.code = run(ctx, nil, &h.stdout, &h.stderr, &wrappedHooks)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-h.done:
		case <-time.After(5 * time.Second):
		}
		uCtx, uCancel := newTestShutdownContext()
		defer uCancel()
		_, _ = omafs.UnmountStale(uCtx, mountDir)
	})
	return h, mountedCh, crawlCh
}

func (h *testDaemonHandle) waitCleanExit(t *testing.T, cancel context.CancelFunc, mountDir string) {
	t.Helper()
	cancel()
	select {
	case <-h.done:
		if h.code != 0 {
			t.Fatalf("daemon exit code = %d, stderr=%s", h.code, h.stderr.String())
		}
	case <-time.After(10 * time.Second):
		uCtx, uCancel := newTestShutdownContext()
		defer uCancel()
		_, _ = omafs.UnmountStale(uCtx, mountDir)
		t.Fatal("timed out waiting for daemon shutdown")
	}
}

func TestFUSE_DaemonLifecycle(t *testing.T) {
	requireDaemonFUSE(t)
	paths := isolateDaemonEnv(t)

	const (
		accountID    = "perm-daemon-fuse-1"
		rootID       = "drv-root-life"
		helloPayload = "daemon-fuse-hello\n"
	)
	seedAuthenticatedAccount(t, paths, accountID, "daemon-fuse@example.com")

	mockDrive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/drive/v3/files/drv-hello" && r.URL.Query().Get("alt") == "media" {
			w.Header().Set("Content-Range", "bytes 0-17/18")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(helloPayload))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-life-1"})
		case "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID})
		case "/drive/v3/files":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{
					{
						"id":       "drv-docs",
						"name":     "Docs",
						"mimeType": drive.MimeTypeFolder,
						"parents":  []string{rootID},
						"capabilities": map[string]bool{
							"canEdit":     true,
							"canDownload": true,
							"canTrash":    true,
						},
					},
					{
						"id":       "drv-hello",
						"name":     "hello.txt",
						"mimeType": "text/plain",
						"size":     "18",
						"parents":  []string{"drv-docs"},
						"capabilities": map[string]bool{
							"canEdit":     true,
							"canDownload": true,
							"canTrash":    true,
						},
					},
					{
						"id":          "drv-plan-doc",
						"name":        "Plan",
						"mimeType":    drive.MimeTypeDocument,
						"webViewLink": "https://docs.google.com/document/d/drv-plan-doc/edit",
						"parents":     []string{rootID},
						"capabilities": map[string]bool{
							"canEdit":     true,
							"canDownload": true,
							"canTrash":    true,
						},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockDrive.Close()

	runOnce := func(httpClient *http.Client, expectCrawl bool) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		hooks := &daemonHooks{
			endpoint: oauth2.Endpoint{
				AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
				TokenURL: mockDrive.URL + "/token",
			},
			driveEndpoint:     mockDrive.URL,
			httpClient:        httpClient,
			accessFlushPeriod: 50 * time.Millisecond,
		}
		h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, hooks)

		select {
		case mnt := <-mountedCh:
			if mnt != paths.MountDir {
				t.Fatalf("mounted at %q, want %q", mnt, paths.MountDir)
			}
		case <-h.done:
			t.Fatalf("daemon exited early (%d): %s", h.code, h.stderr.String())
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for daemon mount")
		}

		if expectCrawl {
			select {
			case out := <-crawlCh:
				if out.err != nil || out.res.Inserted != 3 {
					t.Fatalf("initial crawl = (%+v, %v), want Inserted=3", out.res, out.err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for initial background crawl")
			}
		}

		if mounted, err := omafs.IsOmaGDriveMount(paths.MountDir); err != nil || !mounted {
			t.Fatalf("IsOmaGDriveMount = (%v, %v), want true", mounted, err)
		}

		gotHello, err := os.ReadFile(filepath.Join(paths.MountDir, "Docs", "hello.txt"))
		if err != nil || string(gotHello) != helloPayload {
			t.Fatalf("read hello.txt = (%q, %v)", gotHello, err)
		}
		gotStub, err := os.ReadFile(filepath.Join(paths.MountDir, "Plan.gdoc"))
		if err != nil || !strings.Contains(string(gotStub), "https://docs.google.com/document/d/drv-plan-doc/edit") {
			t.Fatalf("read Plan.gdoc = (%q, %v)", gotStub, err)
		}

		h.waitCleanExit(t, cancel, paths.MountDir)

		if mounted, err := omafs.IsOmaGDriveMount(paths.MountDir); err != nil || mounted {
			t.Fatalf("mount still active after shutdown: (%v, %v)", mounted, err)
		}
	}

	// Phase 1: online startup -> background InitialCrawl -> stream hello.txt & stub -> clean shutdown.
	runOnce(mockDrive.Client(), true)

	// Verify DB closed cleanly and persisted start_page_token before reboot simulation.
	dbPath, err := paths.IndexDBPath(accountID)
	if err != nil {
		t.Fatalf("IndexDBPath: %v", err)
	}
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen IndexDBPath: %v", err)
	}
	ss, err := st.GetSyncState(context.Background())
	_ = st.Close()
	if err != nil || ss.StartPageToken != "tok-life-1" {
		t.Fatalf("persisted sync_state = (%+v, %v)", ss, err)
	}

	// Phase 2: restart offline -> cached tree and cached hello.txt remain readable without network.
	offlineClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(_ context.Context, network, _ string) (net.Conn, error) {
				return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("offline")}
			},
		},
	}
	runOnce(offlineClient, false)
}

func TestFUSE_InitialCrawlTransientRetryAndCancel(t *testing.T) {
	requireDaemonFUSE(t)

	t.Run("retries_transient_503_then_populates_mount", func(t *testing.T) {
		paths := isolateDaemonEnv(t)
		seedAuthenticatedAccount(t, paths, "acct-retry-1", "retry@example.com")

		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/drive/v3/changes/startPageToken":
				if calls.Add(1) == 1 {
					http.Error(w, `{"error":{"code":503,"message":"backend error"}}`, http.StatusServiceUnavailable)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-retry-2"})
			case "/drive/v3/files/root":
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "root-retry"})
			case "/drive/v3/files":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{{
						"id": "drv-ok", "name": "retry.txt", "mimeType": "text/plain", "size": "10",
						"parents":      []string{"root-retry"},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					}},
				})
			case "/drive/v3/files/drv-ok":
				w.Header().Set("Content-Range", "bytes 0-9/10")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte("recovered\n"))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{
			driveEndpoint:         srv.URL,
			httpClient:            srv.Client(),
			initialCrawlRetryBase: 10 * time.Millisecond,
			initialCrawlRetryMax:  30 * time.Millisecond,
		})

		select {
		case <-mountedCh:
		case <-h.done:
			t.Fatalf("daemon exited early (%d): %s", h.code, h.stderr.String())
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for mount")
		}
		select {
		case out := <-crawlCh:
			if out.err != nil || out.res.Inserted != 1 {
				t.Fatalf("retried crawl = (%+v, %v), want Inserted=1", out.res, out.err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for retried InitialCrawl")
		}
		if calls.Load() < 2 {
			t.Fatalf("expected retry attempt >= 2, got %d", calls.Load())
		}
		got, err := os.ReadFile(filepath.Join(paths.MountDir, "retry.txt"))
		if err != nil || string(got) != "recovered\n" {
			t.Fatalf("read retry.txt = (%q, %v)", got, err)
		}
		h.waitCleanExit(t, cancel, paths.MountDir)
	})

	t.Run("shutdown_cancels_retry_wait_promptly", func(t *testing.T) {
		paths := isolateDaemonEnv(t)
		seedAuthenticatedAccount(t, paths, "acct-retry-cancel", "cancel@example.com")

		firstHit := make(chan struct{})
		var hitCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hitCount.Add(1) == 1 {
				close(firstHit)
			}
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		h, mountedCh, _ := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{
			driveEndpoint:         srv.URL,
			httpClient:            srv.Client(),
			initialCrawlRetryBase: 5 * time.Second,
			initialCrawlRetryMax:  10 * time.Second,
		})

		select {
		case <-mountedCh:
		case <-h.done:
			t.Fatalf("daemon exited early (%d): %s", h.code, h.stderr.String())
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for mount")
		}
		select {
		case <-firstHit:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for initial crawl failure attempt")
		}

		start := time.Now()
		h.waitCleanExit(t, cancel, paths.MountDir)
		if elapsed := time.Since(start); elapsed >= 2*time.Second {
			t.Fatalf("shutdown took %v while sleeping on 5s crawl retry backoff", elapsed)
		}
	})
}
