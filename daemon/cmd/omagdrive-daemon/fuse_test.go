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

		mountedCh := make(chan string, 1)
		type crawlOutcome struct {
			res drive.CrawlResult
			err error
		}
		crawlCh := make(chan crawlOutcome, 1)

		hooks := &daemonHooks{
			endpoint: oauth2.Endpoint{
				AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
				TokenURL: mockDrive.URL + "/token",
			},
			driveEndpoint:     mockDrive.URL,
			httpClient:        httpClient,
			accessFlushPeriod: 50 * time.Millisecond,
			onMounted: func(mnt string) {
				mountedCh <- mnt
			},
			onInitialCrawlDone: func(res drive.CrawlResult, err error) {
				crawlCh <- crawlOutcome{res: res, err: err}
			},
		}

		var stdout, stderr bytes.Buffer
		exitCh := make(chan int, 1)
		go func() {
			exitCh <- run(ctx, nil, &stdout, &stderr, hooks)
		}()

		select {
		case mnt := <-mountedCh:
			if mnt != paths.MountDir {
				t.Fatalf("mounted at %q, want %q", mnt, paths.MountDir)
			}
		case code := <-exitCh:
			t.Fatalf("daemon exited early (%d): %s", code, stderr.String())
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatal("timed out waiting for daemon mount")
		}

		if expectCrawl {
			select {
			case out := <-crawlCh:
				if out.err != nil || out.res.Inserted != 3 {
					t.Fatalf("initial crawl = (%+v, %v), want Inserted=3", out.res, out.err)
				}
			case <-time.After(10 * time.Second):
				cancel()
				t.Fatal("timed out waiting for initial background crawl")
			}
		}

		if mounted, err := omafs.IsOmaGDriveMount(paths.MountDir); err != nil || !mounted {
			cancel()
			t.Fatalf("IsOmaGDriveMount = (%v, %v), want true", mounted, err)
		}

		gotHello, err := os.ReadFile(filepath.Join(paths.MountDir, "Docs", "hello.txt"))
		if err != nil || string(gotHello) != helloPayload {
			cancel()
			t.Fatalf("read hello.txt = (%q, %v)", gotHello, err)
		}
		gotStub, err := os.ReadFile(filepath.Join(paths.MountDir, "Plan.gdoc"))
		if err != nil || !strings.Contains(string(gotStub), "https://docs.google.com/document/d/drv-plan-doc/edit") {
			cancel()
			t.Fatalf("read Plan.gdoc = (%q, %v)", gotStub, err)
		}

		cancel()
		select {
		case code := <-exitCh:
			if code != 0 {
				t.Fatalf("daemon exit code = %d, stderr=%s", code, stderr.String())
			}
		case <-time.After(10 * time.Second):
			_, _ = omafs.UnmountStale(context.Background(), paths.MountDir)
			t.Fatal("timed out waiting for daemon shutdown")
		}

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
