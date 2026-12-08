//go:build fuse

package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/devmarkpro/omagrive/daemon/internal/cache"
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
		if r.URL.Path == "/drive/v3/files/drv-hello" {
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Range", "bytes 0-17/18")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(helloPayload))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             "drv-hello",
				"size":           "18",
				"headRevisionId": "rev-hello-1",
				"trashed":        false,
			})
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
						"id":             "drv-hello",
						"name":           "hello.txt",
						"mimeType":       "text/plain",
						"size":           "18",
						"headRevisionId": "rev-hello-1",
						"parents":        []string{"drv-docs"},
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

		mnt := waitDaemonMounted(t, h, mountedCh)
		if mnt != paths.MountDir {
			t.Fatalf("mounted at %q, want %q", mnt, paths.MountDir)
		}
		if expectCrawl {
			waitDaemonCrawl(t, crawlCh, 3)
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

func hijackAndCloseConn(w http.ResponseWriter) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusServiceUnavailable)
		return
	}
	conn, _, err := hj.Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

func waitDaemonMounted(t *testing.T, h *testDaemonHandle, mountedCh <-chan string) string {
	t.Helper()
	select {
	case mnt := <-mountedCh:
		return mnt
	case <-h.done:
		t.Fatalf("daemon exited early (%d): %s", h.code, h.stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for daemon mount")
	}
	return ""
}

func waitDaemonCrawl(t *testing.T, crawlCh <-chan daemonCrawlOutcome, wantInserted int) {
	t.Helper()
	select {
	case out := <-crawlCh:
		if out.err != nil || out.res.Inserted != wantInserted {
			t.Fatalf("initial crawl = (%+v, %v), want Inserted=%d", out.res, out.err, wantInserted)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for initial background crawl")
	}
}

func newSingleFileMockDrive(
	t *testing.T,
	rootID, startToken, fileID, fileName, listRev, serverRev, payload string,
	preHandler func(http.ResponseWriter, *http.Request) bool,
) *httptest.Server {
	t.Helper()
	sizeStr := strconv.Itoa(len(payload))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if preHandler != nil && preHandler(w, r) {
			return
		}
		if r.URL.Path == "/drive/v3/files/"+fileID {
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(payload))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": fileID, "size": sizeStr, "headRevisionId": serverRev, "trashed": false,
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": startToken})
		case "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID})
		case "/drive/v3/files":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{{
					"id": fileID, "name": fileName, "mimeType": "text/plain", "size": sizeStr,
					"headRevisionId": listRev,
					"parents":        []string{rootID},
					"capabilities":   map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
				}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestFUSE_InitialCrawlTransientRetryAndCancel(t *testing.T) {
	requireDaemonFUSE(t)

	startRetryDaemon := func(t *testing.T, acctID, email string, srv *httptest.Server, retryBase, retryMax time.Duration, onWait func()) (config.Paths, context.CancelFunc, *testDaemonHandle, <-chan string, <-chan daemonCrawlOutcome) {
		t.Helper()
		paths := isolateDaemonEnv(t)
		seedAuthenticatedAccount(t, paths, acctID, email)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{
			driveEndpoint:         srv.URL,
			httpClient:            srv.Client(),
			offlineBase:           5 * time.Millisecond,
			initialCrawlRetryBase: retryBase,
			initialCrawlRetryMax:  retryMax,
			onInitialCrawlRetryWait: func(delay time.Duration, err error) {
				if !errors.Is(err, drive.ErrOffline) {
					t.Errorf("retry wait err = %v, want drive.ErrOffline", err)
				}
				if delay < retryBase {
					t.Errorf("retry wait delay = %v, want >= %v", delay, retryBase)
				}
				onWait()
			},
		})
		waitDaemonMounted(t, h, mountedCh)
		return paths, cancel, h, mountedCh, crawlCh
	}

	t.Run("retries_transient_offline_then_populates_mount", func(t *testing.T) {
		var calls atomic.Int32
		srv := newSingleFileMockDrive(t, "root-retry", "tok-retry-2", "drv-ok", "retry.txt", "rev-ok-1", "rev-ok-1", "recovered\n",
			func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path == "/drive/v3/changes/startPageToken" && calls.Add(1) == 1 {
					hijackAndCloseConn(w)
					return true
				}
				return false
			},
		)

		var retryWaitCalls atomic.Int32
		paths, cancel, h, _, crawlCh := startRetryDaemon(t, "acct-retry-1", "retry@example.com", srv, 15*time.Millisecond, 30*time.Millisecond, func() {
			retryWaitCalls.Add(1)
		})

		waitDaemonCrawl(t, crawlCh, 1)
		if retryWaitCalls.Load() < 1 || calls.Load() < 2 {
			t.Fatalf("expected outer retry wait >= 1 and server calls >= 2, got retryWait=%d calls=%d", retryWaitCalls.Load(), calls.Load())
		}
		got, err := os.ReadFile(filepath.Join(paths.MountDir, "retry.txt"))
		if err != nil || string(got) != "recovered\n" {
			t.Fatalf("read retry.txt = (%q, %v)", got, err)
		}
		h.waitCleanExit(t, cancel, paths.MountDir)
	})

	t.Run("shutdown_cancels_retry_wait_promptly", func(t *testing.T) {
		srv := newSingleFileMockDrive(t, "root-cancel", "tok-cancel", "drv-none", "none.txt", "r1", "r1", "x",
			func(w http.ResponseWriter, _ *http.Request) bool {
				hijackAndCloseConn(w)
				return true
			},
		)

		retryWaitHit := make(chan struct{})
		var closedHit atomic.Bool
		paths, cancel, h, _, _ := startRetryDaemon(t, "acct-retry-cancel", "cancel@example.com", srv, 5*time.Second, 10*time.Second, func() {
			if closedHit.CompareAndSwap(false, true) {
				close(retryWaitHit)
			}
		})

		select {
		case <-retryWaitHit:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for outer initial crawl retry wait")
		}

		start := time.Now()
		h.waitCleanExit(t, cancel, paths.MountDir)
		if elapsed := time.Since(start); elapsed >= 2*time.Second {
			t.Fatalf("shutdown took %v while sleeping on 5s crawl retry backoff", elapsed)
		}
	})
}

func TestFUSE_RemoteRevisionMismatchDoesNotCache(t *testing.T) {
	requireDaemonFUSE(t)
	paths := isolateDaemonEnv(t)
	const accountID = "acct-rev-mismatch"
	seedAuthenticatedAccount(t, paths, accountID, "mismatch@example.com")

	srv := newSingleFileMockDrive(t, "root-mis", "tok-mis-1", "drv-mis", "drifted.txt", "rev-1", "rev-2", "stale-data\n", nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{
		driveEndpoint: srv.URL,
		httpClient:    srv.Client(),
	})
	waitDaemonMounted(t, h, mountedCh)
	waitDaemonCrawl(t, crawlCh, 1)

	if _, err := os.ReadFile(filepath.Join(paths.MountDir, "drifted.txt")); err == nil {
		t.Fatal("expected FUSE ReadFile to fail when remote headRevisionId drifted during download")
	}
	h.waitCleanExit(t, cancel, paths.MountDir)

	dbPath, err := paths.IndexDBPath(accountID)
	if err != nil {
		t.Fatalf("IndexDBPath: %v", err)
	}
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	var chunks int
	if qErr := st.Reader().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM chunks`).Scan(&chunks); qErr != nil || chunks != 0 {
		t.Fatalf("chunks count after drifted download = (%d, %v), want 0", chunks, qErr)
	}
}

func newMultiFileMockDrive(t *testing.T, files map[string][]byte) *httptest.Server {
	t.Helper()
	type fileMeta struct {
		ID           string          `json:"id"`
		Name         string          `json:"name"`
		MimeType     string          `json:"mimeType"`
		Parents      []string        `json:"parents"`
		Size         string          `json:"size"`
		MD5Checksum  string          `json:"md5Checksum"`
		HeadRevID    string          `json:"headRevisionId"`
		ModifiedTime string          `json:"modifiedTime"`
		Capabilities map[string]bool `json:"capabilities"`
	}
	byID := make(map[string]fileMeta, len(files))
	dataByID := make(map[string][]byte, len(files))
	var list []fileMeta
	for name, body := range files {
		id := "id-" + name
		sum := md5.Sum(body) // #nosec G401 -- matches Google Drive v3 md5Checksum
		meta := fileMeta{
			ID:           id,
			Name:         name,
			MimeType:     "application/octet-stream",
			Parents:      []string{"root-id"},
			Size:         strconv.Itoa(len(body)),
			MD5Checksum:  hex.EncodeToString(sum[:]),
			HeadRevID:    "rev-1",
			ModifiedTime: "2026-01-01T00:00:00Z",
			Capabilities: map[string]bool{"canDownload": true, "canEdit": true, "canTrash": true},
		}
		byID[id] = meta
		dataByID[id] = body
		list = append(list, meta)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-1"})
		case r.URL.Path == "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "root-id", "name": "My Drive", "mimeType": drive.MimeTypeFolder,
			})
		case r.URL.Path == "/drive/v3/files":
			_ = json.NewEncoder(w).Encode(map[string]any{"files": list})
		case strings.HasPrefix(r.URL.Path, "/drive/v3/files/"):
			id := strings.TrimPrefix(r.URL.Path, "/drive/v3/files/")
			meta, ok := byID[id]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") != "media" {
				_ = json.NewEncoder(w).Encode(meta)
				return
			}
			body := dataByID[id]
			start, end := 0, len(body)-1
			if rng := strings.TrimPrefix(r.Header.Get("Range"), "bytes="); rng != r.Header.Get("Range") {
				parts := strings.SplitN(rng, "-", 2)
				if s, err := strconv.Atoi(parts[0]); err == nil {
					start = s
				}
				if parts[1] != "" {
					if e, err := strconv.Atoi(parts[1]); err == nil && e < len(body) {
						end = e
					}
				}
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(body)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(body[start : end+1])
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func pollDaemonCond(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	if cond() {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-timer.C:
			t.Fatalf("daemon condition timed out (%s)", desc)
		case <-ticker.C:
			if cond() {
				return
			}
		}
	}
}

func TestFUSE_PinnedHydrationAndStreamingEviction(t *testing.T) {
	requireDaemonFUSE(t)

	pattern := func(n int, seed byte) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte((i*17 + int(seed)) % 251)
		}
		return b
	}
	files := map[string][]byte{
		"pinned.bin":  pattern(7*1024*1024, 1),
		"stream1.bin": pattern(3*1024*1024, 2),
		"stream2.bin": pattern(3*1024*1024, 3),
		"stream3.bin": pattern(3*1024*1024, 4),
		"open1.bin":   pattern(2*int(store.ChunkSize), 5),
		"open2.bin":   pattern(2*int(store.ChunkSize), 6),
	}
	srv := newMultiFileMockDrive(t, files)

	paths := isolateDaemonEnv(t)
	mountDir := paths.MountDir
	const acctID = "acct-m2"
	seedAuthenticatedAccount(t, paths, acctID, "m2@example.com")

	const streamLimit int64 = 6 * 1024 * 1024
	mockDG := cache.NewDiskGuard(cache.DiskGuardOptions{
		StatfsFn: func(string) (int64, error) { return 10 * 1024 * 1024 * 1024, nil },
	})

	// Phase 1: Initial crawl populates SQLite metadata for all files.
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	h1, mounted1, crawl1 := startTestDaemon(t, ctx1, cancel1, mountDir, &daemonHooks{
		driveEndpoint:     srv.URL,
		httpClient:        srv.Client(),
		cacheLimitBytes:   streamLimit,
		diskGuard:         mockDG,
		accessFlushPeriod: 35 * time.Millisecond,
	})
	waitDaemonMounted(t, h1, mounted1)
	waitDaemonCrawl(t, crawl1, len(files))
	h1.waitCleanExit(t, cancel1, mountDir)

	dbPath, err := paths.IndexDBPath(acctID)
	if err != nil {
		t.Fatalf("IndexDBPath: %v", err)
	}
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	pinnedNode, err := st.GetByDriveID(context.Background(), "id-pinned.bin")
	if err != nil {
		_ = st.Close()
		t.Fatalf("GetByDriveID(pinned): %v", err)
	}
	if err := st.SetDirectPin(context.Background(), pinnedNode.NodeID, true); err != nil {
		_ = st.Close()
		t.Fatalf("SetDirectPin: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}

	// Phase 2: Warm daemon startup hydrates pinned.bin (> cap) and bounds streamed unpinned reads.
	evCh := make(chan *cache.Evictor, 1)
	hyCh := make(chan *cache.Hydrator, 1)
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	h2, mounted2, _ := startTestDaemon(t, ctx2, cancel2, mountDir, &daemonHooks{
		driveEndpoint:     srv.URL,
		httpClient:        srv.Client(),
		cacheLimitBytes:   streamLimit,
		diskGuard:         mockDG,
		accessFlushPeriod: 35 * time.Millisecond,
		onCacheReady: func(ev *cache.Evictor, hy *cache.Hydrator) {
			evCh <- ev
			hyCh <- hy
		},
	})
	waitDaemonMounted(t, h2, mounted2)
	ev := <-evCh
	hy := <-hyCh

	pollDaemonCond(t, 10*time.Second, "startup hydration of pinned.bin", func() bool {
		st := hy.Status()
		return st.State == cache.HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
	})
	if cur, err := ev.CleanUnpinnedAllocatedBytes(context.Background()); err != nil || cur != 0 {
		t.Fatalf("CleanUnpinnedAllocatedBytes before reads = (%d, %v), want 0 (pinned is exempt)", cur, err)
	}

	for _, name := range []string{"stream1.bin", "stream2.bin", "stream3.bin"} {
		got, readErr := os.ReadFile(filepath.Join(mountDir, name))
		if readErr != nil || !bytes.Equal(got, files[name]) {
			t.Fatalf("read %s through FUSE: len=%d err=%v match=%v", name, len(got), readErr, bytes.Equal(got, files[name]))
		}
		time.Sleep(20 * time.Millisecond)
	}

	pollDaemonCond(t, 10*time.Second, "evictor enforces clean unpinned cap on closed files", func() bool {
		cur, err := ev.CleanUnpinnedAllocatedBytes(context.Background())
		return err == nil && cur > 0 && cur <= streamLimit
	})

	// Multi-handle open-file sliding window across two open 8 MiB files (> 6 MiB cap).
	fh1, err := os.Open(filepath.Join(mountDir, "open1.bin"))
	if err != nil {
		t.Fatalf("open open1.bin: %v", err)
	}
	defer func() { _ = fh1.Close() }()
	fh2, err := os.Open(filepath.Join(mountDir, "open2.bin"))
	if err != nil {
		t.Fatalf("open open2.bin: %v", err)
	}
	defer func() { _ = fh2.Close() }()

	chunkBuf := make([]byte, store.ChunkSize)
	for _, step := range []struct {
		fh   *os.File
		name string
		off  int64
	}{
		{fh1, "open1.bin", 0},
		{fh2, "open2.bin", 0},
		{fh1, "open1.bin", store.ChunkSize},
		{fh2, "open2.bin", store.ChunkSize},
	} {
		n, rErr := step.fh.ReadAt(chunkBuf, step.off)
		wantSlice := files[step.name][step.off : step.off+store.ChunkSize]
		if rErr != nil || int64(n) != store.ChunkSize || !bytes.Equal(chunkBuf[:n], wantSlice) {
			t.Fatalf("open ReadAt %s@%d = (%d, %v) match=%v", step.name, step.off, n, rErr, bytes.Equal(chunkBuf[:n], wantSlice))
		}
		time.Sleep(20 * time.Millisecond)
	}
	pollDaemonCond(t, 10*time.Second, "sliding-window hole punching bounds concurrent open files", func() bool {
		cur, err := ev.CleanUnpinnedAllocatedBytes(context.Background())
		return err == nil && cur > 0 && cur <= streamLimit
	})
	_ = fh1.Close()
	_ = fh2.Close()

	h2.waitCleanExit(t, cancel2, mountDir)

	blobsDir, err := paths.BlobsDir(acctID)
	if err != nil {
		t.Fatalf("BlobsDir: %v", err)
	}
	stCheck, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	blobsCheck, err := store.NewBlobStore(blobsDir, stCheck)
	if err != nil {
		_ = stCheck.Close()
		t.Fatalf("NewBlobStore: %v", err)
	}
	stream1Node, err := stCheck.GetByDriveID(context.Background(), "id-stream1.bin")
	if err != nil {
		_ = stCheck.Close()
		t.Fatalf("GetByDriveID(stream1): %v", err)
	}
	if ok, err := blobsCheck.HasChunk(context.Background(), stream1Node.NodeID, 0); err != nil || ok {
		_ = stCheck.Close()
		t.Fatalf("expected LRU unpinned stream1.bin to be evicted, HasChunk=(%v, %v)", ok, err)
	}
	if err := blobsCheck.VerifyFullHydrationMD5(context.Background(), pinnedNode.NodeID, pinnedNode.RemoteMD5); err != nil {
		_ = stCheck.Close()
		t.Fatalf("pinned.bin integrity check failed: %v", err)
	}
	_ = stCheck.Close()

	// Phase 3: Offline restart with Drive server shut down still serves pinned.bin intact via FUSE.
	srv.Close()
	ctx3, cancel3 := context.WithCancel(context.Background())
	defer cancel3()
	h3, mounted3, _ := startTestDaemon(t, ctx3, cancel3, mountDir, &daemonHooks{
		driveEndpoint:   srv.URL,
		cacheLimitBytes: streamLimit,
		diskGuard:       mockDG,
	})
	waitDaemonMounted(t, h3, mounted3)

	offlinePinned, err := os.ReadFile(filepath.Join(mountDir, "pinned.bin"))
	if err != nil || !bytes.Equal(offlinePinned, files["pinned.bin"]) {
		t.Fatalf("offline FUSE read of pinned.bin failed: len=%d err=%v match=%v", len(offlinePinned), err, bytes.Equal(offlinePinned, files["pinned.bin"]))
	}
	h3.waitCleanExit(t, cancel3, mountDir)
}
