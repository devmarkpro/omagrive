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
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/cache"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	omafs "github.com/devmarkpro/omagrive/daemon/internal/fs"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
	"github.com/devmarkpro/omagrive/daemon/internal/syncer"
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
	runOnce(newOfflineHTTPClient(), false)
}

func newOfflineHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(_ context.Context, network, _ string) (net.Conn, error) {
				return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("offline")}
			},
		},
	}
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

type mockDriveTreeItem struct {
	ID            string
	Name          string
	MimeType      string
	Parents       []string
	WebViewLink   string
	Body          []byte
	CanTrashFalse bool
}

type mockWireFileMeta struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	MimeType     string          `json:"mimeType"`
	Parents      []string        `json:"parents,omitempty"`
	Size         string          `json:"size,omitempty"`
	MD5Checksum  string          `json:"md5Checksum,omitempty"`
	HeadRevID    string          `json:"headRevisionId,omitempty"`
	WebViewLink  string          `json:"webViewLink,omitempty"`
	ModifiedTime string          `json:"modifiedTime"`
	Trashed      bool            `json:"trashed,omitempty"`
	Capabilities map[string]bool `json:"capabilities"`
}

type mockUploadSession struct {
	driveID  string
	isUpdate bool
	meta     mockWireFileMeta
	buf      []byte
}

type statefulMockDriveServer struct {
	srv            *httptest.Server
	mu             sync.Mutex
	byID           map[string]mockWireFileMeta
	dataByID       map[string][]byte
	sessions       map[string]*mockUploadSession
	nextID         int
	nextRev        int
	onMediaRange   func(driveID string, start, end int)
	deleteCalls    atomic.Int64
	mediaDownloads atomic.Int64
}

func buildMockWireMeta(it mockDriveTreeItem) (mockWireFileMeta, []byte) {
	mime := it.MimeType
	if mime == "" {
		mime = "application/octet-stream"
	}
	meta := mockWireFileMeta{
		ID:           it.ID,
		Name:         it.Name,
		MimeType:     mime,
		Parents:      slices.Clone(it.Parents),
		WebViewLink:  it.WebViewLink,
		ModifiedTime: "2026-01-01T00:00:00Z",
		Capabilities: map[string]bool{
			"canDownload": true,
			"canEdit":     true,
			"canTrash":    !it.CanTrashFalse,
		},
	}
	var body []byte
	if mime != drive.MimeTypeFolder && !strings.HasPrefix(mime, "application/vnd.google-apps.") {
		sum := md5.Sum(it.Body) // #nosec G401 -- matches Google Drive v3 md5Checksum
		meta.Size = strconv.Itoa(len(it.Body))
		meta.MD5Checksum = hex.EncodeToString(sum[:])
		meta.HeadRevID = "rev-1"
		body = slices.Clone(it.Body)
	}
	return meta, body
}

func (m *statefulMockDriveServer) addRemoteFile(it mockDriveTreeItem) {
	meta, body := buildMockWireMeta(it)
	m.mu.Lock()
	m.byID[it.ID] = meta
	if body != nil || (it.MimeType != drive.MimeTypeFolder && !strings.HasPrefix(it.MimeType, "application/vnd.google-apps.")) {
		m.dataByID[it.ID] = body
	}
	m.mu.Unlock()
}

func (m *statefulMockDriveServer) trashStatus(driveID string) (exists bool, trashed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	meta, ok := m.byID[driveID]
	if !ok {
		return false, false
	}
	return true, meta.Trashed
}

func (m *statefulMockDriveServer) metaByID(driveID string) (mockWireFileMeta, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	meta, ok := m.byID[driveID]
	if !ok {
		return mockWireFileMeta{}, false
	}
	meta.Parents = slices.Clone(meta.Parents)
	return meta, true
}

func (m *statefulMockDriveServer) activeNames() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.byID))
	for _, meta := range m.byID {
		if !meta.Trashed {
			out = append(out, meta.Name)
		}
	}
	slices.Sort(out)
	return out
}

func (m *statefulMockDriveServer) findByName(parentID, name string) (mockWireFileMeta, []byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, meta := range m.byID {
		if !meta.Trashed && meta.Name == name && slices.Contains(meta.Parents, parentID) {
			return meta, slices.Clone(m.dataByID[id]), true
		}
	}
	return mockWireFileMeta{}, nil, false
}

func (m *statefulMockDriveServer) dataByIDCopy(id string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.dataByID[id]
	return slices.Clone(b), ok
}

func parseMockParentQuery(q string) string {
	idx := strings.Index(q, "' in parents")
	if idx <= 0 {
		return ""
	}
	prefix := q[:idx]
	start := strings.LastIndexByte(prefix, '\'')
	if start < 0 {
		return ""
	}
	return prefix[start+1:]
}

func applyMockParentEdits(parents []string, addCSV, removeCSV string) []string {
	if removeCSV != "" {
		for _, rem := range strings.Split(removeCSV, ",") {
			rem = strings.TrimSpace(rem)
			if rem == "" {
				continue
			}
			parents = slices.DeleteFunc(parents, func(p string) bool { return p == rem })
		}
	}
	if addCSV != "" {
		for _, add := range strings.Split(addCSV, ",") {
			add = strings.TrimSpace(add)
			if add != "" && !slices.Contains(parents, add) {
				parents = append(parents, add)
			}
		}
	}
	return parents
}

func newMockDriveTreeServer(t *testing.T, rootID string, items []mockDriveTreeItem) *httptest.Server {
	t.Helper()
	return newStatefulMockDriveTreeServer(t, rootID, items).srv
}

func newStatefulMockDriveTreeServer(t *testing.T, rootID string, items []mockDriveTreeItem) *statefulMockDriveServer {
	t.Helper()
	st := &statefulMockDriveServer{
		byID:     make(map[string]mockWireFileMeta, len(items)),
		dataByID: make(map[string][]byte, len(items)),
		sessions: make(map[string]*mockUploadSession),
	}
	for _, it := range items {
		meta, body := buildMockWireMeta(it)
		st.byID[it.ID] = meta
		if body != nil {
			st.dataByID[it.ID] = body
		}
	}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete:
			st.deleteCalls.Add(1)
			http.Error(w, "files.delete forbidden by INV-DATA-01", http.StatusMethodNotAllowed)
		case r.URL.Path == "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-1"})
		case r.URL.Path == "/drive/v3/files/generateIds":
			st.mu.Lock()
			st.nextID++
			id := fmt.Sprintf("drv-gen-%d", st.nextID)
			st.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ids": []string{id}})
		case r.URL.Path == "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID, "name": "My Drive", "mimeType": drive.MimeTypeFolder})
		case (r.Method == http.MethodPost || r.Method == http.MethodPatch) && strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files"):
			var reqMeta mockWireFileMeta
			_ = json.NewDecoder(r.Body).Decode(&reqMeta)
			st.mu.Lock()
			st.nextID++
			sessPath := fmt.Sprintf("/upload/session-%d", st.nextID)
			driveID := strings.TrimPrefix(r.URL.Path, "/upload/drive/v3/files")
			driveID = strings.TrimPrefix(driveID, "/")
			isUpdate := driveID != ""
			if !isUpdate {
				if reqMeta.ID != "" {
					if _, exists := st.byID[reqMeta.ID]; exists {
						st.mu.Unlock()
						w.WriteHeader(http.StatusConflict)
						_ = json.NewEncoder(w).Encode(map[string]any{
							"error": map[string]any{"code": 409, "message": "File already exists"},
						})
						return
					}
					driveID = reqMeta.ID
				} else {
					driveID = fmt.Sprintf("drv-up-%d", st.nextID)
				}
				reqMeta.ID = driveID
			}
			st.sessions[sessPath] = &mockUploadSession{driveID: driveID, isUpdate: isUpdate, meta: reqMeta}
			st.mu.Unlock()
			w.Header().Set("Location", srv.URL+sessPath)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/upload/session-"):
			chunk, _ := io.ReadAll(r.Body)
			st.mu.Lock()
			sess, ok := st.sessions[r.URL.Path]
			if !ok {
				st.mu.Unlock()
				http.NotFound(w, r)
				return
			}
			sess.buf = append(sess.buf, chunk...)
			complete := true
			if cr := r.Header.Get("Content-Range"); cr != "" && !strings.HasPrefix(cr, "bytes */") {
				if slash := strings.LastIndex(cr, "/"); slash > 0 {
					if total, err := strconv.Atoi(cr[slash+1:]); err == nil && len(sess.buf) < total {
						complete = false
					}
				}
			}
			if !complete {
				w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", len(sess.buf)-1))
				st.mu.Unlock()
				w.WriteHeader(http.StatusPermanentRedirect)
				return
			}
			if !sess.isUpdate {
				if _, exists := st.byID[sess.driveID]; exists {
					delete(st.sessions, r.URL.Path)
					st.mu.Unlock()
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"error": map[string]any{"code": 409, "message": "File already exists"},
					})
					return
				}
			}
			st.nextRev++
			sum := md5.Sum(sess.buf) // #nosec G401 -- matches Google Drive v3 md5Checksum
			meta := st.byID[sess.driveID]
			if !sess.isUpdate {
				meta = sess.meta
				meta.ID = sess.driveID
				if meta.MimeType == "" {
					meta.MimeType = "application/octet-stream"
				}
				meta.Capabilities = map[string]bool{"canDownload": true, "canEdit": true, "canTrash": true}
			} else if sess.meta.ModifiedTime != "" {
				meta.ModifiedTime = sess.meta.ModifiedTime
			}
			if meta.ModifiedTime == "" {
				meta.ModifiedTime = "2026-01-01T00:00:00Z"
			}
			meta.Size = strconv.Itoa(len(sess.buf))
			meta.MD5Checksum = hex.EncodeToString(sum[:])
			meta.HeadRevID = fmt.Sprintf("rev-up-%d", st.nextRev)
			st.byID[sess.driveID] = meta
			st.dataByID[sess.driveID] = slices.Clone(sess.buf)
			delete(st.sessions, r.URL.Path)
			st.mu.Unlock()
			_ = json.NewEncoder(w).Encode(meta)
		case r.URL.Path == "/drive/v3/files" && r.Method == http.MethodPost:
			var reqMeta mockWireFileMeta
			if err := json.NewDecoder(r.Body).Decode(&reqMeta); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			st.mu.Lock()
			if reqMeta.ID == "" {
				st.nextID++
				reqMeta.ID = fmt.Sprintf("drv-obj-%d", st.nextID)
			}
			if reqMeta.ModifiedTime == "" {
				reqMeta.ModifiedTime = "2026-01-01T00:00:00Z"
			}
			reqMeta.Capabilities = map[string]bool{"canDownload": true, "canEdit": true, "canTrash": true}
			st.byID[reqMeta.ID] = reqMeta
			st.mu.Unlock()
			_ = json.NewEncoder(w).Encode(reqMeta)
		case r.URL.Path == "/drive/v3/files":
			parentFilter := parseMockParentQuery(r.URL.Query().Get("q"))
			st.mu.Lock()
			list := make([]mockWireFileMeta, 0, len(st.byID))
			for _, meta := range st.byID {
				if meta.Trashed {
					continue
				}
				if parentFilter != "" && !slices.Contains(meta.Parents, parentFilter) {
					continue
				}
				list = append(list, meta)
			}
			st.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"files": list})
		case strings.HasPrefix(r.URL.Path, "/drive/v3/files/") && r.Method == http.MethodPatch:
			id := strings.TrimPrefix(r.URL.Path, "/drive/v3/files/")
			var patch struct {
				Name         *string `json:"name"`
				ModifiedTime *string `json:"modifiedTime"`
				Trashed      *bool   `json:"trashed"`
			}
			_ = json.NewDecoder(r.Body).Decode(&patch)
			addParents := r.URL.Query().Get("addParents")
			removeParents := r.URL.Query().Get("removeParents")
			st.mu.Lock()
			meta, ok := st.byID[id]
			if !ok {
				st.mu.Unlock()
				http.NotFound(w, r)
				return
			}
			if patch.Name != nil {
				meta.Name = *patch.Name
			}
			if patch.ModifiedTime != nil {
				meta.ModifiedTime = *patch.ModifiedTime
			}
			if patch.Trashed != nil {
				meta.Trashed = *patch.Trashed
			}
			if addParents != "" || removeParents != "" {
				meta.Parents = applyMockParentEdits(meta.Parents, addParents, removeParents)
			}
			st.byID[id] = meta
			st.mu.Unlock()
			_ = json.NewEncoder(w).Encode(meta)
		case strings.HasPrefix(r.URL.Path, "/drive/v3/files/"):
			id := strings.TrimPrefix(r.URL.Path, "/drive/v3/files/")
			st.mu.Lock()
			meta, ok := st.byID[id]
			body := slices.Clone(st.dataByID[id])
			mediaHook := st.onMediaRange
			st.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") != "media" {
				_ = json.NewEncoder(w).Encode(meta)
				return
			}
			st.mediaDownloads.Add(1)
			if len(body) == 0 {
				w.Header().Set("Content-Type", "application/octet-stream")
				w.WriteHeader(http.StatusOK)
				return
			}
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
			if mediaHook != nil {
				mediaHook(id, start, end)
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
	st.srv = srv
	return st
}

func newMultiFileMockDrive(t *testing.T, files map[string][]byte) *httptest.Server {
	t.Helper()
	items := make([]mockDriveTreeItem, 0, len(files))
	for name, body := range files {
		items = append(items, mockDriveTreeItem{
			ID:      "id-" + name,
			Name:    name,
			Parents: []string{"root-id"},
			Body:    body,
		})
	}
	return newMockDriveTreeServer(t, "root-id", items)
}

func deterministicPattern(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*17 + int(seed)) % 251)
	}
	return b
}

func newPermissiveMockDiskGuard() *cache.DiskGuard {
	return cache.NewDiskGuard(cache.DiskGuardOptions{
		StatfsFn: func(string) (int64, error) { return 10 * 1024 * 1024 * 1024, nil },
	})
}

func statMountNodeID(t *testing.T, path string) int64 {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return int64(st.Ino)
}

func openTestStoreAndBlobs(t *testing.T, paths config.Paths, acctID string) (*store.Store, *store.BlobStore) {
	t.Helper()
	dbPath, err := paths.IndexDBPath(acctID)
	if err != nil {
		t.Fatalf("IndexDBPath: %v", err)
	}
	blobsDir, err := paths.BlobsDir(acctID)
	if err != nil {
		t.Fatalf("BlobsDir: %v", err)
	}
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	blobs, err := store.NewBlobStore(blobsDir, st)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewBlobStore: %v", err)
	}
	return st, blobs
}

func streamAndVerifyFiles(t *testing.T, mountDir string, items map[string][]byte) {
	t.Helper()
	for _, name := range slices.Sorted(maps.Keys(items)) {
		want := items[name]
		got, readErr := os.ReadFile(filepath.Join(mountDir, name))
		if readErr != nil || !bytes.Equal(got, want) {
			t.Fatalf("read %s through FUSE: len=%d err=%v match=%v", name, len(got), readErr, bytes.Equal(got, want))
		}
		time.Sleep(20 * time.Millisecond)
	}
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

type mountedCacheDaemon struct {
	ctx    context.Context
	cancel context.CancelFunc
	handle *testDaemonHandle
	crawl  <-chan daemonCrawlOutcome
	ev     *cache.Evictor
	hy     *cache.Hydrator
	pm     *cache.PinManager
}

func startCacheTestDaemon(t *testing.T, mountDir string, srv *httptest.Server, streamLimit int64, mockDG *cache.DiskGuard) *mountedCacheDaemon {
	t.Helper()
	evCh := make(chan *cache.Evictor, 1)
	hyCh := make(chan *cache.Hydrator, 1)
	pmCh := make(chan *cache.PinManager, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h, mounted, crawl := startTestDaemon(t, ctx, cancel, mountDir, &daemonHooks{
		driveEndpoint:     srv.URL,
		httpClient:        srv.Client(),
		cacheLimitBytes:   streamLimit,
		diskGuard:         mockDG,
		accessFlushPeriod: 35 * time.Millisecond,
		onCacheReady: func(ev *cache.Evictor, hy *cache.Hydrator) {
			evCh <- ev
			hyCh <- hy
		},
		onPinManagerReady: func(pm *cache.PinManager) {
			pmCh <- pm
		},
	})
	waitDaemonMounted(t, h, mounted)
	return &mountedCacheDaemon{
		ctx:    ctx,
		cancel: cancel,
		handle: h,
		crawl:  crawl,
		ev:     <-evCh,
		hy:     <-hyCh,
		pm:     <-pmCh,
	}
}

func startOfflineTestDaemon(t *testing.T, mountDir, endpoint string, streamLimit int64, mockDG *cache.DiskGuard, offlineBase time.Duration) (context.CancelFunc, *testDaemonHandle) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h, mounted, _ := startTestDaemon(t, ctx, cancel, mountDir, &daemonHooks{
		driveEndpoint:   endpoint,
		httpClient:      newOfflineHTTPClient(),
		cacheLimitBytes: streamLimit,
		diskGuard:       mockDG,
		offlineBase:     offlineBase,
	})
	waitDaemonMounted(t, h, mounted)
	return cancel, h
}

func TestFUSE_PinnedHydrationAndStreamingEviction(t *testing.T) {
	requireDaemonFUSE(t)

	files := map[string][]byte{
		"pinned.bin":  deterministicPattern(7*1024*1024, 1),
		"stream1.bin": deterministicPattern(3*1024*1024, 2),
		"stream2.bin": deterministicPattern(3*1024*1024, 3),
		"stream3.bin": deterministicPattern(3*1024*1024, 4),
		"open1.bin":   deterministicPattern(2*int(store.ChunkSize), 5),
		"open2.bin":   deterministicPattern(2*int(store.ChunkSize), 6),
	}
	srv := newMultiFileMockDrive(t, files)

	paths := isolateDaemonEnv(t)
	mountDir := paths.MountDir
	const acctID = "acct-m2"
	seedAuthenticatedAccount(t, paths, acctID, "m2@example.com")

	const streamLimit int64 = 6 * 1024 * 1024
	mockDG := newPermissiveMockDiskGuard()

	// Phase 1: Initial crawl populates SQLite metadata for all files.
	d1 := startCacheTestDaemon(t, mountDir, srv, streamLimit, mockDG)
	waitDaemonCrawl(t, d1.crawl, len(files))
	d1.handle.waitCleanExit(t, d1.cancel, mountDir)

	st, _ := openTestStoreAndBlobs(t, paths, acctID)
	defer func() { _ = st.Close() }()
	pinnedNode, err := st.GetByDriveID(context.Background(), "id-pinned.bin")
	if err != nil {
		t.Fatalf("GetByDriveID(pinned): %v", err)
	}
	if err := st.SetDirectPin(context.Background(), pinnedNode.NodeID, true); err != nil {
		t.Fatalf("SetDirectPin: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}

	// Phase 2: Warm daemon startup hydrates pinned.bin (> cap) and bounds streamed unpinned reads.
	d2 := startCacheTestDaemon(t, mountDir, srv, streamLimit, mockDG)
	pollDaemonCond(t, 10*time.Second, "startup hydration of pinned.bin", func() bool {
		st := d2.hy.Status()
		return st.State == cache.HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
	})
	if cur, err := d2.ev.CleanUnpinnedAllocatedBytes(context.Background()); err != nil || cur != 0 {
		t.Fatalf("CleanUnpinnedAllocatedBytes before reads = (%d, %v), want 0 (pinned is exempt)", cur, err)
	}

	streamAndVerifyFiles(t, mountDir, map[string][]byte{
		"stream1.bin": files["stream1.bin"],
		"stream2.bin": files["stream2.bin"],
		"stream3.bin": files["stream3.bin"],
	})

	pollDaemonCond(t, 10*time.Second, "evictor enforces clean unpinned cap on closed files", func() bool {
		cur, err := d2.ev.CleanUnpinnedAllocatedBytes(context.Background())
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
		cur, err := d2.ev.CleanUnpinnedAllocatedBytes(context.Background())
		return err == nil && cur > 0 && cur <= streamLimit
	})
	_ = fh1.Close()
	_ = fh2.Close()

	d2.handle.waitCleanExit(t, d2.cancel, mountDir)

	stCheck, blobsCheck := openTestStoreAndBlobs(t, paths, acctID)
	defer func() { _ = stCheck.Close() }()
	stream1Node, err := stCheck.GetByDriveID(context.Background(), "id-stream1.bin")
	if err != nil {
		t.Fatalf("GetByDriveID(stream1): %v", err)
	}
	if ok, err := blobsCheck.HasChunk(context.Background(), stream1Node.NodeID, 0); err != nil || ok {
		t.Fatalf("expected LRU unpinned stream1.bin to be evicted, HasChunk=(%v, %v)", ok, err)
	}
	if err := blobsCheck.VerifyFullHydrationMD5(context.Background(), pinnedNode.NodeID, pinnedNode.RemoteMD5); err != nil {
		t.Fatalf("pinned.bin integrity check failed: %v", err)
	}
	if err := stCheck.Close(); err != nil {
		t.Fatalf("stCheck.Close: %v", err)
	}

	// Phase 3: Offline restart with Drive server shut down still serves pinned.bin intact via FUSE.
	srv.Close()
	cancel3, h3 := startOfflineTestDaemon(t, mountDir, srv.URL, streamLimit, mockDG, 0)
	offlinePinned, err := os.ReadFile(filepath.Join(mountDir, "pinned.bin"))
	if err != nil || !bytes.Equal(offlinePinned, files["pinned.bin"]) {
		t.Fatalf("offline FUSE read of pinned.bin failed: len=%d err=%v match=%v", len(offlinePinned), err, bytes.Equal(offlinePinned, files["pinned.bin"]))
	}
	h3.waitCleanExit(t, cancel3, mountDir)
}

func TestFUSE_PinUnpinAndOfflineReboot(t *testing.T) {
	requireDaemonFUSE(t)

	alphaData := deterministicPattern(3*1024*1024, 11)
	betaData := deterministicPattern(5*1024*1024, 12)
	streamFiles := map[string][]byte{
		"stream1.bin": deterministicPattern(3*1024*1024, 13),
		"stream2.bin": deterministicPattern(3*1024*1024, 14),
		"stream3.bin": deterministicPattern(3*1024*1024, 15),
	}
	items := []mockDriveTreeItem{
		{ID: "id-dir-a", Name: "A", MimeType: drive.MimeTypeFolder, Parents: []string{"root-reboot"}},
		{ID: "id-dir-b", Name: "B", MimeType: drive.MimeTypeFolder, Parents: []string{"id-dir-a"}},
		{ID: "id-alpha", Name: "alpha.bin", Parents: []string{"id-dir-a"}, Body: alphaData},
		{ID: "id-doc", Name: "Doc", MimeType: drive.MimeTypeDocument, Parents: []string{"id-dir-a"}, WebViewLink: "https://docs.google.com/document/d/id-doc/edit"},
		{ID: "id-beta", Name: "beta.bin", Parents: []string{"id-dir-b"}, Body: betaData},
	}
	for name, body := range streamFiles {
		items = append(items, mockDriveTreeItem{
			ID:      "id-" + name,
			Name:    name,
			Parents: []string{"root-reboot"},
			Body:    body,
		})
	}
	srv := newMockDriveTreeServer(t, "root-reboot", items)

	paths := isolateDaemonEnv(t)
	mountDir := paths.MountDir
	const acctID = "acct-m2-reboot"
	seedAuthenticatedAccount(t, paths, acctID, "m2-reboot@example.com")

	const streamLimit int64 = 4 * 1024 * 1024
	mockDG := newPermissiveMockDiskGuard()

	d1 := startCacheTestDaemon(t, mountDir, srv, streamLimit, mockDG)
	waitDaemonCrawl(t, d1.crawl, len(items))

	dirAID := statMountNodeID(t, filepath.Join(mountDir, "A"))
	dirBID := statMountNodeID(t, filepath.Join(mountDir, "A", "B"))
	docID := statMountNodeID(t, filepath.Join(mountDir, "A", "Doc.gdoc"))

	// Workspace stub pin is a safe no-op without setting direct_pin.
	stubRes, err := d1.pm.Pin(d1.ctx, docID)
	if err != nil || !stubRes.NoOp || stubRes.QueuedHydration {
		t.Fatalf("Pin(Doc.gdoc) = (%+v, %v), want NoOp", stubRes, err)
	}

	// Pin nested folders A and A/B and wait until both alpha.bin and beta.bin hydrate.
	if _, err := d1.pm.Pin(d1.ctx, dirAID); err != nil {
		t.Fatalf("Pin(A): %v", err)
	}
	if _, err := d1.pm.Pin(d1.ctx, dirBID); err != nil {
		t.Fatalf("Pin(A/B): %v", err)
	}
	pollDaemonCond(t, 10*time.Second, "nested A and A/B hydration complete", func() bool {
		st := d1.hy.Status()
		return st.State == cache.HydrationIdle && st.HydratedFiles == 2 && st.PendingFiles == 0
	})

	// Unpin(A/B) is refused with *cache.PinnedByAncestorError naming A.
	_, unpinBErr := d1.pm.Unpin(d1.ctx, dirBID)
	var ancErr *cache.PinnedByAncestorError
	if !errors.Is(unpinBErr, cache.ErrPinnedByAncestor) || !errors.As(unpinBErr, &ancErr) ||
		ancErr.AncestorID != dirAID || ancErr.AncestorName != "A" || !strings.Contains(unpinBErr.Error(), "A") {
		t.Fatalf("Unpin(A/B) err = %v, want *cache.PinnedByAncestorError naming A", unpinBErr)
	}

	// Unpin(A) removes clean alpha.bin while keeping A/B/beta.bin pinned and intact.
	unpinARes, err := d1.pm.Unpin(d1.ctx, dirAID)
	if err != nil || unpinARes.RemovedCount != 1 || unpinARes.FreedBytes <= 0 || unpinARes.KeptPinnedCount != 1 || unpinARes.KeptDirtyCount != 0 {
		t.Fatalf("Unpin(A) = (%+v, %v), want Removed=1 KeptPinned=1", unpinARes, err)
	}

	// Heavy streaming past cache cap enforces LRU eviction without touching A/B/beta.bin (INV-DATA-02).
	streamAndVerifyFiles(t, mountDir, streamFiles)
	pollDaemonCond(t, 10*time.Second, "evictor enforces cap after heavy streaming", func() bool {
		cur, cErr := d1.ev.CleanUnpinnedAllocatedBytes(context.Background())
		return cErr == nil && cur > 0 && cur <= streamLimit
	})
	d1.handle.waitCleanExit(t, d1.cancel, mountDir)

	// Verify on-disk state between restarts: alpha.bin evicted, beta.bin intact with MD5 verified, stub unpinned.
	stCheck, blobsCheck := openTestStoreAndBlobs(t, paths, acctID)
	defer func() { _ = stCheck.Close() }()
	docNode, err := stCheck.GetByDriveID(context.Background(), "id-doc")
	if err != nil || docNode.DirectPin {
		t.Fatalf("Doc.gdoc state = (%+v, %v), want DirectPin=false", docNode, err)
	}
	alphaNode, err := stCheck.GetByDriveID(context.Background(), "id-alpha")
	if err != nil {
		t.Fatalf("GetByDriveID(alpha): %v", err)
	}
	betaNode, err := stCheck.GetByDriveID(context.Background(), "id-beta")
	if err != nil {
		t.Fatalf("GetByDriveID(beta): %v", err)
	}
	if ok, hErr := blobsCheck.HasChunk(context.Background(), alphaNode.NodeID, 0); hErr != nil || ok {
		t.Fatalf("expected unpinned alpha.bin chunk removed, HasChunk=(%v, %v)", ok, hErr)
	}
	if err := blobsCheck.VerifyFullHydrationMD5(context.Background(), betaNode.NodeID, betaNode.RemoteMD5); err != nil {
		t.Fatalf("beta.bin MD5 integrity check failed: %v", err)
	}
	if err := stCheck.Close(); err != nil {
		t.Fatalf("stCheck.Close: %v", err)
	}

	// Offline reboot: shut down mock Drive server completely and start a fresh daemon on the same state dir.
	srv.Close()
	cancel2, h2 := startOfflineTestDaemon(t, mountDir, srv.URL, streamLimit, mockDG, 5*time.Millisecond)

	gotBeta, err := os.ReadFile(filepath.Join(mountDir, "A", "B", "beta.bin"))
	if err != nil || !bytes.Equal(gotBeta, betaData) {
		t.Fatalf("offline FUSE read of A/B/beta.bin failed: len=%d err=%v match=%v", len(gotBeta), err, bytes.Equal(gotBeta, betaData))
	}
	gotDoc, err := os.ReadFile(filepath.Join(mountDir, "A", "Doc.gdoc"))
	if err != nil || !strings.Contains(string(gotDoc), "https://docs.google.com/document/d/id-doc/edit") {
		t.Fatalf("offline FUSE read of A/Doc.gdoc failed: (%q, %v)", gotDoc, err)
	}

	readStart := time.Now()
	_, alphaErr := os.ReadFile(filepath.Join(mountDir, "A", "alpha.bin"))
	elapsed := time.Since(readStart)
	if !errors.Is(alphaErr, syscall.EIO) {
		t.Fatalf("offline unhydrated A/alpha.bin err = %v, want syscall.EIO", alphaErr)
	}
	if elapsed >= time.Second {
		t.Fatalf("offline unhydrated A/alpha.bin took %v, expected prompt EIO", elapsed)
	}
	h2.waitCleanExit(t, cancel2, mountDir)
}

func TestFUSE_DaemonWriteAndUpload(t *testing.T) {
	requireDaemonFUSE(t)
	paths := isolateDaemonEnv(t)

	const (
		accountID = "acct-write-upload-1"
		rootID    = "drv-root-write"
	)
	seedAuthenticatedAccount(t, paths, accountID, "writer@example.com")

	mockSrv := newStatefulMockDriveTreeServer(t, rootID, []mockDriveTreeItem{
		{
			ID:      "drv-exist",
			Name:    "existing.txt",
			Parents: []string{rootID},
			Body:    []byte("initial-body"),
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upCh := make(chan *syncer.Uploader, 1)
	h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{
		endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: mockSrv.srv.URL + "/token",
		},
		driveEndpoint:     mockSrv.srv.URL,
		httpClient:        mockSrv.srv.Client(),
		accessFlushPeriod: 50 * time.Millisecond,
		uploadDebounce:    10 * time.Millisecond,
		onUploaderReady: func(up *syncer.Uploader) {
			upCh <- up
		},
	})
	waitDaemonMounted(t, h, mountedCh)
	up := <-upCh
	waitDaemonCrawl(t, crawlCh, 1)

	if err := os.Mkdir(filepath.Join(paths.MountDir, "CreatedDir"), 0o755); err != nil {
		t.Fatalf("Mkdir CreatedDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(paths.MountDir, "CreatedDir", "new.txt"), []byte("hello-daemon-upload"), 0o600); err != nil {
		t.Fatalf("WriteFile new.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(paths.MountDir, "existing.txt"), []byte("UPDATED-body"), 0o600); err != nil {
		t.Fatalf("WriteFile existing.txt: %v", err)
	}

	pollDaemonCond(t, 10*time.Second, "mock Drive receives created folder, created file, updated file, and local queue drains", func() bool {
		dirMeta, _, dirOK := mockSrv.findByName(rootID, "CreatedDir")
		if !dirOK || dirMeta.MimeType != drive.MimeTypeFolder {
			return false
		}
		_, newBody, newOK := mockSrv.findByName(dirMeta.ID, "new.txt")
		updBody, updOK := mockSrv.dataByIDCopy("drv-exist")
		if !newOK || string(newBody) != "hello-daemon-upload" || !updOK || string(updBody) != "UPDATED-body" {
			return false
		}
		return up.Status(ctx).PendingCount == 0
	})

	h.waitCleanExit(t, cancel, paths.MountDir)

	stCheck, _ := openTestStoreAndBlobs(t, paths, accountID)
	defer func() { _ = stCheck.Close() }()
	pending, err := stCheck.CountPendingUploads(context.Background())
	if err != nil || pending != 0 {
		t.Fatalf("CountPendingUploads after upload = (%d, %v), want 0", pending, err)
	}
	existNode, err := stCheck.GetByDriveID(context.Background(), "drv-exist")
	if err != nil || existNode.Dirty {
		t.Fatalf("existing.txt post-upload = (%+v, %v), want clean", existNode, err)
	}
}

func TestFUSE_PartialWriteAndTruncateExceedingCacheCap(t *testing.T) {
	requireDaemonFUSE(t)
	paths := isolateDaemonEnv(t)

	const (
		accountID = "acct-write-cap-1"
		rootID    = "drv-root-cap"
	)
	seedAuthenticatedAccount(t, paths, accountID, "cap@example.com")

	partOrig := deterministicPattern(2*int(store.ChunkSize), 31)
	truncOrig := deterministicPattern(2*int(store.ChunkSize), 32)
	mockSrv := newStatefulMockDriveTreeServer(t, rootID, []mockDriveTreeItem{
		{ID: "drv-part-big", Name: "part.bin", Parents: []string{rootID}, Body: partOrig},
		{ID: "drv-trunc-big", Name: "trunc.bin", Parents: []string{rootID}, Body: truncOrig},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stCh := make(chan *store.Store, 1)
	evCh := make(chan *cache.Evictor, 1)
	upCh := make(chan *syncer.Uploader, 1)
	// Cap (2 MiB) is strictly below 1 chunk (4 MiB) while both writable files are 8 MiB (2 chunks > cap).
	h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{
		endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: mockSrv.srv.URL + "/token",
		},
		driveEndpoint:     mockSrv.srv.URL,
		httpClient:        mockSrv.srv.Client(),
		cacheLimitBytes:   store.ChunkSize / 2,
		diskGuard:         newPermissiveMockDiskGuard(),
		accessFlushPeriod: 20 * time.Millisecond,
		uploadDebounce:    10 * time.Millisecond,
		onStoreReady: func(s *store.Store) {
			stCh <- s
		},
		onCacheReady: func(ev *cache.Evictor, _ *cache.Hydrator) {
			evCh <- ev
		},
		onUploaderReady: func(up *syncer.Uploader) {
			upCh <- up
		},
	})
	waitDaemonMounted(t, h, mountedCh)
	st := <-stCh
	ev := <-evCh
	up := <-upCh
	waitDaemonCrawl(t, crawlCh, 2)

	// Synchronize an eviction pass deterministically while chunk 1 is fetched after chunk 0 exceeds cap.
	var (
		partEvictChecked  atomic.Int32
		truncEvictChecked atomic.Int32
		hookMu            sync.Mutex
		hookErrs          []string
	)
	addHookErr := func(msg string) {
		hookMu.Lock()
		hookErrs = append(hookErrs, msg)
		hookMu.Unlock()
	}
	mockSrv.mu.Lock()
	mockSrv.onMediaRange = func(driveID string, start, _ int) {
		if start != int(store.ChunkSize) {
			return
		}
		switch driveID {
		case "drv-part-big":
			if !partEvictChecked.CompareAndSwap(0, 1) {
				return
			}
		case "drv-trunc-big":
			if !truncEvictChecked.CompareAndSwap(0, 1) {
				return
			}
		default:
			return
		}
		allocBefore, aErr := ev.CleanUnpinnedAllocatedBytes(ctx)
		if aErr != nil || allocBefore < store.ChunkSize {
			addHookErr(fmt.Sprintf("%s CleanUnpinnedAllocatedBytes before evict = (%d, %v), want >= %d", driveID, allocBefore, aErr, store.ChunkSize))
		}
		stats, evErr := ev.Evict(ctx)
		if evErr != nil {
			addHookErr(fmt.Sprintf("%s Evict error: %v", driveID, evErr))
		}
		if driveID == "drv-part-big" && (stats.PunchedChunks != 0 || stats.EvictedBlobs != 0) {
			addHookErr(fmt.Sprintf("drv-part-big expected 0 punched chunks / evicted blobs during write hydration, got %+v", stats))
		}
		n, gErr := st.GetByDriveID(ctx, driveID)
		if gErr != nil {
			addHookErr(fmt.Sprintf("%s GetByDriveID: %v", driveID, gErr))
			return
		}
		var chunkCnt int
		if qErr := st.Writer().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks WHERE node_id = ? AND chunk_index = 0`, n.NodeID).Scan(&chunkCnt); qErr != nil || chunkCnt != 1 {
			addHookErr(fmt.Sprintf("%s chunk 0 count after over-cap Evict = (%d, %v), want 1", driveID, chunkCnt, qErr))
		}
	}
	mockSrv.mu.Unlock()
	defer func() {
		mockSrv.mu.Lock()
		mockSrv.onMediaRange = nil
		mockSrv.mu.Unlock()
	}()

	patch := []byte("PATCHED-RANGE-OVER-CAP")
	partPath := filepath.Join(paths.MountDir, "part.bin")
	// #nosec G304 -- test writes strictly inside isolated t.TempDir() FUSE mount.
	fh, err := os.OpenFile(partPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("OpenFile O_RDWR part.bin: %v", err)
	}
	if _, err := fh.WriteAt(patch, 4096); err != nil {
		_ = fh.Close()
		t.Fatalf("partial WriteAt on >cap file failed (expected write-hydration exemption): %v", err)
	}
	if err := fh.Close(); err != nil {
		t.Fatalf("Close part.bin: %v", err)
	}

	const truncTarget = int64(6 * 1024 * 1024)
	truncPath := filepath.Join(paths.MountDir, "trunc.bin")
	if err := os.Truncate(truncPath, truncTarget); err != nil {
		t.Fatalf("non-zero Truncate on >cap file failed (expected write-hydration exemption): %v", err)
	}

	hookMu.Lock()
	gotHookErrs := append([]string(nil), hookErrs...)
	hookMu.Unlock()
	if len(gotHookErrs) > 0 {
		t.Fatalf("synchronized over-cap eviction checks failed: %s", strings.Join(gotHookErrs, "; "))
	}
	if partEvictChecked.Load() != 1 || truncEvictChecked.Load() != 1 {
		t.Fatalf("expected synchronized eviction checks to fire once per file, got part=%d trunc=%d",
			partEvictChecked.Load(), truncEvictChecked.Load())
	}

	wantPart := slices.Clone(partOrig)
	copy(wantPart[4096:], patch)
	wantTrunc := truncOrig[:truncTarget]

	gotPart, err := os.ReadFile(partPath)
	if err != nil || !bytes.Equal(gotPart, wantPart) {
		t.Fatalf("ReadFile part.bin mismatch: len=%d err=%v", len(gotPart), err)
	}
	gotTrunc, err := os.ReadFile(truncPath)
	if err != nil || !bytes.Equal(gotTrunc, wantTrunc) {
		t.Fatalf("ReadFile trunc.bin mismatch: len=%d err=%v", len(gotTrunc), err)
	}

	pollDaemonCond(t, 15*time.Second, "mock Drive receives full modified >cap uploads and queue drains cleanly", func() bool {
		b1, ok1 := mockSrv.dataByIDCopy("drv-part-big")
		b2, ok2 := mockSrv.dataByIDCopy("drv-trunc-big")
		if !ok1 || !ok2 || !bytes.Equal(b1, wantPart) || !bytes.Equal(b2, wantTrunc) {
			return false
		}
		pending, pErr := st.CountPendingUploads(ctx)
		if pErr != nil || pending != 0 {
			return false
		}
		n1, e1 := st.GetByDriveID(ctx, "drv-part-big")
		n2, e2 := st.GetByDriveID(ctx, "drv-trunc-big")
		if e1 != nil || e2 != nil || n1.Dirty || n2.Dirty {
			return false
		}
		return up.Status(ctx).PendingCount == 0
	})

	h.waitCleanExit(t, cancel, paths.MountDir)

	stCheck, _ := openTestStoreAndBlobs(t, paths, accountID)
	defer func() { _ = stCheck.Close() }()
	pending, err := stCheck.CountPendingUploads(context.Background())
	if err != nil || pending != 0 {
		t.Fatalf("CountPendingUploads after shutdown = (%d, %v), want 0", pending, err)
	}
	for _, id := range []string{"drv-part-big", "drv-trunc-big"} {
		n, gErr := stCheck.GetByDriveID(context.Background(), id)
		if gErr != nil || n.Dirty {
			t.Fatalf("%s post-shutdown node = (%+v, %v), want clean", id, n, gErr)
		}
	}
}

func isolatedToolEnv(t *testing.T) ([]string, string) {
	t.Helper()
	base := t.TempDir()
	homeDir := filepath.Join(base, "home")
	xdgData := filepath.Join(base, "xdg-data")
	xdgCfg := filepath.Join(base, "xdg-config")
	xdgState := filepath.Join(base, "xdg-state")
	xdgRuntime := filepath.Join(base, "xdg-runtime")
	for _, dir := range []string{homeDir, xdgData, xdgCfg, xdgState, xdgRuntime} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("MkdirAll %s: %v", dir, err)
		}
	}
	overrides := map[string]string{
		"HOME":            homeDir,
		"XDG_DATA_HOME":   xdgData,
		"XDG_CONFIG_HOME": xdgCfg,
		"XDG_STATE_HOME":  xdgState,
		"XDG_RUNTIME_DIR": xdgRuntime,
		"GIO_USE_VFS":     "local",
	}
	stripped := map[string]bool{
		"DBUS_SESSION_BUS_ADDRESS": true,
		"GVFS_DISABLE_FUSE":        true,
	}
	var env []string
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if _, replaced := overrides[key]; replaced || stripped[key] {
			continue
		}
		env = append(env, entry)
	}
	for k, v := range overrides {
		env = append(env, k+"="+v)
	}
	return env, xdgData
}

func requireExternalTool(t *testing.T, name string) {
	t.Helper()
	if _, err := exec.LookPath(name); err != nil {
		if os.Getenv("OMAGDRIVE_REQUIRE_FUSE") == "1" {
			t.Fatalf("OMAGDRIVE_REQUIRE_FUSE=1: required test binary %q missing: %v", name, err)
		}
		t.Skipf("test binary %q missing: %v", name, err)
	}
}

type m3FuseHarness struct {
	paths   config.Paths
	mockSrv *statefulMockDriveServer
	st      *store.Store
	up      *syncer.Uploader
	ctx     context.Context
	cancel  context.CancelFunc
	handle  *testDaemonHandle
}

func startM3FuseHarness(t *testing.T, items []mockDriveTreeItem) *m3FuseHarness {
	t.Helper()
	requireDaemonFUSE(t)

	paths := isolateDaemonEnv(t)
	seedAuthenticatedAccount(t, paths, "acct-m3", "m3@example.com")
	mockSrv := newStatefulMockDriveTreeServer(t, "root-m3", items)

	stCh := make(chan *store.Store, 1)
	upCh := make(chan *syncer.Uploader, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{
		driveEndpoint:     mockSrv.srv.URL,
		httpClient:        mockSrv.srv.Client(),
		cacheLimitBytes:   16 * 1024 * 1024,
		diskGuard:         newPermissiveMockDiskGuard(),
		accessFlushPeriod: 25 * time.Millisecond,
		uploadDebounce:    15 * time.Millisecond,
		onStoreReady: func(s *store.Store) {
			stCh <- s
		},
		onUploaderReady: func(u *syncer.Uploader) {
			upCh <- u
		},
	})
	waitDaemonMounted(t, h, mountedCh)
	st := <-stCh
	up := <-upCh
	waitDaemonCrawl(t, crawlCh, len(items))
	return &m3FuseHarness{
		paths:   paths,
		mockSrv: mockSrv,
		st:      st,
		up:      up,
		ctx:     ctx,
		cancel:  cancel,
		handle:  h,
	}
}

func TestFUSE_VimEsSavePreservesDriveIDAndToleratesENOTSUPXattr(t *testing.T) {
	requireExternalTool(t, "vim")
	m := startM3FuseHarness(t, []mockDriveTreeItem{
		{ID: "drv-vim-def", Name: "default.txt", MimeType: "text/plain", Parents: []string{"root-m3"}, Body: []byte("v1-default\n")},
		{ID: "drv-vim-bak", Name: "backup.txt", MimeType: "text/plain", Parents: []string{"root-m3"}, Body: []byte("v1-backup\n")},
	})

	defPath := filepath.Join(m.paths.MountDir, "default.txt")
	bakPath := filepath.Join(m.paths.MountDir, "backup.txt")
	beforeBak, err := m.st.LookupChild(m.ctx, store.RootNodeID, "backup.txt")
	if err != nil {
		t.Fatalf("LookupChild before vim backup save: %v", err)
	}
	if err := unix.Setxattr(defPath, "user.omagdrive.test", []byte("1"), 0); !errors.Is(err, syscall.ENOTSUP) {
		t.Fatalf("Setxattr on FUSE mount = %v, want ENOTSUP", err)
	}

	env, _ := isolatedToolEnv(t)
	runVim := func(args ...string) {
		cmdCtx, cmdCancel := context.WithTimeout(m.ctx, 20*time.Second)
		defer cmdCancel()
		// #nosec G204 -- live FUSE test invoking vim against isolated t.TempDir() mount.
		cmd := exec.CommandContext(cmdCtx, "vim", args...)
		cmd.Env = env
		cmd.Dir = t.TempDir()
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("vim %v failed (%v): %s", args, err, string(out))
		}
	}

	runVim("-u", "NONE", "-N", "-i", "NONE", "-es", "-c", "1s/v1/v2/", "-c", "wq", defPath)
	runVim("-u", "NONE", "-N", "-i", "NONE", "-es", "-c", "set backupskip= backupdir=. directory=. backup backupcopy=no", "-c", "1s/v1/v2/", "-c", "wq", bakPath)

	// Clearing backupskip= ensures Vim creates backup.txt~ under /tmp/* before we remove it.
	if _, statErr := os.Stat(bakPath + "~"); statErr != nil {
		t.Fatalf("expected vim rename-away backup %s~ to exist: %v", bakPath, statErr)
	}
	if rmErr := os.Remove(bakPath + "~"); rmErr != nil {
		t.Fatalf("remove vim backup %s~: %v", bakPath, rmErr)
	}

	pollDaemonCond(t, 15*time.Second, "vim saves upload under original Drive IDs", func() bool {
		bDef, ok1 := m.mockSrv.dataByIDCopy("drv-vim-def")
		bBak, ok2 := m.mockSrv.dataByIDCopy("drv-vim-bak")
		if !ok1 || !ok2 || string(bDef) != "v2-default\n" || string(bBak) != "v2-backup\n" {
			return false
		}
		cnt, err := m.st.CountPendingUploads(m.ctx)
		return err == nil && cnt == 0 && m.up.Status(m.ctx).PendingCount == 0
	})

	afterBak, err := m.st.LookupChild(m.ctx, store.RootNodeID, "backup.txt")
	if err != nil || afterBak.NodeID == beforeBak.NodeID || afterBak.DriveID == nil || *afterBak.DriveID != "drv-vim-bak" {
		t.Fatalf("after vim backup save = (%+v, %v), want fresh node_id != %d preserving drv-vim-bak", afterBak, err, beforeBak.NodeID)
	}
	if _, trDef := m.mockSrv.trashStatus("drv-vim-def"); trDef {
		t.Fatal("drv-vim-def must not be trashed")
	}
	if _, trBak := m.mockSrv.trashStatus("drv-vim-bak"); trBak {
		t.Fatal("drv-vim-bak must not be trashed")
	}
	if got := m.mockSrv.activeNames(); !slices.Equal(got, []string{"backup.txt", "default.txt"}) {
		t.Fatalf("active Drive names = %v, want [backup.txt default.txt] (no stray temp/backup)", got)
	}
	if m.mockSrv.deleteCalls.Load() != 0 {
		t.Fatalf("deleteCalls = %d, want 0 (INV-DATA-01)", m.mockSrv.deleteCalls.Load())
	}

	m.handle.waitCleanExit(t, m.cancel, m.paths.MountDir)
}

func TestFUSE_GioSaveAndQSaveFilePatternPreserveDriveID(t *testing.T) {
	requireExternalTool(t, "gio")
	m := startM3FuseHarness(t, []mockDriveTreeItem{
		{ID: "drv-gio", Name: "gio.txt", MimeType: "text/plain", Parents: []string{"root-m3"}, Body: []byte("gio-v1\n")},
		{ID: "drv-qt", Name: "qt.txt", MimeType: "text/plain", Parents: []string{"root-m3"}, Body: []byte("qt-v1\n")},
	})

	gioPath := filepath.Join(m.paths.MountDir, "gio.txt")
	qtPath := filepath.Join(m.paths.MountDir, "qt.txt")
	env, _ := isolatedToolEnv(t)

	cmdCtx, cmdCancel := context.WithTimeout(m.ctx, 20*time.Second)
	defer cmdCancel()
	// #nosec G204 -- live FUSE test invoking gio save against isolated t.TempDir() mount.
	cmd := exec.CommandContext(cmdCtx, "gio", "save", gioPath)
	cmd.Env = env
	cmd.Stdin = strings.NewReader("gio-v2\n")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("gio save failed (%v): %s", err, string(out))
	}

	// Simulate QSaveFile (<name>.<6chars> -> write -> close -> Rename).
	qtTmp := filepath.Join(m.paths.MountDir, "qt.txt.aB3cD4")
	// #nosec G304 -- test writes strictly inside isolated t.TempDir() FUSE mount.
	f, err := os.OpenFile(qtTmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("OpenFile QSaveFile temp: %v", err)
	}
	if _, err := f.Write([]byte("qt-v2\n")); err != nil {
		_ = f.Close()
		t.Fatalf("Write QSaveFile temp: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close QSaveFile temp: %v", err)
	}
	if err := os.Rename(qtTmp, qtPath); err != nil {
		t.Fatalf("Rename QSaveFile temp: %v", err)
	}

	pollDaemonCond(t, 15*time.Second, "gio save and QSaveFile uploads finish preserving Drive IDs", func() bool {
		bGio, ok1 := m.mockSrv.dataByIDCopy("drv-gio")
		bQt, ok2 := m.mockSrv.dataByIDCopy("drv-qt")
		if !ok1 || !ok2 || string(bGio) != "gio-v2\n" || string(bQt) != "qt-v2\n" {
			return false
		}
		cnt, err := m.st.CountPendingUploads(m.ctx)
		return err == nil && cnt == 0 && m.up.Status(m.ctx).PendingCount == 0
	})

	if dl := m.mockSrv.mediaDownloads.Load(); dl != 0 {
		t.Fatalf("mediaDownloads = %d, want 0 (no download on O_WRONLY probe or temp rename save)", dl)
	}
	if got := m.mockSrv.activeNames(); !slices.Equal(got, []string{"gio.txt", "qt.txt"}) {
		t.Fatalf("active Drive names = %v, want [gio.txt qt.txt]", got)
	}
	if m.mockSrv.deleteCalls.Load() != 0 {
		t.Fatalf("deleteCalls = %d, want 0 (INV-DATA-01)", m.mockSrv.deleteCalls.Load())
	}

	m.handle.waitCleanExit(t, m.cancel, m.paths.MountDir)
}

func TestFUSE_GioTrashZeroDownloadCanTrashAndLocalEmpty(t *testing.T) {
	requireExternalTool(t, "gio")
	m := startM3FuseHarness(t, []mockDriveTreeItem{
		{ID: "drv-big-trash", Name: "big-uncached.bin", MimeType: "application/octet-stream", Parents: []string{"root-m3"}, Body: deterministicPattern(2*1024*1024, 9)},
		{ID: "drv-dir-trash", Name: "folder-to-trash", MimeType: drive.MimeTypeFolder, Parents: []string{"root-m3"}},
		{ID: "drv-nested-trash", Name: "nested.bin", MimeType: "application/octet-stream", Parents: []string{"drv-dir-trash"}, Body: deterministicPattern(1024*1024, 11)},
		{ID: "drv-locked", Name: "locked.txt", MimeType: "text/plain", Parents: []string{"root-m3"}, Body: []byte("locked"), CanTrashFalse: true},
	})

	trashName := fmt.Sprintf(".Trash-%d", os.Getuid())
	if _, err := os.Stat(filepath.Join(m.paths.MountDir, ".Trash")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected .Trash absent, got stat err=%v", err)
	}
	trashInfo, err := os.Stat(filepath.Join(m.paths.MountDir, trashName))
	if err != nil || !trashInfo.IsDir() || trashInfo.Mode().Perm() != 0o700 {
		t.Fatalf("stat %s = (%v, %v), want 0700 dir", trashName, trashInfo, err)
	}

	env, xdgData := isolatedToolEnv(t)
	runGio := func(wantErr bool, args ...string) {
		cmdCtx, cmdCancel := context.WithTimeout(m.ctx, 20*time.Second)
		defer cmdCancel()
		// #nosec G204 -- live FUSE test invoking gio against isolated t.TempDir() mount and HOME.
		cmd := exec.CommandContext(cmdCtx, "gio", args...)
		cmd.Env = env
		out, cmdErr := cmd.CombinedOutput()
		if wantErr && cmdErr == nil {
			t.Fatalf("expected gio %v to fail, succeeded: %s", args, string(out))
		}
		if !wantErr && cmdErr != nil {
			t.Fatalf("gio %v failed (%v): %s", args, cmdErr, string(out))
		}
	}

	runGio(false, "trash", filepath.Join(m.paths.MountDir, "big-uncached.bin"))
	runGio(false, "trash", filepath.Join(m.paths.MountDir, "folder-to-trash"))
	runGio(true, "trash", filepath.Join(m.paths.MountDir, "locked.txt"))

	if dl := m.mockSrv.mediaDownloads.Load(); dl != 0 {
		t.Fatalf("mediaDownloads during gio trash = %d, want 0", dl)
	}
	if _, err := os.Stat(filepath.Join(m.paths.MountDir, "locked.txt")); err != nil {
		t.Fatalf("locked.txt should stay intact after EACCES refuse: %v", err)
	}
	if _, err := os.Stat(filepath.Join(m.paths.MountDir, trashName, "info", "locked.txt.trashinfo")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected leaked locked.txt.trashinfo after EACCES refuse: %v", err)
	}
	if _, err := os.Stat(filepath.Join(xdgData, "Trash", "files", "big-uncached.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gio trash copied cross-device to XDG_DATA_HOME/Trash: %v", err)
	}
	for _, infoName := range []string{"big-uncached.bin.trashinfo", "folder-to-trash.trashinfo"} {
		if _, err := os.Stat(filepath.Join(m.paths.MountDir, trashName, "info", infoName)); err != nil {
			t.Fatalf("missing virtual trash info %s: %v", infoName, err)
		}
	}

	// Reading virtual trashed file in .Trash-$UID/files/ returns 0 bytes with zero downloads.
	virtualBody, err := os.ReadFile(filepath.Join(m.paths.MountDir, trashName, "files", "big-uncached.bin"))
	if err != nil || len(virtualBody) != 0 || m.mockSrv.mediaDownloads.Load() != 0 {
		t.Fatalf("read virtual trash file = (len=%d, err=%v, downloads=%d), want (0, nil, 0)", len(virtualBody), err, m.mockSrv.mediaDownloads.Load())
	}

	pollDaemonCond(t, 15*time.Second, "gio trash marks Drive items trashed without deleting", func() bool {
		_, trFile := m.mockSrv.trashStatus("drv-big-trash")
		_, trDir := m.mockSrv.trashStatus("drv-dir-trash")
		_, trLocked := m.mockSrv.trashStatus("drv-locked")
		cnt, pErr := m.st.CountPendingUploads(m.ctx)
		return trFile && trDir && !trLocked && pErr == nil && cnt == 0 && m.up.Status(m.ctx).PendingCount == 0
	})

	// Empty Trash locally inside this isolated mount only (never run global `gio trash --empty` against all mounts).
	dirTrashKids, err := os.ReadDir(filepath.Join(m.paths.MountDir, trashName, "files", "folder-to-trash"))
	if err != nil || len(dirTrashKids) != 0 {
		t.Fatalf("expected virtual trashed dir empty locally, got %v (err=%v)", dirTrashKids, err)
	}
	for _, sub := range []string{"files", "info"} {
		dirPath := filepath.Join(m.paths.MountDir, trashName, sub)
		entries, rErr := os.ReadDir(dirPath)
		if rErr != nil {
			t.Fatalf("ReadDir %s: %v", dirPath, rErr)
		}
		for _, de := range entries {
			if rmErr := os.Remove(filepath.Join(dirPath, de.Name())); rmErr != nil {
				t.Fatalf("Remove virtual trash %s/%s: %v", sub, de.Name(), rmErr)
			}
		}
		after, rErr := os.ReadDir(dirPath)
		if rErr != nil || len(after) != 0 {
			t.Fatalf("expected %s empty after Empty Trash, got %v (err=%v)", sub, after, rErr)
		}
	}
	if _, trFile := m.mockSrv.trashStatus("drv-big-trash"); !trFile {
		t.Fatal("drv-big-trash should remain trashed=true after local Empty Trash")
	}
	if _, trDir := m.mockSrv.trashStatus("drv-dir-trash"); !trDir {
		t.Fatal("drv-dir-trash should remain trashed=true after local Empty Trash")
	}
	if m.mockSrv.deleteCalls.Load() != 0 || m.mockSrv.mediaDownloads.Load() != 0 {
		t.Fatalf("deleteCalls=%d mediaDownloads=%d after Empty Trash, want 0/0 (INV-DATA-01)",
			m.mockSrv.deleteCalls.Load(), m.mockSrv.mediaDownloads.Load())
	}

	m.handle.waitCleanExit(t, m.cancel, m.paths.MountDir)
}

func TestFUSE_DirectoryOverwriteEmptyAndRemotelyPopulatedConflict(t *testing.T) {
	m := startM3FuseHarness(t, []mockDriveTreeItem{
		{ID: "drv-src1", Name: "Src1", MimeType: drive.MimeTypeFolder, Parents: []string{"root-m3"}},
		{ID: "drv-keep1", Name: "keep1.txt", MimeType: "text/plain", Parents: []string{"drv-src1"}, Body: []byte("keep1")},
		{ID: "drv-empty-dst", Name: "EmptyDst", MimeType: drive.MimeTypeFolder, Parents: []string{"root-m3"}},
		{ID: "drv-src2", Name: "Src2", MimeType: drive.MimeTypeFolder, Parents: []string{"root-m3"}},
		{ID: "drv-keep2", Name: "keep2.txt", MimeType: "text/plain", Parents: []string{"drv-src2"}, Body: []byte("keep2")},
		{ID: "drv-busy-dst", Name: "BusyDst", MimeType: drive.MimeTypeFolder, Parents: []string{"root-m3"}},
	})

	// Part A: overwrite truly empty directory remotely and locally (use POSIX rename(2), as Go os.Rename rejects dir destinations in userspace).
	if err := unix.Renameat(unix.AT_FDCWD, filepath.Join(m.paths.MountDir, "Src1"), unix.AT_FDCWD, filepath.Join(m.paths.MountDir, "EmptyDst")); err != nil {
		t.Fatalf("Rename Src1 -> EmptyDst: %v", err)
	}

	// Part B: inject a new remote child under BusyDst right before overwriting BusyDst locally.
	m.mockSrv.addRemoteFile(mockDriveTreeItem{
		ID:       "drv-web-child",
		Name:     "from-web.txt",
		MimeType: "text/plain",
		Parents:  []string{"drv-busy-dst"},
		Body:     []byte("web-data"),
	})
	if err := unix.Renameat(unix.AT_FDCWD, filepath.Join(m.paths.MountDir, "Src2"), unix.AT_FDCWD, filepath.Join(m.paths.MountDir, "BusyDst")); err != nil {
		t.Fatalf("Rename Src2 -> BusyDst: %v", err)
	}

	pollDaemonCond(t, 15*time.Second, "directory overwrites and conflict resolution finish", func() bool {
		_, emptyTrashed := m.mockSrv.trashStatus("drv-empty-dst")
		src1Meta, _ := m.mockSrv.metaByID("drv-src1")
		busyMeta, _ := m.mockSrv.metaByID("drv-busy-dst")
		src2Meta, _ := m.mockSrv.metaByID("drv-src2")
		cnt, err := m.st.CountPendingUploads(m.ctx)
		return emptyTrashed &&
			!src1Meta.Trashed && src1Meta.Name == "EmptyDst" &&
			!busyMeta.Trashed && busyMeta.Name == "BusyDst" &&
			!src2Meta.Trashed && strings.HasPrefix(src2Meta.Name, "BusyDst (conflict ") &&
			err == nil && cnt == 0 && m.up.Status(m.ctx).PendingCount == 0
	})

	if st := m.up.Status(m.ctx); st.ConflictCount != 1 || st.LastConflict == nil {
		t.Fatalf("Uploader conflict status = %+v, want ConflictCount=1", st)
	}
	if got, err := os.ReadFile(filepath.Join(m.paths.MountDir, "EmptyDst", "keep1.txt")); err != nil || string(got) != "keep1" {
		t.Fatalf("EmptyDst/keep1.txt = (%q, %v)", string(got), err)
	}
	src2Meta, ok := m.mockSrv.metaByID("drv-src2")
	if !ok {
		t.Fatal("missing drv-src2 metadata")
	}
	// Wait across FUSE EntryTimeout (1s) so cached dentries refresh to the restored BusyDst and conflict folder.
	pollDaemonCond(t, 5*time.Second, "FUSE dentries refresh for restored BusyDst and conflict folder", func() bool {
		b1, e1 := os.ReadFile(filepath.Join(m.paths.MountDir, "BusyDst", "from-web.txt"))
		b2, e2 := os.ReadFile(filepath.Join(m.paths.MountDir, src2Meta.Name, "keep2.txt"))
		return e1 == nil && string(b1) == "web-data" && e2 == nil && string(b2) == "keep2"
	})
	if m.mockSrv.deleteCalls.Load() != 0 {
		t.Fatalf("deleteCalls = %d, want 0 (INV-DATA-01)", m.mockSrv.deleteCalls.Load())
	}

	m.handle.waitCleanExit(t, m.cancel, m.paths.MountDir)
}
