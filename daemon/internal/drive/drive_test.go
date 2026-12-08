package drive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func fastTestPacer() *Pacer {
	return NewPacer(PacerOptions{
		RequestsPerSecond: 1000,
		Burst:             1000,
		BaseBackoff:       time.Millisecond,
		MaxBackoff:        5 * time.Millisecond,
		MaxRetries:        4,
		Jitter:            func(d time.Duration) time.Duration { return d },
		Sleep:             func(ctx context.Context, _ time.Duration) error { return ctx.Err() },
	})
}

func newTestDriveClient(t *testing.T, opts ClientOptions) *Client {
	t.Helper()
	if opts.Pacer == nil {
		opts.Pacer = fastTestPacer()
	}
	cl, err := NewClient(context.Background(), opts)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return cl
}

func newFakeClock() (nowFn func() time.Time, advance func(time.Duration)) {
	var mu sync.Mutex
	cur := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	return func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return cur
		}, func(d time.Duration) {
			mu.Lock()
			cur = cur.Add(d)
			mu.Unlock()
		}
}

func newProbeReadyOfflineTracker() (*OfflineTracker, func(time.Duration)) {
	nowFn, advance := newFakeClock()
	offline := NewOfflineTracker(OfflineOptions{
		Base: 5 * time.Second,
		Max:  30 * time.Second,
		Now:  nowFn,
	})
	offline.RecordNetworkFailure()
	advance(6 * time.Second)
	return offline, advance
}

func writeHijackedTruncatedResponse(w http.ResponseWriter, statusCode int, contentType string, contentLength int, body []byte) {
	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	w.Header().Set("Content-Length", fmt.Sprintf("%d", contentLength))
	w.WriteHeader(statusCode)
	_, _ = w.Write(body)
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		return
	}
	conn, _, hjErr := hj.Hijack()
	if hjErr == nil {
		_ = conn.Close()
	}
}

func assertPromptOfflineDownload(t *testing.T, cl *Client, offline *OfflineTracker, driveID string, startByte, endByte int64, desc string) {
	t.Helper()
	start := time.Now()
	_, dlErr := cl.DownloadRange(context.Background(), driveID, startByte, endByte)
	elapsed := time.Since(start)
	if !errors.Is(dlErr, ErrOffline) {
		t.Fatalf("%s err = %v, want ErrOffline", desc, dlErr)
	}
	if elapsed > time.Second {
		t.Fatalf("%s took %v, expected prompt failure", desc, elapsed)
	}
	if allow, _ := offline.Allow(); allow {
		t.Fatalf("expected OfflineTracker to enter backoff after %s", desc)
	}
}

func newExpiredTokenSource(t *testing.T, tokenURL string, hc *http.Client, creds config.Credentials, tok config.Token) oauth2.TokenSource {
	t.Helper()
	base := t.TempDir()
	mgr := config.NewManager(config.Paths{
		ConfigDir:  filepath.Join(base, "config"),
		StateDir:   filepath.Join(base, "state"),
		DataDir:    filepath.Join(base, "data"),
		RuntimeDir: filepath.Join(base, "runtime"),
		MountDir:   filepath.Join(base, "mount"),
	})
	if err := mgr.SaveCredentials(creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	if err := mgr.SaveToken(tok); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}
	pts, err := auth.NewPersistentTokenSource(auth.TokenSourceOptions{
		ConfigManager: mgr,
		Endpoint: oauth2.Endpoint{
			AuthURL:   "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL:  tokenURL,
			AuthStyle: oauth2.AuthStyleInParams,
		},
		HTTPClient: hc,
	})
	if err != nil {
		t.Fatalf("NewPersistentTokenSource: %v", err)
	}
	return pts
}

func driveFileEntry(id, name, mimeType, size string, parents ...string) map[string]any {
	entry := map[string]any{
		"id":       id,
		"name":     name,
		"mimeType": mimeType,
		"parents":  parents,
	}
	if size != "" {
		entry["size"] = size
	}
	return entry
}

func newCrawlMockServer(
	t *testing.T,
	rootID string,
	startTokenFn func() string,
	onFiles func(w http.ResponseWriter, r *http.Request),
	extraHandler func(w http.ResponseWriter, r *http.Request) bool,
) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if extraHandler != nil && extraHandler(w, r) {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": startTokenFn()})
		case "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID})
		case "/drive/v3/files":
			onFiles(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func assertProbeSlotHeld(t *testing.T, offline *OfflineTracker, label string) {
	t.Helper()
	if allow, _ := offline.Allow(); allow {
		t.Fatalf("expected Allow()==false while %s", label)
	}
	if allowAcquire, _, _, _ := offline.AcquireProbe(); allowAcquire {
		t.Fatalf("expected AcquireProbe rejected while %s", label)
	}
}

func runTruncatedErrorBodyOfflineCase(
	t *testing.T,
	status int,
	checkSecondHit bool,
	call func(*Client) error,
	verifyErr func(error),
) {
	t.Helper()
	offline, _ := newProbeReadyOfflineTracker()
	var serverHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		serverHits.Add(1)
		writeHijackedTruncatedResponse(w, status, "application/json", 128, []byte("{"))
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
		Offline:    offline,
	})

	err := call(cl)
	verifyErr(err)
	if allow, retryIn := offline.Allow(); allow || retryIn < 9*time.Second {
		t.Fatalf("OfflineTracker.Allow() after truncated %d = (%v, %v), want false with doubled ~10s backoff", status, allow, retryIn)
	}
	if checkSecondHit {
		if err2 := call(cl); !errors.Is(err2, ErrOffline) {
			t.Fatalf("second call err = %v, want ErrOffline", err2)
		}
		if serverHits.Load() != 1 {
			t.Fatalf("serverHits = %d, want 1", serverHits.Load())
		}
	}
}

func TestStubExtensionAndMarshalStub(t *testing.T) {
	cases := []struct {
		mime     string
		wantExt  string
		wantStub bool
	}{
		{MimeTypeFolder, "", false},
		{MimeTypeDocument, ".gdoc", true},
		{MimeTypeSpreadsheet, ".gsheet", true},
		{MimeTypePresentation, ".gslides", true},
		{MimeTypeShortcut, ".glink", true},
		{"application/vnd.google-apps.form", ".glink", true},
		{"application/vnd.google-apps.drawing", ".glink", true},
		{"application/pdf", "", false},
		{"text/plain", "", false},
	}
	for _, tc := range cases {
		ext, isStub := StubExtension(tc.mime)
		if ext != tc.wantExt || isStub != tc.wantStub {
			t.Fatalf("StubExtension(%q) = (%q, %v), want (%q, %v)", tc.mime, ext, isStub, tc.wantExt, tc.wantStub)
		}
	}

	// Hostile/non-https webViewLink must fall back to canonical Drive open URL.
	for _, badLink := range []string{
		"",
		"http://docs.google.com/document/d/doc-1/edit",
		"javascript:alert(1)",
		"file:///etc/passwd",
		"https://docs.google.com/bad url",
	} {
		data, err := MarshalStub(RemoteFile{
			ID:          "doc-1",
			Name:        "Mutable Name",
			MimeType:    MimeTypeDocument,
			WebViewLink: badLink,
		})
		if err != nil {
			t.Fatalf("MarshalStub(%q): %v", badLink, err)
		}
		if len(data) == 0 || data[len(data)-1] != '\n' {
			t.Fatalf("MarshalStub output must end with newline: %q", string(data))
		}
		var doc StubDocument
		if err := json.Unmarshal(data, &doc); err != nil {
			t.Fatalf("json.Unmarshal stub: %v", err)
		}
		if doc.URL != "https://drive.google.com/open?id=doc-1" || doc.DocID != "doc-1" || doc.MimeType != MimeTypeDocument {
			t.Fatalf("unexpected fallback stub doc: %+v", doc)
		}
		if strings.Contains(string(data), "Mutable Name") {
			t.Fatalf("stub JSON must omit mutable name: %s", string(data))
		}
	}

	// Shortcut targeting a folder with missing webViewLink uses ShortcutTargetID.
	scData, err := MarshalStub(RemoteFile{
		ID:                 "shortcut-node-id",
		Name:               "Shared Folder Shortcut",
		MimeType:           MimeTypeShortcut,
		ShortcutTargetID:   "target-folder-id",
		ShortcutTargetMime: MimeTypeFolder,
	})
	if err != nil {
		t.Fatalf("MarshalStub shortcut: %v", err)
	}
	var scDoc StubDocument
	if err := json.Unmarshal(scData, &scDoc); err != nil {
		t.Fatalf("unmarshal shortcut stub: %v", err)
	}
	if scDoc.DocID != "target-folder-id" || scDoc.URL != "https://drive.google.com/open?id=target-folder-id" {
		t.Fatalf("unexpected shortcut stub doc: %+v", scDoc)
	}

	// Valid https webViewLink is preserved verbatim even if resourceKey is provided.
	validURL := "https://docs.google.com/spreadsheets/d/sheet-1/edit?usp=drivesdk"
	validData, err := MarshalStub(RemoteFile{
		ID:                        "sheet-1",
		MimeType:                  MimeTypeSpreadsheet,
		WebViewLink:               validURL,
		ShortcutTargetResourceKey: "ignored-when-webviewlink-valid",
	})
	if err != nil {
		t.Fatalf("MarshalStub valid https: %v", err)
	}
	var validDoc StubDocument
	if err := json.Unmarshal(validData, &validDoc); err != nil {
		t.Fatalf("unmarshal valid stub: %v", err)
	}
	if validDoc.URL != validURL {
		t.Fatalf("stub URL = %q, want %q", validDoc.URL, validURL)
	}

	// Fallback open URL includes &resourcekey=... when resourceKey is present.
	gotRKURL, err := ResolveStubURL("doc-rk-1", "rk value/1", "")
	if err != nil {
		t.Fatalf("ResolveStubURL resourcekey: %v", err)
	}
	if gotRKURL != "https://drive.google.com/open?id=doc-rk-1&resourcekey=rk+value%2F1" {
		t.Fatalf("ResolveStubURL resourcekey = %q", gotRKURL)
	}
	gotKeepValid, err := ResolveStubURL("doc-rk-1", "rk-ignored", validURL)
	if err != nil || gotKeepValid != validURL {
		t.Fatalf("ResolveStubURL preserved validURL = (%q, %v), want %q", gotKeepValid, err, validURL)
	}
}

func TestShortcutTargetResourceKey_OfflineRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	const rootID = "root-rk-1"
	var sawTargetResourceKeyField atomic.Bool
	srv := newCrawlMockServer(t, rootID, func() string { return "tok-rk-1" }, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Query().Get("fields"), "targetResourceKey") {
			sawTargetResourceKeyField.Store(true)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"files": []map[string]any{
				{
					"id":       "sc-rk-node",
					"name":     "KeyedTarget",
					"mimeType": MimeTypeShortcut,
					"parents":  []string{rootID},
					"shortcutDetails": map[string]any{
						"targetId":          "target-keyed-folder",
						"targetMimeType":    MimeTypeFolder,
						"targetResourceKey": "rk-secret-xyz",
					},
				},
				{
					"id":          "sc-explicit-link",
					"name":        "ExplicitLinkTarget",
					"mimeType":    MimeTypeShortcut,
					"parents":     []string{rootID},
					"webViewLink": "https://drive.google.com/drive/folders/target-explicit?resourcekey=from-link",
					"shortcutDetails": map[string]any{
						"targetId":          "target-explicit",
						"targetMimeType":    MimeTypeFolder,
						"targetResourceKey": "rk-unused",
					},
				},
			},
		})
	}, nil)

	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
	})

	if _, err := InitialCrawl(ctx, cl, st); err != nil {
		t.Fatalf("InitialCrawl: %v", err)
	}
	if !sawTargetResourceKeyField.Load() {
		t.Fatal("ListMyDrivePage did not request shortcutDetails.targetResourceKey field")
	}

	keyedNode, err := st.LookupChild(ctx, store.RootNodeID, "KeyedTarget.glink")
	if err != nil {
		t.Fatalf("LookupChild KeyedTarget.glink: %v", err)
	}
	rebuilt, err := MarshalStubFromNode(keyedNode)
	if err != nil {
		t.Fatalf("MarshalStubFromNode keyedNode: %v", err)
	}
	if int64(len(rebuilt)) != keyedNode.Size {
		t.Fatalf("MarshalStubFromNode len=%d != node.Size=%d", len(rebuilt), keyedNode.Size)
	}
	var doc StubDocument
	if err := json.Unmarshal(rebuilt, &doc); err != nil {
		t.Fatalf("unmarshal rebuilt keyed stub: %v", err)
	}
	if doc.URL != "https://drive.google.com/open?id=target-keyed-folder&resourcekey=rk-secret-xyz" {
		t.Fatalf("offline rebuilt URL = %q", doc.URL)
	}

	explicitNode, err := st.LookupChild(ctx, store.RootNodeID, "ExplicitLinkTarget.glink")
	if err != nil {
		t.Fatalf("LookupChild ExplicitLinkTarget.glink: %v", err)
	}
	rebuiltExp, err := MarshalStubFromNode(explicitNode)
	if err != nil || int64(len(rebuiltExp)) != explicitNode.Size {
		t.Fatalf("MarshalStubFromNode explicitNode = (%d, %v), want size %d", len(rebuiltExp), err, explicitNode.Size)
	}
	var expDoc StubDocument
	if err := json.Unmarshal(rebuiltExp, &expDoc); err != nil {
		t.Fatalf("unmarshal explicit stub: %v", err)
	}
	if expDoc.URL != "https://drive.google.com/drive/folders/target-explicit?resourcekey=from-link" {
		t.Fatalf("explicit webViewLink URL altered: %q", expDoc.URL)
	}
}

func TestInitialCrawl_TopologicalBFSOrphansStubsAndOrdering(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	const (
		rootID          = "0AJRootMyDriveID"
		startToken      = "98765"
		childFolderID   = "fld-projects"
		nestedFolderID  = "fld-sub"
		sharedOrphanID  = "shared-orphan-file"
		trashedParentID = "fld-trashed-parent"
		shortcutID      = "sc-folder"
		targetFolderID  = "sc-target-folder"
	)

	var (
		mu         sync.Mutex
		calls      []string
		mediaCalls atomic.Int32
	)

	srv := newCrawlMockServer(t, rootID, func() string { return startToken }, func(w http.ResponseWriter, r *http.Request) {
		pt := r.URL.Query().Get("pageToken")
		switch pt {
		case "":
			// Page 1 deliberately places children BEFORE their parent folders (which arrive on page 2).
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextPageToken": "page-2",
				"files": []map[string]any{
					{
						"id":             "file-nested",
						"name":           "deep.bin",
						"mimeType":       "application/octet-stream",
						"size":           "2048",
						"modifiedTime":   "2026-12-07T10:00:00Z",
						"parents":        []string{nestedFolderID},
						"md5Checksum":    "deadbeef",
						"headRevisionId": "rev-deep-1",
						"capabilities":   map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
					{
						"id":           "doc-1",
						"name":         "Spec",
						"mimeType":     MimeTypeDocument,
						"modifiedTime": "2026-12-07T11:00:00Z",
						"parents":      []string{childFolderID},
						"webViewLink":  "https://docs.google.com/document/d/doc-1/edit",
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
					{
						"id":           "sheet-1",
						"name":         "Budget",
						"mimeType":     MimeTypeSpreadsheet,
						"parents":      []string{rootID},
						"webViewLink":  "https://docs.google.com/spreadsheets/d/sheet-1/edit",
						"capabilities": map[string]bool{"canEdit": false, "canDownload": true, "canTrash": false},
					},
					{
						"id":           sharedOrphanID,
						"name":         "SharedWithMe.pdf",
						"mimeType":     "application/pdf",
						"size":         "123",
						"parents":      []string{"someone-elses-folder"},
						"capabilities": map[string]bool{"canEdit": false, "canDownload": true, "canTrash": false},
					},
					{
						// Descendant inside a trashed folder: Google Drive reports trashed=false on children!
						"id":           "descendant-of-trashed",
						"name":         "GhostChild.txt",
						"mimeType":     "text/plain",
						"size":         "77",
						"parents":      []string{trashedParentID},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
					{
						// Child under shortcut target folder must NOT be pulled into My Drive via shortcut.
						"id":           "child-under-shortcut-target",
						"name":         "NotViaShortcut.txt",
						"mimeType":     "text/plain",
						"size":         "99",
						"parents":      []string{targetFolderID},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
				},
			})
		case "page-2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{
					{
						"id":           nestedFolderID,
						"name":         "Sub",
						"mimeType":     MimeTypeFolder,
						"parents":      []string{childFolderID},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
					{
						"id":           childFolderID,
						"name":         "Projects",
						"mimeType":     MimeTypeFolder,
						"parents":      []string{rootID},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
					{
						"id":           "slides-1",
						"name":         "Deck",
						"mimeType":     MimeTypePresentation,
						"parents":      []string{rootID},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
					{
						"id":           "form-1",
						"name":         "Survey",
						"mimeType":     "application/vnd.google-apps.form",
						"parents":      []string{rootID},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
					},
					{
						"id":           shortcutID,
						"name":         "TeamFolder",
						"mimeType":     MimeTypeShortcut,
						"parents":      []string{rootID},
						"capabilities": map[string]bool{"canEdit": true, "canDownload": true, "canTrash": true},
						"shortcutDetails": map[string]string{
							"targetId":       targetFolderID,
							"targetMimeType": MimeTypeFolder,
						},
					},
					{
						// Root item itself echoed back defensively: must not be re-inserted under itself.
						"id":       rootID,
						"name":     "My Drive",
						"mimeType": MimeTypeFolder,
					},
				},
			})
		default:
			http.Error(w, "unknown pageToken", http.StatusBadRequest)
		}
	}, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Query().Get("alt") == "media" {
			mediaCalls.Add(1)
			http.Error(w, "media download forbidden during crawl", http.StatusInternalServerError)
			return true
		}
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/drive/v3/about" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": map[string]any{
					"permissionId": "perm-user-42",
					"emailAddress": "dev@example.com",
				},
			})
			return true
		}
		return false
	})

	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
	})

	acct, err := cl.GetAbout(ctx)
	if err != nil {
		t.Fatalf("GetAbout: %v", err)
	}
	if acct.AccountID != "perm-user-42" || acct.Email != "dev@example.com" {
		t.Fatalf("GetAbout = %+v", acct)
	}

	mu.Lock()
	calls = nil
	mu.Unlock()

	res, err := InitialCrawl(ctx, cl, st)
	if err != nil {
		t.Fatalf("InitialCrawl: %v", err)
	}
	if mediaCalls.Load() != 0 {
		t.Fatalf("InitialCrawl made %d alt=media downloads, want 0", mediaCalls.Load())
	}

	// Verify API call order: startPageToken & root ID MUST precede files.list.
	mu.Lock()
	gotCalls := append([]string(nil), calls...)
	mu.Unlock()
	if len(gotCalls) < 4 {
		t.Fatalf("expected >= 4 API calls, got %v", gotCalls)
	}
	if gotCalls[0] != "GET /drive/v3/changes/startPageToken" ||
		gotCalls[1] != "GET /drive/v3/files/root" ||
		gotCalls[2] != "GET /drive/v3/files" ||
		gotCalls[3] != "GET /drive/v3/files" {
		t.Fatalf("unexpected Drive API call order: %v", gotCalls)
	}

	// 8 reachable My Drive items (Projects, Sub, deep.bin, Spec, Budget, Deck, Survey, TeamFolder shortcut),
	// 3 discarded orphans (SharedWithMe.pdf, GhostChild.txt under trashed folder, NotViaShortcut.txt).
	if res.RootDriveID != rootID || res.StartPageToken != startToken {
		t.Fatalf("CrawlResult root/token = %+v", res)
	}
	if res.Inserted != 8 || res.DiscardedOrphans != 3 || res.TotalListed != 11 {
		t.Fatalf("CrawlResult counts = %+v, want Total=11 Inserted=8 Discarded=3", res)
	}

	rootNode, err := st.GetNode(ctx, store.RootNodeID)
	if err != nil {
		t.Fatalf("GetNode(1): %v", err)
	}
	if rootNode.DriveID == nil || *rootNode.DriveID != rootID {
		t.Fatalf("root DriveID = %v, want %q", rootNode.DriveID, rootID)
	}
	syncState, err := st.GetSyncState(ctx)
	if err != nil {
		t.Fatalf("GetSyncState: %v", err)
	}
	if syncState.RootDriveID != rootID || syncState.StartPageToken != startToken {
		t.Fatalf("sync_state = %+v", syncState)
	}

	// Verify nested directory + regular file metadata.
	projects, err := st.LookupChild(ctx, store.RootNodeID, "Projects")
	if err != nil || !projects.IsDir {
		t.Fatalf("Projects lookup = (%+v, %v)", projects, err)
	}
	sub, err := st.LookupChild(ctx, projects.NodeID, "Sub")
	if err != nil || !sub.IsDir {
		t.Fatalf("Sub lookup = (%+v, %v)", sub, err)
	}
	deep, err := st.LookupChild(ctx, sub.NodeID, "deep.bin")
	if err != nil {
		t.Fatalf("deep.bin lookup: %v", err)
	}
	if deep.Size != 2048 || deep.BaseMD5 != "deadbeef" || deep.BaseRevisionID != "rev-deep-1" || !deep.CanEdit {
		t.Fatalf("deep.bin metadata mismatch: %+v", deep)
	}

	// Verify Workspace stub extensions (no double extension!) and exact JSON byte lengths.
	spec, err := st.LookupChild(ctx, projects.NodeID, "Spec.gdoc")
	if err != nil {
		t.Fatalf("Spec.gdoc lookup: %v", err)
	}
	wantSpecBytes, _ := MarshalStub(RemoteFile{
		ID:          "doc-1",
		MimeType:    MimeTypeDocument,
		WebViewLink: "https://docs.google.com/document/d/doc-1/edit",
	})
	if !spec.IsWorkspaceStub || spec.IsDir || spec.Size != int64(len(wantSpecBytes)) || spec.DriveName != "Spec" {
		t.Fatalf("Spec.gdoc mismatch: %+v (want size %d)", spec, len(wantSpecBytes))
	}
	reconstructedSpec, err := MarshalStubFromNode(spec)
	if err != nil || !bytes.Equal(reconstructedSpec, wantSpecBytes) {
		t.Fatalf("MarshalStubFromNode(spec) = (%q, %v), want %q", string(reconstructedSpec), err, string(wantSpecBytes))
	}

	for _, name := range []string{"Budget.gsheet", "Deck.gslides", "Survey.glink", "TeamFolder.glink"} {
		n, lErr := st.LookupChild(ctx, store.RootNodeID, name)
		if lErr != nil {
			t.Fatalf("root child %q lookup: %v", name, lErr)
		}
		if !n.IsWorkspaceStub || n.IsDir || n.Size <= 0 {
			t.Fatalf("stub %q invalid metadata: %+v", name, n)
		}
		rebuilt, rErr := MarshalStubFromNode(n)
		if rErr != nil || int64(len(rebuilt)) != n.Size {
			t.Fatalf("MarshalStubFromNode(%q) len=%d err=%v, want node.Size=%d", name, len(rebuilt), rErr, n.Size)
		}
	}
	teamFolderNode, err := st.LookupChild(ctx, store.RootNodeID, "TeamFolder.glink")
	if err != nil {
		t.Fatalf("TeamFolder.glink lookup: %v", err)
	}
	wantShortcutBytes, _ := MarshalStub(RemoteFile{
		ID:               shortcutID,
		MimeType:         MimeTypeShortcut,
		ShortcutTargetID: targetFolderID,
	})
	gotShortcutBytes, err := MarshalStubFromNode(teamFolderNode)
	if err != nil || !bytes.Equal(gotShortcutBytes, wantShortcutBytes) || teamFolderNode.Size != int64(len(wantShortcutBytes)) {
		t.Fatalf("TeamFolder.glink offline reconstruction mismatch: got=%q want=%q node.Size=%d err=%v",
			string(gotShortcutBytes), string(wantShortcutBytes), teamFolderNode.Size, err)
	}

	// Verify shortcut target folder and orphans were NOT inserted.
	for _, excludedID := range []string{sharedOrphanID, "descendant-of-trashed", "child-under-shortcut-target"} {
		if _, gErr := st.GetByDriveID(ctx, excludedID); !errors.Is(gErr, store.ErrNotFound) {
			t.Fatalf("orphan/shortcut-target %q unexpectedly indexed: err=%v", excludedID, gErr)
		}
	}
}

func TestDownloadRange_RangesAndFallbacks(t *testing.T) {
	ctx := context.Background()
	payload := []byte("0123456789ABCDEF") // 16 bytes

	writePartial := func(w http.ResponseWriter, contentRange string, data []byte) {
		w.Header().Set("Content-Range", contentRange)
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data)
	}

	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0: // 206 Partial Content
			rng := r.Header.Get("Range")
			switch rng {
			case "bytes=4-9":
				writePartial(w, "bytes 4-9/16", payload[4:10])
			case "bytes=12-99":
				writePartial(w, "bytes 12-15/16", payload[12:16])
			case "bytes=16-31":
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			default:
				http.Error(w, "unexpected range "+rng, http.StatusBadRequest)
			}
		case 1: // 200 OK full payload fallback (client must slice bounded range)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		case 2: // 206 with mismatched Content-Range start
			writePartial(w, "bytes 0-5/16", payload[0:6])
		case 3: // 206 truncated body
			writePartial(w, "bytes 0-7/16", payload[0:4])
		case 4: // 200 OK chunked stream without Content-Length
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload[:8])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			_, _ = w.Write(payload[8:])
		}
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
	})

	// Normal 206 slice.
	got, err := cl.DownloadRange(ctx, "file-1", 4, 9)
	if err != nil || string(got) != "456789" {
		t.Fatalf("DownloadRange 4-9 = (%q, %v), want 456789", string(got), err)
	}

	// Trailing 206 clamped at EOF.
	gotEOF, err := cl.DownloadRange(ctx, "file-1", 12, 99)
	if err != nil || string(gotEOF) != "CDEF" {
		t.Fatalf("DownloadRange 12-99 = (%q, %v), want CDEF", string(gotEOF), err)
	}

	// 416 -> io.EOF.
	if _, err := cl.DownloadRange(ctx, "file-1", 16, 31); !errors.Is(err, io.EOF) {
		t.Fatalf("DownloadRange 416 err = %v, want io.EOF", err)
	}

	// 200 OK bounded slice.
	mode.Store(1)
	got200, err := cl.DownloadRange(ctx, "file-1", 5, 11)
	if err != nil || string(got200) != "56789AB" {
		t.Fatalf("DownloadRange 200 fallback 5-11 = (%q, %v), want 56789AB", string(got200), err)
	}

	// 200 OK chunked stream at exact EOF (start == len(stream), ContentLength == -1) -> io.EOF.
	mode.Store(4)
	if data, err := cl.DownloadRange(ctx, "file-1", int64(len(payload)), int64(len(payload)+15)); !errors.Is(err, io.EOF) {
		t.Fatalf("DownloadRange chunked 200 EOF = (%q, %v), want io.EOF", string(data), err)
	}

	// 206 mismatched Content-Range start -> error.
	mode.Store(2)
	if _, err := cl.DownloadRange(ctx, "file-1", 4, 9); err == nil {
		t.Fatal("expected error on mismatched Content-Range start")
	}

	// 206 truncated body -> io.ErrUnexpectedEOF.
	mode.Store(3)
	if _, err := cl.DownloadRange(ctx, "file-1", 0, 7); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated 206 err = %v, want io.ErrUnexpectedEOF", err)
	}

	// Range & driveID validation guards.
	for _, badID := range []string{"", " ", ".", "..", "a/b"} {
		if _, err := cl.DownloadRange(ctx, badID, 0, 1); err == nil {
			t.Fatalf("expected error for invalid driveID %q", badID)
		}
	}
	if _, err := cl.DownloadRange(ctx, "file-1", 10, 5); err == nil {
		t.Fatal("expected error for inverted range")
	}
	if _, err := cl.DownloadRange(ctx, "file-1", 0, MaxDownloadRangeBytes); err == nil {
		t.Fatal("expected error for oversized range")
	}
}

func TestPacer_403ReasonClassificationAndRetryAfter(t *testing.T) {
	ctx := context.Background()

	fixedNow := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	if d, ok := ParseRetryAfter("12", fixedNow); !ok || d != 12*time.Second {
		t.Fatalf("ParseRetryAfter seconds = (%v, %v), want 12s", d, ok)
	}
	if d, ok := ParseRetryAfter(fixedNow.Add(7*time.Second).Format(http.TimeFormat), fixedNow); !ok || d != 7*time.Second {
		t.Fatalf("ParseRetryAfter HTTP-date = (%v, %v), want 7s", d, ok)
	}
	if d, ok := ParseRetryAfter("9223372036854775807", fixedNow); !ok || d <= 0 {
		t.Fatalf("ParseRetryAfter huge int64 overflowed: (%v, %v)", d, ok)
	}
	if capped := fastTestPacer().nextDelay(0, 24*time.Hour); capped > maxRetryAfterCap {
		t.Fatalf("nextDelay Retry-After cap = %v, want <= %v", capped, maxRetryAfterCap)
	}
	highMaxPacer := NewPacer(PacerOptions{
		BaseBackoff: time.Second,
		MaxBackoff:  5 * time.Minute,
		Jitter:      func(d time.Duration) time.Duration { return d },
	})
	if capped := highMaxPacer.nextDelay(0, 86400*time.Second); capped > 2*time.Minute {
		t.Fatalf("nextDelay with MaxBackoff=5m and Retry-After=86400 = %v, want <= 2m", capped)
	}

	t.Run("transient_403_429_503_retries_and_succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := attempts.Add(1)
			switch n {
			case 1:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"error":{"code":403,"message":"Rate Limit","errors":[{"reason":"rateLimitExceeded"}]}}`)
			case 2:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"error":{"code":403,"message":"User Rate Limit","errors":[{"reason":"userRateLimitExceeded"}]}}`)
			case 3:
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
			case 4:
				w.WriteHeader(http.StatusServiceUnavailable)
			default:
				w.Header().Set("Content-Range", "bytes 0-3/4")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "OKAY")
			}
		}))
		defer srv.Close()

		var sleepDurations []time.Duration
		pacer := NewPacer(PacerOptions{
			RequestsPerSecond: 1000,
			Burst:             1000,
			BaseBackoff:       2 * time.Millisecond,
			MaxBackoff:        10 * time.Millisecond,
			MaxRetries:        5,
			Now:               func() time.Time { return fixedNow },
			Jitter:            func(d time.Duration) time.Duration { return d },
			Sleep: func(ctx context.Context, d time.Duration) error {
				sleepDurations = append(sleepDurations, d)
				return ctx.Err()
			},
		})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      pacer,
		})

		data, err := cl.DownloadRange(ctx, "retry-file", 0, 3)
		if err != nil {
			t.Fatalf("DownloadRange after transient retries: %v", err)
		}
		if string(data) != "OKAY" {
			t.Fatalf("data = %q, want OKAY", string(data))
		}
		if attempts.Load() != 5 {
			t.Fatalf("attempts = %d, want 5", attempts.Load())
		}
		if len(sleepDurations) != 4 || sleepDurations[2] != time.Second {
			t.Fatalf("expected Retry-After=1s honored on 429 attempt, got sleeps %v", sleepDurations)
		}
	})

	t.Run("terminal_403_and_401_do_not_retry", func(t *testing.T) {
		cases := []struct {
			name    string
			status  int
			reason  string
			wantErr error
		}{
			{"insufficientFilePermissions", http.StatusForbidden, "insufficientFilePermissions", ErrInsufficientPermissions},
			{"cannotDownloadAbusiveFile", http.StatusForbidden, "cannotDownloadAbusiveFile", ErrAbusiveFile},
			{"downloadQuotaExceeded", http.StatusForbidden, "downloadQuotaExceeded", ErrDownloadQuotaExceeded},
			{"unauthorized_401", http.StatusUnauthorized, "", auth.ErrAuthRequired},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var attempts atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					attempts.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.status)
					if tc.reason != "" {
						_ = json.NewEncoder(w).Encode(map[string]any{
							"error": map[string]any{
								"code":    tc.status,
								"message": tc.reason,
								"errors":  []map[string]string{{"reason": tc.reason}},
							},
						})
					}
				}))
				defer srv.Close()

				cl := newTestDriveClient(t, ClientOptions{
					HTTPClient: srv.Client(),
					Endpoint:   srv.URL,
				})
				_, dlErr := cl.DownloadRange(ctx, "file-term", 0, 10)
				if !errors.Is(dlErr, tc.wantErr) {
					t.Fatalf("DownloadRange err = %v, want %v", dlErr, tc.wantErr)
				}
				if attempts.Load() != 1 {
					t.Fatalf("terminal error retried: attempts = %d, want 1", attempts.Load())
				}

				// Also verify googleapi.Error path via GetRootID.
				attempts.Store(0)
				_, rootErr := cl.GetRootID(ctx)
				if !errors.Is(rootErr, tc.wantErr) {
					t.Fatalf("GetRootID err = %v, want %v", rootErr, tc.wantErr)
				}
				if attempts.Load() != 1 {
					t.Fatalf("terminal GetRootID retried: attempts = %d, want 1", attempts.Load())
				}
			})
		}
	})

	t.Run("invalid_grant_does_not_mark_offline", func(t *testing.T) {
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
		})
		ts := oauth2.TokenSource(&failingTokenSource{
			err: fmt.Errorf("%w: revoked", auth.ErrAuthRequired),
		})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: NewHTTPClient(ts, http.DefaultTransport),
			Endpoint:   "https://127.0.0.1:1",
			Offline:    offline,
		})
		if _, dlErr := cl.DownloadRange(ctx, "file-auth", 0, 10); !errors.Is(dlErr, auth.ErrAuthRequired) {
			t.Fatalf("err = %v, want ErrAuthRequired", dlErr)
		}
		if allow, _ := offline.Allow(); !allow {
			t.Fatal("ErrAuthRequired unexpectedly tripped OfflineTracker")
		}
	})
}

type failingTokenSource struct {
	err error
}

func (f *failingTokenSource) Token() (*oauth2.Token, error) {
	return nil, f.err
}

func TestINV_FUSE_03_StickyOfflineBackoffAndConnectTimeout(t *testing.T) {
	t.Run("sticky_backoff_single_probe_and_recovery", func(t *testing.T) {
		ctx := context.Background()
		nowFn, advance := newFakeClock()
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})

		var failDial atomic.Bool
		failDial.Store(true)
		var dialAttempts atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Range", "bytes 0-4/5")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "HELLO")
		}))
		defer srv.Close()

		tr := &http.Transport{
			DialContext: func(dCtx context.Context, network, addr string) (net.Conn, error) {
				dialAttempts.Add(1)
				if failDial.Load() {
					return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("network unreachable")}
				}
				return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(dCtx, network, addr)
			},
		}
		defer tr.CloseIdleConnections()

		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: &http.Client{Transport: tr},
			Endpoint:   srv.URL,
			Offline:    offline,
		})

		expectOfflineDial := func(step time.Duration, wantDials int32, desc string) {
			t.Helper()
			if step > 0 {
				advance(step)
			}
			if _, dlErr := cl.DownloadRange(ctx, "f1", 0, 4); !errors.Is(dlErr, ErrOffline) {
				t.Fatalf("%s err = %v, want ErrOffline", desc, dlErr)
			}
			if dialAttempts.Load() != wantDials {
				t.Fatalf("%s dialAttempts = %d, want %d", desc, dialAttempts.Load(), wantDials)
			}
		}

		// 1st call attempts dial, fails, enters 5s backoff; consecutive calls fail fast; probes double to 10s.
		expectOfflineDial(0, 1, "1st DownloadRange")
		expectOfflineDial(2*time.Second, 1, "2nd DownloadRange during backoff")
		expectOfflineDial(4*time.Second, 2, "probe 1 after 1st backoff")
		expectOfflineDial(9*time.Second, 2, "inside 10s window")

		// Advance past 10s AND verify Allow is side-effect-free while AcquireProbe permits only one probe.
		advance(2 * time.Second)
		if allow, _ := offline.Allow(); !allow {
			t.Fatal("expected Allow()==true after 10s window")
		}
		if allowRepeated, _ := offline.Allow(); !allowRepeated {
			t.Fatal("Allow() mutated probeInFlight instead of remaining side-effect-free")
		}
		allowProbe, _, _, releaseProbe := offline.AcquireProbe()
		if !allowProbe {
			t.Fatal("expected single probe acquired after 10s window")
		}
		assertProbeSlotHeld(t, offline, "probe in flight")
		// Canceling probe restores probe slot without advancing backoff.
		releaseProbe()
		if allow4, _ := offline.Allow(); !allow4 {
			t.Fatal("expected probe slot restored after releaseProbe")
		}

		// Recover network and complete probe successfully -> resets backoff to 0.
		failDial.Store(false)
		data, err := cl.DownloadRange(ctx, "f1", 0, 4)
		if err != nil || string(data) != "HELLO" {
			t.Fatalf("recovery DownloadRange = (%q, %v), want HELLO", string(data), err)
		}
		if d := offline.RecordNetworkFailure(); d != 5*time.Second {
			t.Fatalf("backoff after recovery reset = %v, want 5s", d)
		}
		// Check exponential cap 5 -> 10 -> 20 -> 30 -> 30.
		for _, want := range []time.Duration{10 * time.Second, 20 * time.Second, 30 * time.Second, 30 * time.Second} {
			if got := offline.RecordNetworkFailure(); got != want {
				t.Fatalf("exponential backoff = %v, want %v", got, want)
			}
		}
	})

	t.Run("response_header_timeout_fails_promptly_and_trips_offline", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		defer func() { _ = ln.Close() }()

		// Accept TCP connection and stall headers until test ends.
		stopCh := make(chan struct{})
		defer close(stopCh)
		go func() {
			for {
				conn, accErr := ln.Accept()
				if accErr != nil {
					return
				}
				go func(c net.Conn) {
					defer func() { _ = c.Close() }()
					<-stopCh
				}(conn)
			}
		}()

		tr := NewDriveTransport()
		tr.ResponseHeaderTimeout = 40 * time.Millisecond
		defer tr.CloseIdleConnections()

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: &http.Client{Transport: tr},
			Endpoint:   "http://" + ln.Addr().String(),
			Offline:    offline,
		})
		assertPromptOfflineDownload(t, cl, offline, "slow-file", 0, 100, "slow server")
	})

	t.Run("connect_timeout_fails_promptly_and_trips_offline", func(t *testing.T) {
		// ResponseHeaderTimeout remains 30s; connect timeout (40ms) must fire first.
		tr := newDriveTransportWithDial(40*time.Millisecond, 5*time.Second, 30*time.Second, func(dCtx context.Context, _, _ string) (net.Conn, error) {
			<-dCtx.Done()
			return nil, dCtx.Err()
		})
		defer tr.CloseIdleConnections()
		if tr.ResponseHeaderTimeout != 30*time.Second {
			t.Fatalf("ResponseHeaderTimeout = %v, want 30s", tr.ResponseHeaderTimeout)
		}

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: &http.Client{Transport: tr},
			Endpoint:   "http://127.0.0.1:1",
			Offline:    offline,
		})
		assertPromptOfflineDownload(t, cl, offline, "connect-timeout", 0, 100, "connect timeout")
	})

	t.Run("stale_success_does_not_clear_newer_offline_failure", func(t *testing.T) {
		nowFn, advance := newFakeClock()
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})

		allow1, _, gen1, rel1 := offline.AcquireProbe()
		if !allow1 {
			t.Fatal("expected initial online AcquireProbe allowed")
		}
		defer rel1()

		// Another request hits a network failure while request 1 is in flight.
		offline.RecordNetworkFailure()
		if allow, _ := offline.Allow(); allow {
			t.Fatal("expected offline after RecordNetworkFailure")
		}

		// Request 1 finishing with stale generation MUST NOT wipe the newer backoff.
		offline.RecordSuccess(gen1)
		if allow, _ := offline.Allow(); allow {
			t.Fatal("stale RecordSuccess(gen1) cleared newer offline failure")
		}

		// Once backoff expires and a probe acquires gen2, matching RecordSuccess clears it.
		advance(6 * time.Second)
		allow2, _, gen2, rel2 := offline.AcquireProbe()
		if !allow2 {
			t.Fatal("expected probe allowed after backoff window")
		}
		defer rel2()
		offline.RecordSuccess(gen2)
		if allow, _ := offline.Allow(); !allow {
			t.Fatal("matching RecordSuccess(gen2) did not clear backoff")
		}

		// Reset() unconditionally clears backoff regardless of generation.
		offline.RecordNetworkFailure()
		offline.Reset()
		if allow, _ := offline.Allow(); !allow {
			t.Fatal("Reset() did not clear offline backoff")
		}
	})

	t.Run("record_network_failure_preserves_in_flight_probe_slot", func(t *testing.T) {
		offline, advance := newProbeReadyOfflineTracker()

		// Probe #1 acquires the single recovery probe slot.
		allow1, _, _, rel1 := offline.AcquireProbe()
		if !allow1 {
			t.Fatal("AcquireProbe probe #1 failed, want allowed")
		}

		// Concurrent failing request calls RecordNetworkFailure while probe #1 is still running.
		if d := offline.RecordNetworkFailure(); d != 10*time.Second {
			t.Fatalf("second RecordNetworkFailure = %v, want 10s", d)
		}

		// Advance past the new 10s window while probe #1 still holds its slot:
		// a second concurrent recovery probe must NOT be admitted until rel1 runs.
		advance(11 * time.Second)
		assertProbeSlotHeld(t, offline, "probe #1 still in flight")

		// Releasing probe #1 restores single-probe eligibility cleanly.
		rel1()
		if allow, _ := offline.Allow(); !allow {
			t.Fatal("Allow() did not restore probe eligibility after rel1")
		}
		allow3, _, _, rel3 := offline.AcquireProbe()
		if !allow3 {
			t.Fatal("AcquireProbe after rel1 failed, want allowed")
		}
		rel3()
	})

	t.Run("pacer_wait_precedes_probe_admission_and_does_not_eat_attempt_timeout", func(t *testing.T) {
		nowFn, advance := newFakeClock()
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})

		var serverHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			serverHits.Add(1)
			w.Header().Set("Content-Range", "bytes 0-1/2")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("OK"))
		}))
		defer srv.Close()

		waitEnteredCh := make(chan struct{})
		releaseWaitCh := make(chan struct{})
		var waitMode atomic.Int32
		var hadDeadline atomic.Bool

		pacer := NewPacer(PacerOptions{
			RequestsPerSecond: 1000,
			Burst:             1000,
			BaseBackoff:       time.Millisecond,
			MaxBackoff:        5 * time.Millisecond,
			MaxRetries:        1,
		})
		pacer.waitForTest = func(waitCtx context.Context) error {
			if _, ok := waitCtx.Deadline(); ok {
				hadDeadline.Store(true)
			}
			if waitMode.Load() != 0 {
				return nil
			}
			close(waitEnteredCh)
			select {
			case <-releaseWaitCh:
				return nil
			case <-waitCtx.Done():
				return waitCtx.Err()
			}
		}

		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient:          srv.Client(),
			Endpoint:            srv.URL,
			Pacer:               pacer,
			Offline:             offline,
			RangeAttemptTimeout: 50 * time.Millisecond,
		})

		errCh := make(chan error, 1)
		go func() {
			_, dlErr := cl.DownloadRange(context.Background(), "pacer-offline", 0, 1)
			errCh <- dlErr
		}()

		select {
		case <-waitEnteredCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for DownloadRange to enter pacer.Wait")
		}
		// While request is parked inside pacer.Wait (before AcquireProbe), trip offline backoff.
		offline.RecordNetworkFailure()
		close(releaseWaitCh)

		if dlErr := <-errCh; !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("DownloadRange post-pacer AcquireProbe err = %v, want ErrOffline", dlErr)
		}
		if serverHits.Load() != 0 {
			t.Fatalf("serverHits = %d, want 0 when offline window opened during pacer.Wait", serverHits.Load())
		}

		// Recovery probe after backoff expiry passes AcquireProbe after pacing and succeeds.
		waitMode.Store(1)
		advance(6 * time.Second)
		data, err := cl.DownloadRange(context.Background(), "pacer-recover", 0, 1)
		if err != nil || string(data) != "OK" {
			t.Fatalf("recovery probe DownloadRange = (%q, %v), want OK", string(data), err)
		}
		if hadDeadline.Load() {
			t.Fatal("expected pacer.Wait to receive caller ctx without RangeAttemptTimeout deadline")
		}
		if serverHits.Load() != 1 {
			t.Fatalf("serverHits after recovery = %d, want 1", serverHits.Load())
		}
	})

	t.Run("context_token_source_honors_range_attempt_timeout", func(t *testing.T) {
		stopTok := make(chan struct{})
		tokenStarted := make(chan struct{})
		var stopOnce, startOnce sync.Once
		releaseTok := func() { stopOnce.Do(func() { close(stopTok) }) }
		var tokenHits atomic.Int32

		tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			tokenHits.Add(1)
			startOnce.Do(func() { close(tokenStarted) })
			<-stopTok
		}))
		t.Cleanup(tokenSrv.Close)
		t.Cleanup(releaseTok)

		var driveHits atomic.Int32
		driveSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			driveHits.Add(1)
			w.Header().Set("Content-Range", "bytes 0-10/11")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("0123456789a"))
		}))
		t.Cleanup(driveSrv.Close)

		pts := newExpiredTokenSource(
			t,
			tokenSrv.URL+"/token",
			tokenSrv.Client(),
			config.Credentials{ClientID: "cid-slow-tok", ClientSecret: "GOCSPX-slow-tok-secret"},
			config.Token{
				AccessToken:  "ya29.expired-slow-tok",
				TokenType:    "Bearer",
				RefreshToken: "1//slow-tok-refresh",
				Expiry:       time.Now().Add(-time.Hour),
				AccountID:    "acct-slow-tok",
				AccountEmail: "slow@example.com",
			},
		)

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient:          NewHTTPClient(pts, nil),
			Endpoint:            driveSrv.URL,
			Offline:             offline,
			RangeAttemptTimeout: 40 * time.Millisecond,
		})

		assertPromptOfflineDownload(t, cl, offline, "slow-refresh", 0, 10, "slow refresh")
		select {
		case <-tokenStarted:
		default:
			t.Fatal("expected token endpoint to be reached before timeout")
		}
		if tokenHits.Load() != 1 {
			t.Fatalf("tokenHits = %d, want 1", tokenHits.Load())
		}
		if driveHits.Load() != 0 {
			t.Fatalf("driveHits = %d, want 0 when token refresh timed out", driveHits.Load())
		}
	})

	dlTruncCall := func(id string, off, length int64) func(*Client) error {
		return func(cl *Client) error {
			_, err := cl.DownloadRange(context.Background(), id, off, length)
			return err
		}
	}
	for _, tc := range []struct {
		name           string
		status         int
		checkSecondHit bool
		rejectEOF      bool
		call           func(*Client) error
	}{
		{"http_403_error_body_read_failure_trips_offline_instead_of_clearing", http.StatusForbidden, true, false, dlTruncCall("trunc-403", 0, 10)},
		{"http_416_error_body_read_failure_trips_offline", http.StatusRequestedRangeNotSatisfiable, false, true, dlTruncCall("trunc-416", 10, 20)},
		{"get_about_403_error_body_read_failure_trips_offline_instead_of_clearing", http.StatusForbidden, true, false, func(cl *Client) error { _, err := cl.GetAbout(context.Background()); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runTruncatedErrorBodyOfflineCase(t, tc.status, tc.checkSecondHit, tc.call, func(err error) {
				if tc.rejectEOF && errors.Is(err, io.EOF) {
					t.Fatalf("interrupted %d body read misclassified as io.EOF: %v", tc.status, err)
				}
				if !errors.Is(err, ErrOffline) {
					t.Fatalf("truncated %d error body err = %v, want ErrOffline", tc.status, err)
				}
			})
		})
	}

	t.Run("context_bearer_transport_closes_req_body_on_token_error_only", func(t *testing.T) {
		trackBody := func(data string) (*trackingCloser, *atomic.Bool) {
			closed := &atomic.Bool{}
			return &trackingCloser{
				r:      strings.NewReader(data),
				closed: closed,
			}, closed
		}

		// 1. Error from TokenSource closes req.Body without calling base.RoundTrip.
		var baseCalls atomic.Int32
		trErr := &contextBearerTransport{
			ts: &failingTokenSource{err: errors.New("token fetch failed")},
			base: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				baseCalls.Add(1)
				return nil, errors.New("should not be reached")
			}),
		}
		body1, closed1 := trackBody("payload-1")
		req1, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://www.googleapis.com/upload/drive/v3/files", body1)
		if resp, err := trErr.RoundTrip(req1); err == nil || resp != nil {
			t.Fatalf("RoundTrip with failing token = (%v, %v), want error", resp, err)
		}
		if baseCalls.Load() != 0 {
			t.Fatalf("baseCalls = %d, want 0", baseCalls.Load())
		}
		if !closed1.Load() {
			t.Fatal("req.Body was not closed on TokenSource error")
		}

		// 2. Empty access token closes req.Body without calling base.RoundTrip.
		trEmpty := &contextBearerTransport{
			ts: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "   "}),
			base: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				baseCalls.Add(1)
				return nil, errors.New("should not be reached")
			}),
		}
		body2, closed2 := trackBody("payload-2")
		req2, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://www.googleapis.com/upload/drive/v3/files", body2)
		if _, err := trEmpty.RoundTrip(req2); !errors.Is(err, auth.ErrAuthRequired) {
			t.Fatalf("RoundTrip with empty token err = %v, want ErrAuthRequired", err)
		}
		if baseCalls.Load() != 0 || !closed2.Load() {
			t.Fatalf("empty token baseCalls=%d closed=%v, want 0 / true", baseCalls.Load(), closed2.Load())
		}

		// 3. Valid token delegates to base.RoundTrip WITHOUT closing req.Body prematurely.
		var bodyClosedAtEntry bool
		trOK := &contextBearerTransport{
			ts: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "ya29.valid", TokenType: "Bearer"}),
			base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				bodyClosedAtEntry = r.Body.(*trackingCloser).closed.Load()
				_ = r.Body.Close()
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
			}),
		}
		body3, closed3 := trackBody("payload-3")
		req3, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://www.googleapis.com/upload/drive/v3/files", body3)
		resp, err := trOK.RoundTrip(req3)
		if err != nil {
			t.Fatalf("valid RoundTrip failed: %v", err)
		}
		_ = resp.Body.Close()
		if bodyClosedAtEntry {
			t.Fatal("contextBearerTransport prematurely closed req.Body before base.RoundTrip")
		}
		if !closed3.Load() {
			t.Fatal("expected base.RoundTrip to close req.Body")
		}
	})

	t.Run("range_attempt_timeout_bounds_stalled_body_and_trips_offline", func(t *testing.T) {
		stopBody := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Range", "bytes 0-99/100")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("head"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			<-stopBody
		}))
		defer srv.Close()
		defer close(stopBody)

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient:          srv.Client(),
			Endpoint:            srv.URL,
			Offline:             offline,
			RangeAttemptTimeout: 40 * time.Millisecond,
		})
		assertPromptOfflineDownload(t, cl, offline, "stalled-body", 0, 99, "stalled body")
	})

	t.Run("truncated_206_and_200_body_trips_offline", func(t *testing.T) {
		var respMode atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if respMode.Load() == 0 {
				w.Header().Set("Content-Range", "bytes 0-9/10")
				w.WriteHeader(http.StatusPartialContent)
			} else {
				w.Header().Set("Content-Length", "10")
				w.WriteHeader(http.StatusOK)
			}
			_, _ = w.Write([]byte("1234"))
		}))
		defer srv.Close()

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Offline:    offline,
		})

		for _, tc := range []struct {
			mode int32
			id   string
		}{
			{0, "trunc-206"},
			{1, "trunc-200"},
		} {
			offline.Reset()
			respMode.Store(tc.mode)
			if _, err := cl.DownloadRange(context.Background(), tc.id, 0, 9); !errors.Is(err, ErrOffline) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("%s err = %v, want ErrOffline + io.ErrUnexpectedEOF", tc.id, err)
			}
			if allow, _ := offline.Allow(); allow {
				t.Fatalf("%s did not trip OfflineTracker", tc.id)
			}
		}
	})

	t.Run("retry_releases_probe_and_respects_backoff_between_attempts", func(t *testing.T) {
		offline, _ := newProbeReadyOfflineTracker()

		var serverHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			serverHits.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		sleepCalled := false
		pacer := NewPacer(PacerOptions{
			RequestsPerSecond: 1000,
			Burst:             1000,
			BaseBackoff:       time.Millisecond,
			MaxBackoff:        5 * time.Millisecond,
			MaxRetries:        3,
			Jitter:            func(d time.Duration) time.Duration { return d },
			Sleep: func(ctx context.Context, _ time.Duration) error {
				sleepCalled = true
				// Probe slot must already be released before retry backoff sleep.
				if allow, _ := offline.Allow(); !allow {
					t.Error("expected probe slot released before retry backoff sleep")
				}
				// Concurrent failure during sleep must block attempt 2 via AcquireProbe().
				offline.RecordNetworkFailure()
				return ctx.Err()
			},
		})

		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      pacer,
			Offline:    offline,
		})

		_, dlErr := cl.DownloadRange(context.Background(), "retry-probe", 0, 3)
		if !sleepCalled {
			t.Fatal("expected retry sleep callback to run after 503")
		}
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("attempt 2 err = %v, want ErrOffline", dlErr)
		}
		if serverHits.Load() != 1 {
			t.Fatalf("serverHits = %d, want 1 (attempt 2 should fail fast without hitting server)", serverHits.Load())
		}
	})

	t.Run("full_ok_partial_skip_transport_error_trips_offline", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeHijackedTruncatedResponse(w, http.StatusOK, "", 20, []byte("abc"))
		}))
		defer srv.Close()

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Offline:    offline,
		})

		_, dlErr := cl.DownloadRange(context.Background(), "hijack-skip", 10, 15)
		if errors.Is(dlErr, io.EOF) {
			t.Fatalf("partial skip transport error misclassified as io.EOF: %v", dlErr)
		}
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("partial skip transport error = %v, want ErrOffline", dlErr)
		}
		if allow, _ := offline.Allow(); allow {
			t.Fatal("partial skip transport error did not trip OfflineTracker")
		}
	})

	t.Run("context_canceled_does_not_trip_offline", func(t *testing.T) {
		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: &http.Client{Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return nil, ctx.Err()
				},
			}},
			Endpoint: "https://127.0.0.1:1",
			Offline:  offline,
		})

		cctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, dlErr := cl.DownloadRange(cctx, "canceled-file", 0, 10); !errors.Is(dlErr, context.Canceled) {
			t.Fatalf("canceled err = %v, want context.Canceled", dlErr)
		}
		if allow, _ := offline.Allow(); !allow {
			t.Fatal("context.Canceled unexpectedly tripped OfflineTracker")
		}
	})
}

func TestDoAPI_RedirectTruncatedBodyHandling(t *testing.T) {
	cases := []struct {
		name           string
		locationTarget string
		targetStatus   int
		targetTrunc    bool
		wantErr        bool
		wantOffline    bool
	}{
		{"followed_to_200", "/redirected-about", http.StatusOK, false, false, false},
		{"rejected_redirect_leaves_online", "https://evil.example.com/exfil", 0, false, true, false},
		{"followed_to_truncated_403", "/redirected-403", http.StatusForbidden, true, true, true},
		{"302_without_location_truncated", "", 0, false, true, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/drive/v3/about":
					if tc.locationTarget != "" {
						loc := tc.locationTarget
						if strings.HasPrefix(loc, "/") {
							loc = srv.URL + loc
						}
						w.Header().Set("Location", loc)
					}
					writeHijackedTruncatedResponse(w, http.StatusFound, "text/html", 128, []byte("{"))
				case "/redirected-about", "/redirected-403":
					if tc.targetTrunc {
						writeHijackedTruncatedResponse(w, tc.targetStatus, "application/json", 128, []byte("{"))
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"user": map[string]any{
							"permissionId": "perm-redir-ok",
							"emailAddress": "redir@example.com",
						},
					})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
			ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "ya29.redir-ok", TokenType: "Bearer"})
			cl := newTestDriveClient(t, ClientOptions{
				HTTPClient: NewHTTPClient(ts, srv.Client().Transport),
				Endpoint:   srv.URL,
				Offline:    offline,
			})

			acct, err := cl.GetAbout(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("GetAbout err = %v, wantErr = %v", err, tc.wantErr)
			}
			if errors.Is(err, ErrOffline) != tc.wantOffline {
				t.Fatalf("errors.Is(err, ErrOffline) = %v (err=%v), want %v", errors.Is(err, ErrOffline), err, tc.wantOffline)
			}
			if !tc.wantErr && (acct.AccountID != "perm-redir-ok" || acct.Email != "redir@example.com") {
				t.Fatalf("GetAbout = %+v, want {perm-redir-ok redir@example.com}", acct)
			}
			allow, retryIn := offline.Allow()
			nextBackoff := offline.RecordNetworkFailure()
			if tc.wantOffline {
				if allow || retryIn <= 0 || nextBackoff <= 5*time.Second {
					t.Fatalf("expected OfflineTracker tripped after %s: allow=%v retryIn=%v nextBackoff=%v", tc.name, allow, retryIn, nextBackoff)
				}
				return
			}
			if !allow || retryIn != 0 {
				t.Fatalf("OfflineTracker.Allow() = (%v, %v), want (true, 0)", allow, retryIn)
			}
			if nextBackoff != 5*time.Second {
				t.Fatalf("unexpected prior failure state in OfflineTracker: first failure backoff = %v, want 5s", nextBackoff)
			}
		})
	}
}

func TestInitialCrawl_DuplicatesAndPOSIXEscaping(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	const rootID = "root-esc-1"
	srv := newCrawlMockServer(t, rootID, func() string { return "tok-esc" }, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"files": []map[string]any{
				driveFileEntry("dup-a", "Report.txt", "text/plain", "10", rootID),
				driveFileEntry("dup-b", "Report.txt", "text/plain", "20", rootID),
				driveFileEntry("slash-doc", "Q1/Plan", MimeTypeDocument, "", rootID),
				driveFileEntry("dotdot-file", "..", "text/plain", "5", rootID),
			},
		})
	}, nil)

	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
	})

	res, err := InitialCrawl(ctx, cl, st)
	if err != nil {
		t.Fatalf("InitialCrawl: %v", err)
	}
	if res.Inserted != 4 || res.DiscardedOrphans != 0 {
		t.Fatalf("CrawlResult = %+v, want Inserted=4 Discarded=0", res)
	}

	if _, err := st.LookupChild(ctx, store.RootNodeID, "Report.txt"); err != nil {
		t.Fatalf("Report.txt lookup: %v", err)
	}
	if _, err := st.LookupChild(ctx, store.RootNodeID, "Report (2).txt"); err != nil {
		t.Fatalf("Report (2).txt lookup: %v", err)
	}
	if n, err := st.LookupChild(ctx, store.RootNodeID, "Q1\u2215Plan.gdoc"); err != nil || n.DriveName != "Q1/Plan" {
		t.Fatalf("escaped doc lookup = (%+v, %v)", n, err)
	}
	if n, err := st.LookupChild(ctx, store.RootNodeID, "\u2024\u2024"); err != nil || n.DriveName != ".." {
		t.Fatalf("escaped .. lookup = (%+v, %v)", n, err)
	}
}

func TestINV_FUSE_03_ExpiredTokenOfflineTripsBackoff(t *testing.T) {
	const (
		clientSecret = "GOCSPX-synthetic-offline-secret"
		expiredTok   = "ya29.synthetic-offline-expired"
		refreshTok   = "1//synthetic-offline-refresh"
	)

	var tokenDials atomic.Int32
	offlineTransport := &http.Transport{
		DialContext: func(_ context.Context, network, _ string) (net.Conn, error) {
			tokenDials.Add(1)
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("network unreachable")}
		},
	}

	pts := newExpiredTokenSource(
		t,
		"https://127.0.0.1:1/token",
		&http.Client{Transport: offlineTransport},
		config.Credentials{ClientID: "cid-offline", ClientSecret: clientSecret},
		config.Token{
			AccessToken:  expiredTok,
			TokenType:    "Bearer",
			RefreshToken: refreshTok,
			Expiry:       time.Now().Add(-time.Hour),
			AccountID:    "acct-offline",
			AccountEmail: "offline@example.com",
		},
	)

	offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: NewHTTPClient(pts, offlineTransport),
		Endpoint:   "https://127.0.0.1:1",
		Offline:    offline,
	})

	// First read attempts refresh -> transport error -> trips sticky offline backoff -> ErrOffline.
	_, dlErr := cl.DownloadRange(context.Background(), "offline-file", 0, 10)
	if !errors.Is(dlErr, ErrOffline) {
		t.Fatalf("1st DownloadRange with expired token offline err = %v, want ErrOffline", dlErr)
	}
	for _, secret := range []string{clientSecret, expiredTok, refreshTok} {
		if strings.Contains(dlErr.Error(), secret) {
			t.Fatalf("offline error leaked secret %q: %v", secret, dlErr)
		}
	}
	if tokenDials.Load() != 1 {
		t.Fatalf("tokenDials = %d, want 1", tokenDials.Load())
	}

	// Second immediate read must fail fast with ErrOffline WITHOUT retrying token endpoint dial.
	_, dlErr2 := cl.DownloadRange(context.Background(), "offline-file", 0, 10)
	if !errors.Is(dlErr2, ErrOffline) {
		t.Fatalf("2nd DownloadRange err = %v, want ErrOffline", dlErr2)
	}
	if tokenDials.Load() != 1 {
		t.Fatalf("2nd DownloadRange dialed token endpoint (%d times), want fail-fast 1", tokenDials.Load())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type trackingCloser struct {
	r      io.Reader
	closed *atomic.Bool
}

func (tc *trackingCloser) Read(p []byte) (int, error) { return tc.r.Read(p) }

func (tc *trackingCloser) Close() error {
	tc.closed.Store(true)
	return nil
}

func TestNewHTTPClient_RedirectPolicyAndTransportTimeouts(t *testing.T) {
	tr := NewDriveTransport()
	if tr.DialContext == nil {
		t.Fatal("NewDriveTransport().DialContext must not be nil")
	}
	if tr.TLSHandshakeTimeout != 5*time.Second {
		t.Fatalf("TLSHandshakeTimeout = %v, want 5s", tr.TLSHandshakeTimeout)
	}
	if tr.ResponseHeaderTimeout != 30*time.Second {
		t.Fatalf("ResponseHeaderTimeout = %v, want 30s", tr.ResponseHeaderTimeout)
	}

	const wantBearer = "Bearer ya29.synthetic-redirect-check"
	ts := oauth2.StaticTokenSource(&oauth2.Token{
		AccessToken: "ya29.synthetic-redirect-check",
		TokenType:   "Bearer",
	})

	for _, tc := range []struct {
		name        string
		startURL    string
		redirectURL string
		targetHost  string
		wantAllow   bool
	}{
		{"blocks_cross_origin_https_redirect_with_bearer", "https://www.googleapis.com/drive/v3/files/abc?alt=media", "https://evil.example.org/steal", "evil.example.org", false},
		{"blocks_loopback_to_external_https_redirect_with_bearer", "https://127.0.0.1/drive/v3/files/abc", "https://evil.example.org/steal-from-loopback", "evil.example.org", false},
		{"allows_loopback_to_loopback_redirect_with_bearer", "http://127.0.0.1:8443/drive/v3/files/abc", "http://localhost:8443/drive/v3/files/abc", "localhost", true},
		{"blocks_https_to_http_downgrade_redirect", "https://www.googleapis.com/drive/v3/files/abc?alt=media", "http://www.googleapis.com/downgrade", "www.googleapis.com", false},
		{"allows_trusted_google_https_redirect", "https://www.googleapis.com/drive/v3/files/abc?alt=media", "https://lh3.googleusercontent.com/content/123", "lh3.googleusercontent.com", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				hops         atomic.Int32
				targetCalled atomic.Int32
				gotAuth      string
			)
			rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if hops.Add(1) == 1 {
					return &http.Response{
						StatusCode: http.StatusFound,
						Header:     http.Header{"Location": []string{tc.redirectURL}},
						Body:       http.NoBody,
						Request:    r,
					}, nil
				}
				if r.URL.Hostname() != tc.targetHost {
					return nil, fmt.Errorf("unexpected host %s", r.URL.Hostname())
				}
				targetCalled.Add(1)
				gotAuth = r.Header.Get("Authorization")
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("ok")),
					Request:    r,
				}, nil
			})

			hc := NewHTTPClient(ts, rt)
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, tc.startURL, nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			resp, doErr := hc.Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			if tc.wantAllow {
				if doErr != nil {
					t.Fatalf("redirect unexpectedly failed: %v", doErr)
				}
				if targetCalled.Load() != 1 || gotAuth != wantBearer {
					t.Fatalf("targetCalled=%d gotAuth=%q, want 1 / %q", targetCalled.Load(), gotAuth, wantBearer)
				}
				return
			}
			if doErr == nil || targetCalled.Load() != 0 {
				t.Fatalf("expected redirect refusal with 0 target calls, err=%v calls=%d", doErr, targetCalled.Load())
			}
		})
	}
}

func TestInitialCrawl_AbortedCrawlLeavesNoPartialStateAndRetryReconciles(t *testing.T) {
	t.Run("aborted_crawl_writes_zero_nodes_or_tokens", func(t *testing.T) {
		ctx := context.Background()
		st := openTestStore(t)

		const rootID = "root-abort-1"
		var failPage2 atomic.Bool
		failPage2.Store(true)

		srv := newCrawlMockServer(t, rootID, func() string { return "tok-abort-1" }, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("pageToken") == "page-2" {
				if failPage2.Load() {
					w.WriteHeader(http.StatusForbidden)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"error": map[string]any{
							"code":    403,
							"message": "aborted page 2",
							"errors":  []map[string]string{{"reason": "insufficientFilePermissions"}},
						},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{
						driveFileEntry("page2-file", "Page2.txt", "text/plain", "15", rootID),
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextPageToken": "page-2",
				"files": []map[string]any{
					driveFileEntry("page1-dir", "Dir1", MimeTypeFolder, "", rootID),
					driveFileEntry("page1-file", "Page1.txt", "text/plain", "10", "page1-dir"),
				},
			})
		}, nil)

		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
		})

		if _, err := InitialCrawl(ctx, cl, st); err == nil {
			t.Fatal("expected aborted InitialCrawl error on page 2")
		}

		// Zero SQLite mutations must remain after aborted crawl.
		rootNode, err := st.GetNode(ctx, store.RootNodeID)
		if err != nil {
			t.Fatalf("GetNode(1): %v", err)
		}
		if rootNode.DriveID != nil {
			t.Fatalf("aborted crawl persisted root DriveID = %q, want nil", *rootNode.DriveID)
		}
		ss, err := st.GetSyncState(ctx)
		if err != nil {
			t.Fatalf("GetSyncState: %v", err)
		}
		if ss.RootDriveID != "" || ss.StartPageToken != "" {
			t.Fatalf("aborted crawl mutated sync_state: %+v", ss)
		}
		children, err := st.ListChildren(ctx, store.RootNodeID)
		if err != nil {
			t.Fatalf("ListChildren(1): %v", err)
		}
		if len(children) != 0 {
			t.Fatalf("aborted crawl left %d child rows under root", len(children))
		}

		// Retrying after transient abort succeeds on the same Store.
		failPage2.Store(false)
		res, err := InitialCrawl(ctx, cl, st)
		if err != nil || res.Inserted != 3 {
			t.Fatalf("retry InitialCrawl = (%+v, %v), want Inserted=3", res, err)
		}
	})

	t.Run("retry_crawl_reconciles_stale_clean_rows_and_preserves_pinned_and_dirty", func(t *testing.T) {
		ctx := context.Background()
		st := openTestStore(t)

		const rootID = "root-reconcile-1"
		var phase atomic.Int32
		srv := newCrawlMockServer(
			t,
			rootID,
			func() string {
				if phase.Load() == 0 {
					return "tok-phase-1"
				}
				return "tok-phase-2"
			},
			func(w http.ResponseWriter, _ *http.Request) {
				if phase.Load() == 0 {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"files": []map[string]any{
							driveFileEntry("old-nested", "OldNested", MimeTypeFolder, "", rootID),
							driveFileEntry("old-nested-sub", "Sub", MimeTypeFolder, "", "old-nested"),
							driveFileEntry("old-clean-leaf", "stale.bin", "application/octet-stream", "100", "old-nested-sub"),
							driveFileEntry("dirty-chain", "DirtyChain", MimeTypeFolder, "", rootID),
							driveFileEntry("dirty-sub", "DirtySub", MimeTypeFolder, "", "dirty-chain"),
							driveFileEntry("dirty-leaf", "local_edit.txt", "text/plain", "20", "dirty-sub"),
							driveFileEntry("pin-chain", "PinChain", MimeTypeFolder, "", rootID),
							driveFileEntry("pin-sub", "PinnedSub", MimeTypeFolder, "", "pin-chain"),
							driveFileEntry("clean-under-pin", "stale_pin_child.txt", "text/plain", "8", "pin-sub"),
							driveFileEntry("keep-dir", "KeepMe", MimeTypeFolder, "", rootID),
							driveFileEntry("keep-file", "keep.txt", "text/plain", "5", "keep-dir"),
						},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{
						driveFileEntry("keep-dir", "KeepMe", MimeTypeFolder, "", rootID),
						driveFileEntry("keep-file", "keep.txt", "text/plain", "5", "keep-dir"),
						driveFileEntry("fresh-file", "Fresh.txt", "text/plain", "9", rootID),
					},
				})
			},
			nil,
		)

		cl := newTestDriveClient(t, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
		})

		res1, err := InitialCrawl(ctx, cl, st)
		if err != nil || res1.Inserted != 11 {
			t.Fatalf("phase 1 InitialCrawl = (%+v, %v), want Inserted=11", res1, err)
		}

		dirtyLeaf, err := st.GetByDriveID(ctx, "dirty-leaf")
		if err != nil {
			t.Fatalf("GetByDriveID dirty-leaf: %v", err)
		}
		if err := st.SetDirty(ctx, dirtyLeaf.NodeID, true); err != nil {
			t.Fatalf("SetDirty: %v", err)
		}
		pinSub, err := st.GetByDriveID(ctx, "pin-sub")
		if err != nil {
			t.Fatalf("GetByDriveID pin-sub: %v", err)
		}
		if err := st.SetDirectPin(ctx, pinSub.NodeID, true); err != nil {
			t.Fatalf("SetDirectPin: %v", err)
		}

		phase.Store(1)
		res2, err := InitialCrawl(ctx, cl, st)
		if err != nil || res2.Inserted != 3 || res2.StartPageToken != "tok-phase-2" {
			t.Fatalf("phase 2 InitialCrawl = (%+v, %v), want Inserted=3 tok-phase-2", res2, err)
		}

		for _, removedID := range []string{"old-nested", "old-nested-sub", "old-clean-leaf"} {
			if _, gErr := st.GetByDriveID(ctx, removedID); !errors.Is(gErr, store.ErrNotFound) {
				t.Fatalf("stale clean node %q survived retry InitialCrawl: err=%v", removedID, gErr)
			}
		}
		for _, keptID := range []string{"dirty-chain", "dirty-sub", "dirty-leaf", "pin-chain", "pin-sub", "clean-under-pin", "keep-dir", "keep-file", "fresh-file"} {
			if _, gErr := st.GetByDriveID(ctx, keptID); gErr != nil {
				t.Fatalf("preserved node %q missing after retry InitialCrawl: %v", keptID, gErr)
			}
		}

		ss2, err := st.GetSyncState(ctx)
		if err != nil || ss2.StartPageToken != "tok-phase-2" {
			t.Fatalf("sync_state after phase 2 = (%+v, %v), want tok-phase-2", ss2, err)
		}
	})
}

func TestClient_VerifyFileVersion(t *testing.T) {
	var serverMeta atomic.Value
	serverMeta.Store(map[string]any{
		"id":             "drv-meta-1",
		"size":           "4096",
		"md5Checksum":    "md5-v1",
		"headRevisionId": "rev-v1",
		"trashed":        false,
	})
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path != "/drive/v3/files/drv-meta-1" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("supportsAllDrives") != "false" {
			t.Errorf("supportsAllDrives = %q, want false", r.URL.Query().Get("supportsAllDrives"))
		}
		fields := r.URL.Query().Get("fields")
		for _, want := range []string{"id", "size", "md5Checksum", "headRevisionId", "trashed"} {
			if !strings.Contains(fields, want) {
				t.Errorf("fields %q missing %q", fields, want)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(serverMeta.Load())
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
	})

	// nil context must fail explicitly without falling back to context.Background().
	//nolint:staticcheck // Intentionally testing nil context rejection (go:S8196).
	if _, err := cl.GetFileMetadata(nil, "drv-meta-1"); err == nil {
		t.Fatal("GetFileMetadata(nil) expected error")
	}
	//nolint:staticcheck // Intentionally testing nil context rejection (go:S8196).
	if err := cl.VerifyFileVersion(nil, "drv-meta-1", "rev-v1", "md5-v1", 4096); err == nil {
		t.Fatal("VerifyFileVersion(nil) expected error")
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP calls for nil ctx, got %d", hits.Load())
	}

	for _, badID := range []string{"", " ", ".", "..", "dir/file"} {
		if _, err := cl.GetFileMetadata(context.Background(), badID); err == nil {
			t.Fatalf("GetFileMetadata(%q) expected error", badID)
		}
	}

	// Both revision and MD5 empty must fail closed with ErrRevisionMismatch without calling server.
	if err := cl.VerifyFileVersion(context.Background(), "drv-meta-1", "", "  ", 4096); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("empty validators VerifyFileVersion err = %v, want ErrRevisionMismatch", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP calls when validators are empty, got %d", hits.Load())
	}

	if err := cl.VerifyFileVersion(context.Background(), "drv-meta-1", "rev-v1", "md5-v1", 4096); err != nil {
		t.Fatalf("matching VerifyFileVersion: %v", err)
	}

	metaMap := func(size, md5, rev string, trashed bool) map[string]any {
		return map[string]any{"id": "drv-meta-1", "size": size, "md5Checksum": md5, "headRevisionId": rev, "trashed": trashed}
	}
	mismatchCases := []struct {
		name    string
		meta    map[string]any
		expRev  string
		expMD5  string
		expSize int64
	}{
		{"trashed", metaMap("4096", "md5-v1", "rev-v1", true), "rev-v1", "md5-v1", 4096},
		{"size_changed", metaMap("8192", "md5-v1", "rev-v1", false), "rev-v1", "md5-v1", 4096},
		{"revision_changed", metaMap("4096", "md5-v1", "rev-v2", false), "rev-v1", "md5-v1", 4096},
		{"unexpected_revision_when_empty_expected", metaMap("4096", "md5-v1", "rev-v2", false), "", "md5-v1", 4096},
		{"md5_changed", metaMap("4096", "md5-v2", "rev-v1", false), "rev-v1", "md5-v1", 4096},
	}
	for _, tc := range mismatchCases {
		t.Run(tc.name, func(t *testing.T) {
			serverMeta.Store(tc.meta)
			err := cl.VerifyFileVersion(context.Background(), "drv-meta-1", tc.expRev, tc.expMD5, tc.expSize)
			if !errors.Is(err, ErrRevisionMismatch) {
				t.Fatalf("VerifyFileVersion(%s) err = %v, want ErrRevisionMismatch", tc.name, err)
			}
		})
	}
}
