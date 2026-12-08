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
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-rk-1"})
		case "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID})
		case "/drive/v3/files":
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
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl, err := NewClient(ctx, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
		Pacer:      fastTestPacer(),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("alt") == "media" {
			mediaCalls.Add(1)
			http.Error(w, "media download forbidden during crawl", http.StatusInternalServerError)
			return
		}

		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/drive/v3/about":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": map[string]any{
					"permissionId": "perm-user-42",
					"emailAddress": "dev@example.com",
				},
			})
		case "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"startPageToken": startToken,
			})
		case "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": rootID,
			})
		case "/drive/v3/files":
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
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl, err := NewClient(ctx, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
		Pacer:      fastTestPacer(),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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

	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0: // 206 Partial Content
			rng := r.Header.Get("Range")
			switch rng {
			case "bytes=4-9":
				w.Header().Set("Content-Range", "bytes 4-9/16")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[4:10])
			case "bytes=12-99":
				w.Header().Set("Content-Range", "bytes 12-15/16")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[12:16])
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
			w.Header().Set("Content-Range", "bytes 0-5/16")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[0:6])
		case 3: // 206 truncated body
			w.Header().Set("Content-Range", "bytes 0-7/16")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[0:4])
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

	cl, err := NewClient(ctx, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
		Pacer:      fastTestPacer(),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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
		cl, err := NewClient(ctx, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      pacer,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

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

				cl, err := NewClient(ctx, ClientOptions{
					HTTPClient: srv.Client(),
					Endpoint:   srv.URL,
					Pacer:      fastTestPacer(),
				})
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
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
		cl, err := NewClient(ctx, ClientOptions{
			HTTPClient: NewHTTPClient(ts, http.DefaultTransport),
			Endpoint:   "https://127.0.0.1:1",
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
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
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
		advance := func(d time.Duration) {
			nowMu.Lock()
			curTime = curTime.Add(d)
			nowMu.Unlock()
		}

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

		cl, err := NewClient(ctx, ClientOptions{
			HTTPClient: &http.Client{Transport: tr},
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		// 1st call attempts dial, fails, enters 5s backoff.
		if _, dlErr := cl.DownloadRange(ctx, "f1", 0, 4); !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("1st DownloadRange err = %v, want ErrOffline", dlErr)
		}
		if dialAttempts.Load() != 1 {
			t.Fatalf("dialAttempts = %d, want 1", dialAttempts.Load())
		}

		// Consecutive calls inside 5s window fail fast WITHOUT dialing.
		advance(2 * time.Second)
		if _, dlErr := cl.DownloadRange(ctx, "f1", 0, 4); !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("2nd DownloadRange err = %v, want ErrOffline", dlErr)
		}
		if dialAttempts.Load() != 1 {
			t.Fatalf("dialAttempts during backoff = %d, want 1 (must fail fast)", dialAttempts.Load())
		}

		// Advance past 5s -> 1 probe permitted; probe fails -> doubles to 10s.
		advance(4 * time.Second)
		if _, dlErr := cl.DownloadRange(ctx, "f1", 0, 4); !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("probe 1 err = %v, want ErrOffline", dlErr)
		}
		if dialAttempts.Load() != 2 {
			t.Fatalf("dialAttempts after 1st backoff = %d, want 2", dialAttempts.Load())
		}

		// Inside 10s window -> fail fast; verify doubling up to 30s cap directly too.
		advance(9 * time.Second)
		if _, dlErr := cl.DownloadRange(ctx, "f1", 0, 4); !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("inside 10s window err = %v, want ErrOffline", dlErr)
		}
		if dialAttempts.Load() != 2 {
			t.Fatalf("dialAttempts inside 10s window = %d, want 2", dialAttempts.Load())
		}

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
		if allow2, _ := offline.Allow(); allow2 {
			t.Fatal("expected Allow()==false while probe in flight")
		}
		if allow3, _, _, _ := offline.AcquireProbe(); allow3 {
			t.Fatal("expected second concurrent AcquireProbe rejected while probe in flight")
		}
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
		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: &http.Client{Transport: tr},
			Endpoint:   "http://" + ln.Addr().String(),
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		start := time.Now()
		_, dlErr := cl.DownloadRange(context.Background(), "slow-file", 0, 100)
		elapsed := time.Since(start)
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("slow server err = %v, want ErrOffline", dlErr)
		}
		if elapsed > time.Second {
			t.Fatalf("slow server took %v, expected prompt timeout failure", elapsed)
		}
		if allow, _ := offline.Allow(); allow {
			t.Fatal("expected OfflineTracker to enter backoff after timeout")
		}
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
		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: &http.Client{Transport: tr},
			Endpoint:   "http://127.0.0.1:1",
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		start := time.Now()
		_, dlErr := cl.DownloadRange(context.Background(), "connect-timeout", 0, 100)
		elapsed := time.Since(start)
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("connect timeout err = %v, want ErrOffline", dlErr)
		}
		if elapsed > time.Second {
			t.Fatalf("connect timeout took %v, expected prompt failure well under 30s ResponseHeaderTimeout", elapsed)
		}
		if allow, _ := offline.Allow(); allow {
			t.Fatal("expected OfflineTracker to enter backoff after connect timeout")
		}
	})

	t.Run("stale_success_does_not_clear_newer_offline_failure", func(t *testing.T) {
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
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
		nowMu.Lock()
		curTime = curTime.Add(6 * time.Second)
		nowMu.Unlock()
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
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})

		// Initial failure enters 5s backoff.
		if d := offline.RecordNetworkFailure(); d != 5*time.Second {
			t.Fatalf("first RecordNetworkFailure = %v, want 5s", d)
		}
		nowMu.Lock()
		curTime = curTime.Add(6 * time.Second)
		nowMu.Unlock()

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
		nowMu.Lock()
		curTime = curTime.Add(11 * time.Second)
		nowMu.Unlock()
		if allow, _ := offline.Allow(); allow {
			t.Fatal("Allow() permitted second concurrent probe while probe #1 still in flight")
		}
		if allow2, _, _, _ := offline.AcquireProbe(); allow2 {
			t.Fatal("AcquireProbe() admitted second concurrent probe while probe #1 still in flight")
		}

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
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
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

		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient:          srv.Client(),
			Endpoint:            srv.URL,
			Pacer:               pacer,
			Offline:             offline,
			RangeAttemptTimeout: 50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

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
		nowMu.Lock()
		curTime = curTime.Add(6 * time.Second)
		nowMu.Unlock()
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
		base := t.TempDir()
		mgr := config.NewManager(config.Paths{
			ConfigDir:  filepath.Join(base, "config"),
			StateDir:   filepath.Join(base, "state"),
			DataDir:    filepath.Join(base, "data"),
			RuntimeDir: filepath.Join(base, "runtime"),
			MountDir:   filepath.Join(base, "mount"),
		})
		if err := mgr.SaveCredentials(config.Credentials{
			ClientID:     "cid-slow-tok",
			ClientSecret: "GOCSPX-slow-tok-secret",
		}); err != nil {
			t.Fatalf("SaveCredentials: %v", err)
		}
		if err := mgr.SaveToken(config.Token{
			AccessToken:  "ya29.expired-slow-tok",
			TokenType:    "Bearer",
			RefreshToken: "1//slow-tok-refresh",
			Expiry:       time.Now().Add(-time.Hour),
			AccountID:    "acct-slow-tok",
			AccountEmail: "slow@example.com",
		}); err != nil {
			t.Fatalf("SaveToken: %v", err)
		}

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

		pts, err := auth.NewPersistentTokenSource(auth.TokenSourceOptions{
			ConfigManager: mgr,
			Endpoint: oauth2.Endpoint{
				AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
				TokenURL: tokenSrv.URL + "/token",
			},
			HTTPClient: tokenSrv.Client(),
		})
		if err != nil {
			t.Fatalf("NewPersistentTokenSource: %v", err)
		}

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient:          NewHTTPClient(pts, nil),
			Endpoint:            driveSrv.URL,
			Pacer:               fastTestPacer(),
			Offline:             offline,
			RangeAttemptTimeout: 40 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		start := time.Now()
		_, dlErr := cl.DownloadRange(context.Background(), "slow-refresh", 0, 10)
		elapsed := time.Since(start)
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("slow refresh err = %v, want ErrOffline", dlErr)
		}
		if elapsed > time.Second {
			t.Fatalf("slow refresh took %v, expected prompt RangeAttemptTimeout ~40ms instead of 30s", elapsed)
		}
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
		if allow, _ := offline.Allow(); allow {
			t.Fatal("slow refresh timeout did not trip OfflineTracker")
		}
	})

	t.Run("http_403_error_body_read_failure_trips_offline_instead_of_clearing", func(t *testing.T) {
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})
		// Begin in offline backoff (failures=1 -> 5s), then advance to permit probe.
		offline.RecordNetworkFailure()
		nowMu.Lock()
		curTime = curTime.Add(6 * time.Second)
		nowMu.Unlock()

		var serverHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			serverHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "128")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("{"))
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
		}))
		defer srv.Close()

		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		_, dlErr := cl.DownloadRange(context.Background(), "trunc-403", 0, 10)
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("truncated 403 error body err = %v, want ErrOffline", dlErr)
		}
		// Must enter 10s doubled backoff (not cleared back to online!).
		allow, retryIn := offline.Allow()
		if allow || retryIn < 9*time.Second {
			t.Fatalf("OfflineTracker.Allow() after truncated 403 = (%v, %v), want false with doubled ~10s backoff", allow, retryIn)
		}

		// Consecutive call fails fast without dialing server.
		if _, dlErr2 := cl.DownloadRange(context.Background(), "trunc-403", 0, 10); !errors.Is(dlErr2, ErrOffline) {
			t.Fatalf("second DownloadRange err = %v, want ErrOffline", dlErr2)
		}
		if serverHits.Load() != 1 {
			t.Fatalf("serverHits = %d, want 1", serverHits.Load())
		}
	})

	t.Run("http_416_error_body_read_failure_trips_offline", func(t *testing.T) {
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})
		offline.RecordNetworkFailure()
		nowMu.Lock()
		curTime = curTime.Add(6 * time.Second)
		nowMu.Unlock()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "128")
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			_, _ = w.Write([]byte("{"))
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
		}))
		defer srv.Close()

		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		_, dlErr := cl.DownloadRange(context.Background(), "trunc-416", 10, 20)
		if errors.Is(dlErr, io.EOF) {
			t.Fatalf("interrupted 416 body read misclassified as io.EOF: %v", dlErr)
		}
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("interrupted 416 body read err = %v, want ErrOffline", dlErr)
		}
		if allow, retryIn := offline.Allow(); allow || retryIn < 9*time.Second {
			t.Fatalf("OfflineTracker.Allow() after interrupted 416 = (%v, %v), want false ~10s backoff", allow, retryIn)
		}
	})

	t.Run("get_about_403_error_body_read_failure_trips_offline_instead_of_clearing", func(t *testing.T) {
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})
		offline.RecordNetworkFailure()
		nowMu.Lock()
		curTime = curTime.Add(6 * time.Second)
		nowMu.Unlock()

		var serverHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			serverHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "128")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("{"))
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
		}))
		defer srv.Close()

		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		if _, aboutErr := cl.GetAbout(context.Background()); !errors.Is(aboutErr, ErrOffline) {
			t.Fatalf("GetAbout truncated 403 err = %v, want ErrOffline", aboutErr)
		}
		if allow, retryIn := offline.Allow(); allow || retryIn < 9*time.Second {
			t.Fatalf("OfflineTracker.Allow() after GetAbout truncated 403 = (%v, %v), want false ~10s backoff", allow, retryIn)
		}
		if _, aboutErr2 := cl.GetAbout(context.Background()); !errors.Is(aboutErr2, ErrOffline) {
			t.Fatalf("second GetAbout err = %v, want ErrOffline", aboutErr2)
		}
		if serverHits.Load() != 1 {
			t.Fatalf("serverHits = %d, want 1", serverHits.Load())
		}
	})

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
		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient:          srv.Client(),
			Endpoint:            srv.URL,
			Pacer:               fastTestPacer(),
			Offline:             offline,
			RangeAttemptTimeout: 40 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		start := time.Now()
		_, dlErr := cl.DownloadRange(context.Background(), "stalled-body", 0, 99)
		elapsed := time.Since(start)
		if !errors.Is(dlErr, ErrOffline) {
			t.Fatalf("stalled body err = %v, want ErrOffline", dlErr)
		}
		if elapsed > time.Second {
			t.Fatalf("stalled body took %v, expected prompt RangeAttemptTimeout", elapsed)
		}
		if allow, _ := offline.Allow(); allow {
			t.Fatal("stalled body timeout did not trip OfflineTracker")
		}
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
		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		// Truncated 206 -> ErrOffline + io.ErrUnexpectedEOF and trips OfflineTracker.
		if _, err := cl.DownloadRange(context.Background(), "trunc-206", 0, 9); !errors.Is(err, ErrOffline) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated 206 err = %v, want ErrOffline + io.ErrUnexpectedEOF", err)
		}
		if allow, _ := offline.Allow(); allow {
			t.Fatal("truncated 206 did not trip OfflineTracker")
		}

		offline.Reset()
		respMode.Store(1)
		// Truncated 200 -> ErrOffline + io.ErrUnexpectedEOF and trips OfflineTracker.
		if _, err := cl.DownloadRange(context.Background(), "trunc-200", 0, 9); !errors.Is(err, ErrOffline) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated 200 err = %v, want ErrOffline + io.ErrUnexpectedEOF", err)
		}
		if allow, _ := offline.Allow(); allow {
			t.Fatal("truncated 200 did not trip OfflineTracker")
		}
	})

	t.Run("retry_releases_probe_and_respects_backoff_between_attempts", func(t *testing.T) {
		var nowMu sync.Mutex
		curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return curTime
		}
		offline := NewOfflineTracker(OfflineOptions{
			Base: 5 * time.Second,
			Max:  30 * time.Second,
			Now:  nowFn,
		})

		// Start in offline state, then advance past 5s window so attempt 1 acquires probe.
		offline.RecordNetworkFailure()
		nowMu.Lock()
		curTime = curTime.Add(6 * time.Second)
		nowMu.Unlock()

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

		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      pacer,
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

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
			w.Header().Set("Content-Length", "20")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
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
		}))
		defer srv.Close()

		offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
			Offline:    offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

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
		cl, err := NewClient(context.Background(), ClientOptions{
			HTTPClient: &http.Client{Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return nil, ctx.Err()
				},
			}},
			Endpoint: "https://127.0.0.1:1",
			Pacer:    fastTestPacer(),
			Offline:  offline,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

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

func TestInitialCrawl_DuplicatesAndPOSIXEscaping(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	const rootID = "root-esc-1"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/drive/v3/changes/startPageToken":
			_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-esc"})
		case "/drive/v3/files/root":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID})
		case "/drive/v3/files":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{
					{
						"id":       "dup-a",
						"name":     "Report.txt",
						"mimeType": "text/plain",
						"size":     "10",
						"parents":  []string{rootID},
					},
					{
						"id":       "dup-b",
						"name":     "Report.txt",
						"mimeType": "text/plain",
						"size":     "20",
						"parents":  []string{rootID},
					},
					{
						"id":       "slash-doc",
						"name":     "Q1/Plan",
						"mimeType": MimeTypeDocument,
						"parents":  []string{rootID},
					},
					{
						"id":       "dotdot-file",
						"name":     "..",
						"mimeType": "text/plain",
						"size":     "5",
						"parents":  []string{rootID},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl, err := NewClient(ctx, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
		Pacer:      fastTestPacer(),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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
	base := t.TempDir()
	mgr := config.NewManager(config.Paths{
		ConfigDir:  filepath.Join(base, "config"),
		StateDir:   filepath.Join(base, "state"),
		DataDir:    filepath.Join(base, "data"),
		RuntimeDir: filepath.Join(base, "runtime"),
		MountDir:   filepath.Join(base, "mount"),
	})

	const (
		clientSecret = "GOCSPX-synthetic-offline-secret"
		expiredTok   = "ya29.synthetic-offline-expired"
		refreshTok   = "1//synthetic-offline-refresh"
	)
	if err := mgr.SaveCredentials(config.Credentials{
		ClientID:     "cid-offline",
		ClientSecret: clientSecret,
	}); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	if err := mgr.SaveToken(config.Token{
		AccessToken:  expiredTok,
		TokenType:    "Bearer",
		RefreshToken: refreshTok,
		Expiry:       time.Now().Add(-time.Hour),
		AccountID:    "acct-offline",
		AccountEmail: "offline@example.com",
	}); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}

	var tokenDials atomic.Int32
	offlineTransport := &http.Transport{
		DialContext: func(_ context.Context, network, _ string) (net.Conn, error) {
			tokenDials.Add(1)
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("network unreachable")}
		},
	}

	pts, err := auth.NewPersistentTokenSource(auth.TokenSourceOptions{
		ConfigManager: mgr,
		Endpoint: oauth2.Endpoint{
			AuthURL:   "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL:  "https://127.0.0.1:1/token",
			AuthStyle: oauth2.AuthStyleInParams,
		},
		HTTPClient: &http.Client{Transport: offlineTransport},
	})
	if err != nil {
		t.Fatalf("NewPersistentTokenSource: %v", err)
	}

	offline := NewOfflineTracker(OfflineOptions{Base: 5 * time.Second, Max: 30 * time.Second})
	cl, err := NewClient(context.Background(), ClientOptions{
		HTTPClient: NewHTTPClient(pts, offlineTransport),
		Endpoint:   "https://127.0.0.1:1",
		Pacer:      fastTestPacer(),
		Offline:    offline,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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

	ts := oauth2.StaticTokenSource(&oauth2.Token{
		AccessToken: "ya29.synthetic-redirect-check",
		TokenType:   "Bearer",
	})

	t.Run("blocks_cross_origin_https_redirect_with_bearer", func(t *testing.T) {
		var untrustedCalled atomic.Int32
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Hostname() {
			case "www.googleapis.com":
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"https://evil.example.org/steal"}},
					Body:       http.NoBody,
					Request:    r,
				}, nil
			case "evil.example.org":
				untrustedCalled.Add(1)
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
			default:
				return nil, fmt.Errorf("unexpected host %s", r.URL.Hostname())
			}
		})

		hc := NewHTTPClient(ts, rt)
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://www.googleapis.com/drive/v3/files/abc?alt=media", nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		resp, doErr := hc.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if doErr == nil {
			t.Fatal("expected error blocking cross-origin HTTPS redirect with Bearer token")
		}
		if untrustedCalled.Load() != 0 {
			t.Fatalf("untrusted redirect target called %d times, want 0", untrustedCalled.Load())
		}
	})

	t.Run("blocks_loopback_to_external_https_redirect_with_bearer", func(t *testing.T) {
		var externalCalled atomic.Int32
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Hostname() {
			case "127.0.0.1":
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"https://evil.example.org/steal-from-loopback"}},
					Body:       http.NoBody,
					Request:    r,
				}, nil
			case "evil.example.org":
				externalCalled.Add(1)
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
			default:
				return nil, fmt.Errorf("unexpected host %s", r.URL.Hostname())
			}
		})

		hc := NewHTTPClient(ts, rt)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://127.0.0.1/drive/v3/files/abc", nil)
		resp, doErr := hc.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if doErr == nil {
			t.Fatal("expected error blocking loopback -> external redirect with Bearer token")
		}
		if externalCalled.Load() != 0 {
			t.Fatalf("external target called %d times, want 0", externalCalled.Load())
		}
	})

	t.Run("allows_loopback_to_loopback_redirect_with_bearer", func(t *testing.T) {
		var gotAuth string
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Hostname() {
			case "127.0.0.1":
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"http://localhost:8443/drive/v3/files/abc"}},
					Body:       http.NoBody,
					Request:    r,
				}, nil
			case "localhost":
				gotAuth = r.Header.Get("Authorization")
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("loopback-ok")),
					Request:    r,
				}, nil
			default:
				return nil, fmt.Errorf("unexpected host %s", r.URL.Hostname())
			}
		})

		hc := NewHTTPClient(ts, rt)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://127.0.0.1:8443/drive/v3/files/abc", nil)
		resp, doErr := hc.Do(req)
		if doErr != nil {
			t.Fatalf("loopback -> loopback redirect failed: %v", doErr)
		}
		_ = resp.Body.Close()
		if gotAuth != "Bearer ya29.synthetic-redirect-check" {
			t.Fatalf("loopback redirect Authorization header = %q", gotAuth)
		}
	})

	t.Run("blocks_https_to_http_downgrade_redirect", func(t *testing.T) {
		var downgradeCalled atomic.Int32
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Scheme == "https" {
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"http://www.googleapis.com/downgrade"}},
					Body:       http.NoBody,
					Request:    r,
				}, nil
			}
			downgradeCalled.Add(1)
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
		})

		hc := NewHTTPClient(ts, rt)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://www.googleapis.com/drive/v3/files/abc?alt=media", nil)
		resp, doErr := hc.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if doErr == nil || downgradeCalled.Load() != 0 {
			t.Fatalf("expected downgrade refusal with 0 calls, err=%v calls=%d", doErr, downgradeCalled.Load())
		}
	})

	t.Run("allows_trusted_google_https_redirect", func(t *testing.T) {
		var mediaAuth string
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Hostname() {
			case "www.googleapis.com":
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"https://lh3.googleusercontent.com/content/123"}},
					Body:       http.NoBody,
					Request:    r,
				}, nil
			case "lh3.googleusercontent.com":
				mediaAuth = r.Header.Get("Authorization")
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("ok")),
					Request:    r,
				}, nil
			default:
				return nil, fmt.Errorf("unexpected host %s", r.URL.Hostname())
			}
		})

		hc := NewHTTPClient(ts, rt)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://www.googleapis.com/drive/v3/files/abc?alt=media", nil)
		resp, doErr := hc.Do(req)
		if doErr != nil {
			t.Fatalf("trusted googleusercontent redirect failed: %v", doErr)
		}
		_ = resp.Body.Close()
		if mediaAuth != "Bearer ya29.synthetic-redirect-check" {
			t.Fatalf("trusted Google host auth header mismatch: %q", mediaAuth)
		}
	})
}

func TestInitialCrawl_AbortedCrawlLeavesNoPartialStateAndRetryReconciles(t *testing.T) {
	t.Run("aborted_crawl_writes_zero_nodes_or_tokens", func(t *testing.T) {
		ctx := context.Background()
		st := openTestStore(t)

		const rootID = "root-abort-1"
		var failPage2 atomic.Bool
		failPage2.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/drive/v3/changes/startPageToken":
				_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-abort-1"})
			case "/drive/v3/files/root":
				_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID})
			case "/drive/v3/files":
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
							{
								"id":       "page2-file",
								"name":     "Page2.txt",
								"mimeType": "text/plain",
								"size":     "15",
								"parents":  []string{rootID},
							},
						},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"nextPageToken": "page-2",
					"files": []map[string]any{
						{
							"id":       "page1-dir",
							"name":     "Dir1",
							"mimeType": MimeTypeFolder,
							"parents":  []string{rootID},
						},
						{
							"id":       "page1-file",
							"name":     "Page1.txt",
							"mimeType": "text/plain",
							"size":     "10",
							"parents":  []string{"page1-dir"},
						},
					},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		cl, err := NewClient(ctx, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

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
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/drive/v3/changes/startPageToken":
				if phase.Load() == 0 {
					_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-phase-1"})
				} else {
					_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": "tok-phase-2"})
				}
			case "/drive/v3/files/root":
				_ = json.NewEncoder(w).Encode(map[string]any{"id": rootID})
			case "/drive/v3/files":
				if phase.Load() == 0 {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"files": []map[string]any{
							{"id": "old-nested", "name": "OldNested", "mimeType": MimeTypeFolder, "parents": []string{rootID}},
							{"id": "old-nested-sub", "name": "Sub", "mimeType": MimeTypeFolder, "parents": []string{"old-nested"}},
							{"id": "old-clean-leaf", "name": "stale.bin", "mimeType": "application/octet-stream", "size": "100", "parents": []string{"old-nested-sub"}},
							{"id": "dirty-chain", "name": "DirtyChain", "mimeType": MimeTypeFolder, "parents": []string{rootID}},
							{"id": "dirty-sub", "name": "DirtySub", "mimeType": MimeTypeFolder, "parents": []string{"dirty-chain"}},
							{"id": "dirty-leaf", "name": "local_edit.txt", "mimeType": "text/plain", "size": "20", "parents": []string{"dirty-sub"}},
							{"id": "pin-chain", "name": "PinChain", "mimeType": MimeTypeFolder, "parents": []string{rootID}},
							{"id": "pin-sub", "name": "PinnedSub", "mimeType": MimeTypeFolder, "parents": []string{"pin-chain"}},
							{"id": "clean-under-pin", "name": "stale_pin_child.txt", "mimeType": "text/plain", "size": "8", "parents": []string{"pin-sub"}},
							{"id": "keep-dir", "name": "KeepMe", "mimeType": MimeTypeFolder, "parents": []string{rootID}},
							{"id": "keep-file", "name": "keep.txt", "mimeType": "text/plain", "size": "5", "parents": []string{"keep-dir"}},
						},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{
						{"id": "keep-dir", "name": "KeepMe", "mimeType": MimeTypeFolder, "parents": []string{rootID}},
						{"id": "keep-file", "name": "keep.txt", "mimeType": "text/plain", "size": "5", "parents": []string{"keep-dir"}},
						{"id": "fresh-file", "name": "Fresh.txt", "mimeType": "text/plain", "size": "9", "parents": []string{rootID}},
					},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		cl, err := NewClient(ctx, ClientOptions{
			HTTPClient: srv.Client(),
			Endpoint:   srv.URL,
			Pacer:      fastTestPacer(),
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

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

		for _, removedID := range []string{"old-nested", "old-nested-sub", "old-clean-leaf", "clean-under-pin"} {
			if _, gErr := st.GetByDriveID(ctx, removedID); !errors.Is(gErr, store.ErrNotFound) {
				t.Fatalf("stale clean node %q survived retry InitialCrawl: err=%v", removedID, gErr)
			}
		}
		for _, keptID := range []string{"dirty-chain", "dirty-sub", "dirty-leaf", "pin-chain", "pin-sub", "keep-dir", "keep-file", "fresh-file"} {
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
