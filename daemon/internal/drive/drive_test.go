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

	// Valid https webViewLink is preserved verbatim.
	validURL := "https://docs.google.com/spreadsheets/d/sheet-1/edit?usp=drivesdk"
	validData, err := MarshalStub(RemoteFile{
		ID:          "sheet-1",
		MimeType:    MimeTypeSpreadsheet,
		WebViewLink: validURL,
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
		allowProbe, _, releaseProbe := offline.AcquireProbe()
		if !allowProbe {
			t.Fatal("expected single probe acquired after 10s window")
		}
		if allow2, _ := offline.Allow(); allow2 {
			t.Fatal("expected Allow()==false while probe in flight")
		}
		if allow3, _, _ := offline.AcquireProbe(); allow3 {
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

	t.Run("connect_timeout_fails_promptly_and_trips_offline", func(t *testing.T) {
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

func TestNewHTTPClient_RedirectPolicyAndTransportTimeouts(t *testing.T) {
	tr := NewDriveTransport()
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
