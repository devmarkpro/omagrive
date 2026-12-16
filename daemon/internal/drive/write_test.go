package drive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/api/googleapi"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
)

type recordedUploadServer struct {
	mu            sync.Mutex
	calls         []string
	uploaded      []byte
	sessionPath   string
	sessionFileID string
	createdIDs    map[string]bool
	expireOnce    atomic.Bool
	returnHost    string
	doneOnProbe   bool
	force403      string
}

func newMockUploadServer(t *testing.T, totalSize int64) (*httptest.Server, *recordedUploadServer) {
	t.Helper()
	st := &recordedUploadServer{
		sessionPath: "/upload/session-1",
		createdIDs:  make(map[string]bool),
	}
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		st.calls = append(st.calls, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
		st.mu.Unlock()

		if st.force403 != "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]any{
					"code":    403,
					"message": st.force403,
					"errors":  []map[string]string{{"reason": st.force403}},
				},
			})
			return
		}

		// Resumable initiation: POST /upload/drive/v3/files or PATCH /upload/drive/v3/files/<id>
		if (r.Method == http.MethodPost || r.Method == http.MethodPatch) && strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
			if r.Method == http.MethodPost {
				var initMeta map[string]any
				_ = json.NewDecoder(r.Body).Decode(&initMeta)
				suppliedID, _ := initMeta["id"].(string)
				st.mu.Lock()
				if suppliedID != "" && st.createdIDs[suppliedID] {
					st.mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"error": map[string]any{"code": 409, "message": "File already exists"},
					})
					return
				}
				st.sessionFileID = suppliedID
				st.mu.Unlock()
			}
			loc := srv.URL + st.sessionPath
			if st.returnHost != "" {
				loc = st.returnHost + st.sessionPath
			}
			w.Header().Set("Location", loc)
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/upload/session") {
			if st.expireOnce.Swap(false) {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			cr := r.Header.Get("Content-Range")
			if strings.HasPrefix(cr, "bytes */") {
				if st.doneOnProbe {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"id":             "drv-resumed",
						"name":           "resumed.bin",
						"size":           fmt.Sprintf("%d", totalSize),
						"headRevisionId": "rev-probe-done",
						"md5Checksum":    "md5done",
					})
					return
				}
				st.mu.Lock()
				curLen := len(st.uploaded)
				st.mu.Unlock()
				if curLen > 0 {
					w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", curLen-1))
				}
				w.WriteHeader(http.StatusPermanentRedirect)
				return
			}

			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			st.mu.Lock()
			curOffset := int64(len(st.uploaded))
			validRange := false
			if totalSize == 0 && cr == "" && len(body) == 0 {
				validRange = true
			} else if strings.HasPrefix(cr, "bytes ") {
				rangePart, totalPart, hasSlash := strings.Cut(strings.TrimPrefix(cr, "bytes "), "/")
				startPart, endPart, hasDash := strings.Cut(rangePart, "-")
				if hasSlash && hasDash {
					sVal, sErr := strconv.ParseInt(startPart, 10, 64)
					eVal, eErr := strconv.ParseInt(endPart, 10, 64)
					tVal, tErr := strconv.ParseInt(totalPart, 10, 64)
					if sErr == nil && eErr == nil && tErr == nil &&
						len(body) > 0 && sVal == curOffset && eVal == curOffset+int64(len(body))-1 && tVal == totalSize {
						validRange = true
					}
				}
			}
			if !validRange {
				st.mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if len(body) > 0 {
				st.uploaded = append(st.uploaded, body...)
			}
			uploadedLen := int64(len(st.uploaded))
			fileID := st.sessionFileID
			if fileID == "" {
				fileID = "drv-uploaded-1"
			}
			if uploadedLen >= totalSize {
				st.createdIDs[fileID] = true
			}
			st.mu.Unlock()

			if uploadedLen < totalSize {
				w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", uploadedLen-1))
				w.WriteHeader(http.StatusPermanentRedirect)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             fileID,
				"name":           "data.bin",
				"size":           fmt.Sprintf("%d", uploadedLen),
				"headRevisionId": "rev-u1",
				"md5Checksum":    "md5u1",
				"webViewLink":    "https://drive.google.com/file/d/" + fileID + "/view",
			})
			return
		}

		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)
	return srv, st
}

func TestResumableCreateZeroBytesAndMultiChunk(t *testing.T) {
	ctx := context.Background()

	t.Run("multi_chunk_on_uri_before_first_put", func(t *testing.T) {
		payload := []byte("0123456789")
		srv, st := newMockUploadServer(t, int64(len(payload)))
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		var onURICalledWith string
		var sawURIAtFirstPUT bool
		meta, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
			ParentDriveID: "",
			Name:          "data.bin",
			MimeType:      "application/octet-stream",
			ModifiedTime:  time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC).UnixNano(),
			Content:       bytes.NewReader(payload),
			Size:          int64(len(payload)),
			ChunkSize:     4,
			OnURI: func(uri string) error {
				onURICalledWith = uri
				st.mu.Lock()
				sawURIAtFirstPUT = len(st.uploaded) == 0
				st.mu.Unlock()
				return nil
			},
		})
		if err != nil {
			t.Fatalf("CreateFileResumable: %v", err)
		}
		if onURICalledWith != srv.URL+"/upload/session-1" || !sawURIAtFirstPUT {
			t.Fatalf("OnURI check failed: uri=%q beforePUT=%v", onURICalledWith, sawURIAtFirstPUT)
		}
		if meta.ID != "drv-uploaded-1" || meta.Size != 10 || meta.HeadRevisionID != "rev-u1" {
			t.Fatalf("unexpected meta: %+v", meta)
		}
		if !bytes.Equal(st.uploaded, payload) {
			t.Fatalf("uploaded = %q, want %q", st.uploaded, payload)
		}
	})

	t.Run("quantum_256k_multi_chunk_upload", func(t *testing.T) {
		const quantum int64 = 256 * 1024
		payload := bytes.Repeat([]byte("Q"), int(quantum)+17)
		srv, st := newMockUploadServer(t, int64(len(payload)))
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		meta, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
			Name:      "quantum.bin",
			Content:   bytes.NewReader(payload),
			Size:      int64(len(payload)),
			ChunkSize: quantum,
		})
		if err != nil {
			t.Fatalf("256 KiB quantum CreateFileResumable: %v", err)
		}
		if meta.Size != int64(len(payload)) || !bytes.Equal(st.uploaded, payload) {
			t.Fatalf("quantum uploaded mismatch: metaSize=%d uploaded=%d", meta.Size, len(st.uploaded))
		}
		if len(st.calls) != 3 {
			t.Fatalf("calls = %v, want 3 (init + 256KiB chunk + final 17B chunk)", st.calls)
		}
	})

	t.Run("zero_byte_upload", func(t *testing.T) {
		srv, st := newMockUploadServer(t, 0)
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		meta, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
			ParentDriveID: "parent-1",
			Name:          "empty.txt",
			Size:          0,
		})
		if err != nil {
			t.Fatalf("zero-byte CreateFileResumable: %v", err)
		}
		if meta.ID != "drv-uploaded-1" || meta.Size != 0 {
			t.Fatalf("unexpected zero-byte meta: %+v", meta)
		}
		if len(st.calls) != 2 {
			t.Fatalf("calls = %v, want 2 (init + 0-byte PUT)", st.calls)
		}
	})

	t.Run("pregenerated_id_and_conflict", func(t *testing.T) {
		payload := []byte("conflict-id-test")
		srv, st := newMockUploadServer(t, int64(len(payload)))
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		for _, badID := range []string{" ", "../escape", "a/b"} {
			if _, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
				PreGeneratedID: badID,
				Name:           "bad.bin",
				Content:        bytes.NewReader(payload),
				Size:           int64(len(payload)),
			}); err == nil {
				t.Fatalf("expected invalid PreGeneratedID %q rejected", badID)
			}
		}
		if len(st.calls) != 0 {
			t.Fatalf("expected 0 HTTP calls for invalid PreGeneratedID, got %v", st.calls)
		}

		meta, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
			PreGeneratedID: "pregen-file-99",
			Name:           "conflict.bin",
			Content:        bytes.NewReader(payload),
			Size:           int64(len(payload)),
		})
		if err != nil || meta.ID != "pregen-file-99" {
			t.Fatalf("CreateFileResumable PreGeneratedID = (%+v, %v)", meta, err)
		}
		if _, dupErr := cl.CreateFileResumable(ctx, ResumableUploadRequest{
			PreGeneratedID: "pregen-file-99",
			Name:           "conflict.bin",
			Content:        bytes.NewReader(payload),
			Size:           int64(len(payload)),
		}); !errors.Is(dupErr, ErrConflict) {
			t.Fatalf("duplicate PreGeneratedID err = %v, want ErrConflict", dupErr)
		}
	})
}

func TestResumableUpdateProbeExpiredFallbackAndHostLock(t *testing.T) {
	ctx := context.Background()

	t.Run("resume_from_existing_uri_308", func(t *testing.T) {
		payload := []byte("abcdefghij")
		srv, st := newMockUploadServer(t, int64(len(payload)))
		// Simulate server already having bytes [0..4).
		st.uploaded = append([]byte(nil), payload[:4]...)
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		meta, err := cl.UpdateFileResumable(ctx, ResumableUploadRequest{
			DriveID:     "drv-existing",
			Content:     bytes.NewReader(payload),
			Size:        int64(len(payload)),
			ExistingURI: srv.URL + "/upload/session-1",
			ChunkSize:   3,
		})
		if err != nil {
			t.Fatalf("UpdateFileResumable resume: %v", err)
		}
		if meta.ID != "drv-uploaded-1" || !bytes.Equal(st.uploaded, payload) {
			t.Fatalf("resumed upload mismatch: meta=%+v uploaded=%q", meta, st.uploaded)
		}
	})

	t.Run("probe_200_completes_immediately", func(t *testing.T) {
		srv, st := newMockUploadServer(t, 10)
		st.doneOnProbe = true
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		meta, err := cl.UpdateFileResumable(ctx, ResumableUploadRequest{
			DriveID:     "drv-existing",
			Content:     bytes.NewReader(make([]byte, 10)),
			Size:        10,
			ExistingURI: srv.URL + "/upload/session-1",
		})
		if err != nil {
			t.Fatalf("probe 200 err = %v", err)
		}
		if meta.ID != "drv-resumed" || meta.HeadRevisionID != "rev-probe-done" {
			t.Fatalf("unexpected probe-done meta: %+v", meta)
		}
	})

	t.Run("expired_404_restarts_fresh_session", func(t *testing.T) {
		payload := []byte("hello!")
		srv, st := newMockUploadServer(t, int64(len(payload)))
		st.expireOnce.Store(true)
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		var newURIs []string
		meta, err := cl.UpdateFileResumable(ctx, ResumableUploadRequest{
			DriveID:     "drv-expired",
			Content:     bytes.NewReader(payload),
			Size:        int64(len(payload)),
			ExistingURI: srv.URL + "/upload/session-1",
			ChunkSize:   1024,
			OnURI: func(uri string) error {
				newURIs = append(newURIs, uri)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("expired URI fallback err = %v", err)
		}
		if len(newURIs) != 1 || meta.ID != "drv-uploaded-1" || !bytes.Equal(st.uploaded, payload) {
			t.Fatalf("unexpected fallback result: newURIs=%v uploaded=%q meta=%+v", newURIs, st.uploaded, meta)
		}
	})

	t.Run("host_mismatch_rejected_INV_SEC_02", func(t *testing.T) {
		srv, st := newMockUploadServer(t, 4)
		cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

		// Caller ExistingURI targeting evil host must be rejected before any request.
		if _, err := cl.UpdateFileResumable(ctx, ResumableUploadRequest{
			DriveID:     "drv-1",
			Content:     bytes.NewReader([]byte("abcd")),
			Size:        4,
			ExistingURI: "https://evil.example/upload/session",
		}); !errors.Is(err, ErrUploadHostMismatch) {
			t.Fatalf("evil ExistingURI err = %v, want ErrUploadHostMismatch", err)
		}
		if len(st.calls) != 0 {
			t.Fatalf("expected 0 HTTP calls for invalid ExistingURI, got %v", st.calls)
		}

		// Malicious Location redirect returned by server must also fail closed.
		st.returnHost = "https://attacker.invalid"
		if _, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
			Name:    "secret.txt",
			Content: bytes.NewReader([]byte("abcd")),
			Size:    4,
		}); !errors.Is(err, ErrUploadHostMismatch) {
			t.Fatalf("evil Location err = %v, want ErrUploadHostMismatch", err)
		}
	})
}

func TestFolderPatchMetaChildrenAndErrorClassification(t *testing.T) {
	ctx := context.Background()
	var patchBody map[string]any
	var listQuery string
	var listCalls atomic.Int32
	createdIDs := make(map[string]bool)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/files/generateIds"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ids": []string{"pregen-dir-1"}})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/files"):
			var reqBody map[string]any
			_ = json.NewDecoder(r.Body).Decode(&reqBody)
			id := "drv-dir-1"
			if supplied, _ := reqBody["id"].(string); supplied != "" {
				id = supplied
			}
			if createdIDs[id] {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error": map[string]any{"code": 409, "message": "File already exists"},
				})
				return
			}
			createdIDs[id] = true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":          id,
				"name":        reqBody["name"],
				"mimeType":    MimeTypeFolder,
				"parents":     reqBody["parents"],
				"webViewLink": "https://drive.google.com/drive/folders/" + id,
			})
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/files/"):
			_ = json.NewDecoder(r.Body).Decode(&patchBody)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       "drv-file-1",
				"name":     "renamed.txt",
				"trashed":  patchBody["trashed"],
				"mimeType": "text/plain",
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/files/drv-file-1"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             "drv-file-1",
				"name":           "meta.txt",
				"size":           "42",
				"headRevisionId": "rev-m",
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/files"):
			listQuery = r.URL.Query().Get("q")
			listCalls.Add(1)
			if strings.Contains(listQuery, "drv-dir-paged") && r.URL.Query().Get("pageToken") == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"nextPageToken": "page-2",
					"files":         []map[string]any{},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{{"id": "child-1"}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

	genID, err := cl.GenerateFileID(ctx)
	if err != nil || genID != "pregen-dir-1" {
		t.Fatalf("GenerateFileID = (%q, %v)", genID, err)
	}
	dirMeta, err := cl.CreateFolder(ctx, "", "NewFolder", 1700000000_000000000, genID)
	if err != nil || dirMeta.ID != "pregen-dir-1" || dirMeta.MimeType != MimeTypeFolder {
		t.Fatalf("CreateFolder = (%+v, %v)", dirMeta, err)
	}
	if _, dupErr := cl.CreateFolder(ctx, "", "NewFolder", 1700000000_000000000, genID); !errors.Is(dupErr, ErrConflict) {
		t.Fatalf("duplicate CreateFolder err = %v, want ErrConflict", dupErr)
	}

	trashedTrue := true
	newName := "renamed.txt"
	newTime := int64(1700000005_000000000)
	patched, err := cl.PatchFileMetadata(ctx, "drv-file-1", MetadataPatch{
		Name:          &newName,
		AddParents:    []string{"p-new"},
		RemoveParents: []string{"p-old"},
		Trashed:       &trashedTrue,
		ModifiedTime:  &newTime,
	})
	if err != nil || !patched.Trashed || patched.Name != "renamed.txt" {
		t.Fatalf("PatchFileMetadata = (%+v, %v)", patched, err)
	}

	// Ensure trashed=false is explicitly sent via ForceSendFields.
	trashedFalse := false
	if _, err := cl.PatchFileMetadata(ctx, "drv-file-1", MetadataPatch{Trashed: &trashedFalse}); err != nil {
		t.Fatalf("PatchFileMetadata untrash: %v", err)
	}
	if v, ok := patchBody["trashed"]; !ok || v != false {
		t.Fatalf("expected trashed=false sent explicitly, got patchBody=%v", patchBody)
	}

	gotMeta, err := cl.GetFileMeta(ctx, "drv-file-1")
	if err != nil || gotMeta.Size != 42 || gotMeta.HeadRevisionID != "rev-m" {
		t.Fatalf("GetFileMeta = (%+v, %v)", gotMeta, err)
	}

	listCalls.Store(0)
	hasChildren, err := cl.HasNonTrashedChildren(ctx, "drv-dir-paged")
	if err != nil || !hasChildren || listCalls.Load() != 2 || !strings.Contains(listQuery, "'drv-dir-paged' in parents and trashed = false") {
		t.Fatalf("paged HasNonTrashedChildren = (%v, %v) calls=%d query=%q", hasChildren, err, listCalls.Load(), listQuery)
	}

	// Verify terminal vs retryable error classification helpers.
	quotaSrv, quotaState := newMockUploadServer(t, 4)
	quotaState.force403 = "storageQuotaExceeded"
	qClient := newTestDriveClient(t, ClientOptions{HTTPClient: quotaSrv.Client(), Endpoint: quotaSrv.URL})
	_, quotaErr := qClient.CreateFolder(ctx, "root", "fail", 0, "")
	if !errors.Is(quotaErr, ErrStorageQuotaExceeded) || !IsTerminalDriveError(quotaErr) || IsRetryableDriveError(quotaErr) {
		t.Fatalf("storageQuotaExceeded classification failed: err=%v term=%v retry=%v", quotaErr, IsTerminalDriveError(quotaErr), IsRetryableDriveError(quotaErr))
	}

	// Confirm mock upload fixture rejects mismatched Content-Range offsets.
	badRangeSrv, _ := newMockUploadServer(t, 8)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, badRangeSrv.URL+"/upload/session-1", strings.NewReader("abcd"))
	req.Header.Set("Content-Range", "bytes 1-4/8")
	resp, rErr := badRangeSrv.Client().Do(req)
	if rErr != nil {
		t.Fatalf("mock PUT bad Content-Range: %v", rErr)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on mismatched Content-Range, got %d", resp.StatusCode)
	}

	gRateLimit := &googleapi.Error{Code: 403, Errors: []googleapi.ErrorItem{{Reason: "rateLimitExceeded"}}}
	gBadReq := &googleapi.Error{Code: 400}
	g503 := &googleapi.Error{Code: 503}
	if IsTerminalDriveError(gRateLimit) || !IsRetryableDriveError(gRateLimit) {
		t.Fatal("expected 403 rateLimitExceeded to be retryable")
	}
	if !IsTerminalDriveError(gBadReq) || IsRetryableDriveError(gBadReq) {
		t.Fatal("expected 400 to be terminal")
	}
	if IsTerminalDriveError(g503) || !IsRetryableDriveError(g503) {
		t.Fatal("expected 503 to be retryable")
	}
	if IsTerminalDriveError(auth.ErrAuthRequired) || IsRetryableDriveError(auth.ErrAuthRequired) {
		t.Fatal("expected ErrAuthRequired to be neither terminal nor generic-retryable")
	}
}

func TestWriteSecurityRedactionRedirectLockAndQuota(t *testing.T) {
	ctx := context.Background()

	// 1. ErrUploadHostMismatch must omit raw userinfo & query tokens.
	srv, st := newMockUploadServer(t, 4)
	cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})
	secretURI := "https://alice:topsecret@evil.example/upload?access_token=ya29.supersecret"
	_, hostErr := cl.UpdateFileResumable(ctx, ResumableUploadRequest{
		DriveID:     "drv-sec",
		Content:     bytes.NewReader([]byte("abcd")),
		Size:        4,
		ExistingURI: secretURI,
	})
	if !errors.Is(hostErr, ErrUploadHostMismatch) {
		t.Fatalf("expected ErrUploadHostMismatch, got %v", hostErr)
	}
	for _, leak := range []string{"topsecret", "ya29.supersecret", "access_token", "alice"} {
		if strings.Contains(hostErr.Error(), leak) {
			t.Fatalf("ErrUploadHostMismatch leaked %q: %v", leak, hostErr)
		}
	}

	// 2. parseUploadRangeHeader redacts Bearer/ya29 and rejects MaxInt64 overflow.
	if _, rErr := parseUploadRangeHeader("bytes=0-99999999999999999999"); rErr == nil {
		t.Fatal("expected parse error for oversized range")
	}
	if _, rErr := parseUploadRangeHeader(fmt.Sprintf("bytes=0-%d", math.MaxInt64)); rErr == nil {
		t.Fatal("expected MaxInt64 overflow rejection")
	}
	if _, rErr := parseUploadRangeHeader("Bearer ya29.range-secret"); rErr == nil || strings.Contains(rErr.Error(), "ya29.range-secret") {
		t.Fatalf("expected redacted Range error, got %v", rErr)
	}

	// 3. 3xx redirect from initiation/PUT fails closed without following redirect target.
	var redirectTargetHit atomic.Bool
	evilTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectTargetHit.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer evilTarget.Close()

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", evilTarget.URL+"/steal")
		w.WriteHeader(http.StatusFound)
	}))
	defer redirSrv.Close()
	rClient := newTestDriveClient(t, ClientOptions{HTTPClient: redirSrv.Client(), Endpoint: redirSrv.URL})
	if _, rErr := rClient.CreateFileResumable(ctx, ResumableUploadRequest{Name: "x.txt", Size: 0}); !errors.Is(rErr, ErrUploadHostMismatch) {
		t.Fatalf("expected ErrUploadHostMismatch on 302 redirect, got %v", rErr)
	}
	if redirectTargetHit.Load() {
		t.Fatal("3xx redirect target was unexpectedly contacted")
	}

	// 4. CreateFileResumable and UpdateFileResumable propagate ErrStorageQuotaExceeded.
	st.force403 = "storageQuotaExceeded"
	if _, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{Name: "q.bin", Size: 0}); !errors.Is(err, ErrStorageQuotaExceeded) {
		t.Fatalf("CreateFileResumable quota err = %v, want ErrStorageQuotaExceeded", err)
	}
	if _, err := cl.UpdateFileResumable(ctx, ResumableUploadRequest{DriveID: "drv-q", Size: 0}); !errors.Is(err, ErrStorageQuotaExceeded) {
		t.Fatalf("UpdateFileResumable quota err = %v, want ErrStorageQuotaExceeded", err)
	}
}

func TestResumableUploadReprobesAfterChunk503(t *testing.T) {
	ctx := context.Background()
	const (
		chunkSize = int64(256 * 1024)
		totalSize = int64(512 * 1024)
	)
	payload := make([]byte, totalSize)
	for i := range payload {
		payload[i] = byte((i*17 + 5) % 251)
	}

	type testCase struct {
		name               string
		failChunkIndex     int
		probeDoneAfterFail bool
	}
	for _, tc := range []testCase{
		{name: "mid-chunk 503 reprobes to 308 offset", failChunkIndex: 1, probeDoneAfterFail: false},
		{name: "final-chunk 503 reprobes to 200 FileMeta", failChunkIndex: 2, probeDoneAfterFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu           sync.Mutex
				uploaded     []byte
				putCount     int
				reSentRange  string
				probeCalls   int
				chunk0Header = fmt.Sprintf("bytes 0-%d/%d", chunkSize-1, totalSize)
			)

			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
					w.Header().Set("Location", srv.URL+"/upload/sess-503")
					w.WriteHeader(http.StatusOK)
					return
				}
				if r.Method == http.MethodPut && r.URL.Path == "/upload/sess-503" {
					cr := r.Header.Get("Content-Range")
					if strings.HasPrefix(cr, "bytes */") {
						mu.Lock()
						probeCalls++
						curLen := len(uploaded)
						done := tc.probeDoneAfterFail && curLen == int(totalSize)
						mu.Unlock()
						if done {
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(http.StatusOK)
							_ = json.NewEncoder(w).Encode(map[string]any{
								"id":             "drv-503-done",
								"name":           "done.bin",
								"size":           strconv.FormatInt(totalSize, 10),
								"headRevisionId": "rev-done",
							})
							return
						}
						if curLen > 0 {
							w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", curLen-1))
						}
						w.WriteHeader(http.StatusPermanentRedirect)
						return
					}

					body, _ := io.ReadAll(r.Body)
					mu.Lock()
					putCount++
					callIdx := putCount
					if callIdx > 1 && cr == chunk0Header && tc.failChunkIndex == 1 {
						reSentRange = cr
						mu.Unlock()
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					uploaded = append(uploaded, body...)
					curLen := len(uploaded)
					mu.Unlock()

					if callIdx == tc.failChunkIndex {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if int64(curLen) < totalSize {
						w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", curLen-1))
						w.WriteHeader(http.StatusPermanentRedirect)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"id":             "drv-503-ok",
						"name":           "ok.bin",
						"size":           strconv.FormatInt(totalSize, 10),
						"headRevisionId": "rev-ok",
					})
					return
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			defer srv.Close()

			cl := newTestDriveClient(t, ClientOptions{
				HTTPClient: srv.Client(),
				Endpoint:   srv.URL,
			})
			meta, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
				Name:      "reprobe.bin",
				Size:      totalSize,
				ChunkSize: chunkSize,
				Content:   bytes.NewReader(payload),
			})
			if err != nil {
				t.Fatalf("CreateFileResumable: %v", err)
			}
			mu.Lock()
			gotUploaded := append([]byte(nil), uploaded...)
			gotReSent := reSentRange
			gotProbes := probeCalls
			mu.Unlock()

			if gotReSent != "" {
				t.Fatalf("client re-sent committed chunk range %q instead of probing after 503", gotReSent)
			}
			if gotProbes != 1 {
				t.Fatalf("probeCalls = %d, want 1", gotProbes)
			}
			if !bytes.Equal(gotUploaded, payload) {
				t.Fatalf("uploaded payload mismatch: len=%d want=%d", len(gotUploaded), len(payload))
			}
			if tc.probeDoneAfterFail && meta.ID != "drv-503-done" {
				t.Fatalf("meta.ID = %q, want drv-503-done", meta.ID)
			}
		})
	}
}

func TestResumableInitiationEmptyLocationRetryable(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})
	_, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
		Name: "no-loc.txt",
		Size: 0,
	})
	if err == nil {
		t.Fatal("expected error on 200 initiation missing Location header")
	}
	if errors.Is(err, ErrUploadHostMismatch) {
		t.Fatalf("empty Location err = %v, must not be ErrUploadHostMismatch", err)
	}
	if IsTerminalDriveError(err) {
		t.Fatalf("empty Location err = %v, must be retryable (not terminal)", err)
	}
}

func TestCreateFolderPregenIDValidationAndEmptyResumableStatusCheck(t *testing.T) {
	ctx := context.Background()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
			w.Header().Set("Location", srv.URL+"/upload/empty-308")
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodPut && r.URL.Path == "/upload/empty-308" {
			w.WriteHeader(http.StatusPermanentRedirect)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})
	if _, err := cl.CreateFolder(ctx, "", "FolderA", 0, "../bad"); err == nil {
		t.Fatal("expected CreateFolder to reject invalid pregeneratedID ../bad")
	}
	if _, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
		Name: "empty-308.txt",
		Size: 0,
	}); err == nil || !strings.Contains(err.Error(), "unexpected empty resumable status 308") {
		t.Fatalf("expected unexpected empty resumable status 308 error, got %v", err)
	}
}

func TestResumableUploadBoundedRetriesOnRewindLoop(t *testing.T) {
	ctx := context.Background()
	const chunkSize = int64(256 * 1024)
	const totalSize = int64(512 * 1024)
	payload := bytes.Repeat([]byte("R"), int(totalSize))

	var (
		mu          sync.Mutex
		putAttempts int
	)
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
			w.Header().Set("Location", srv.URL+"/upload/rewind-loop")
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodPut && r.URL.Path == "/upload/rewind-loop" {
			cr := r.Header.Get("Content-Range")
			if strings.HasPrefix(cr, "bytes */") {
				// Rewind probe offset back to 0 (no Range header on 308) even though chunk 0 already reached 308.
				w.WriteHeader(http.StatusPermanentRedirect)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			if strings.HasPrefix(cr, "bytes 0-") {
				w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", chunkSize-1))
				w.WriteHeader(http.StatusPermanentRedirect)
				return
			}
			mu.Lock()
			putAttempts++
			curAttempts := putAttempts
			mu.Unlock()
			if curAttempts > 10 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{
		HTTPClient: srv.Client(),
		Endpoint:   srv.URL,
		Pacer:      NewPacer(PacerOptions{MaxRetries: 2, BaseBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond}),
	})
	_, err := cl.CreateFileResumable(ctx, ResumableUploadRequest{
		Name:      "rewind-loop.bin",
		Size:      totalSize,
		ChunkSize: chunkSize,
		Content:   bytes.NewReader(payload),
	})
	if err == nil {
		t.Fatal("expected bounded retry exhaustion error on rewind loop, got nil")
	}
	mu.Lock()
	gotAttempts := putAttempts
	mu.Unlock()
	if gotAttempts != 3 {
		t.Fatalf("chunk-1 failure attempts = %d, want 3 (initial + 2 retries bounded by highWaterOffset)", gotAttempts)
	}
}

func TestProbeResumableUploadStatusesAndOriginLock(t *testing.T) {
	ctx := context.Background()
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/upload/probe-item" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch mode.Load() {
		case 0:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             "drv-probe-done",
				"name":           "done.bin",
				"size":           "10",
				"headRevisionId": "rev-probe-done",
			})
		case 1:
			w.Header().Set("Range", "bytes=0-3")
			w.WriteHeader(http.StatusPermanentRedirect)
		case 2:
			w.WriteHeader(http.StatusGone)
		}
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})
	sessionURI := srv.URL + "/upload/probe-item"

	meta, expired, err := cl.ProbeResumableUpload(ctx, sessionURI, 10)
	if err != nil || expired || meta == nil || meta.ID != "drv-probe-done" || meta.HeadRevisionID != "rev-probe-done" {
		t.Fatalf("ProbeResumableUpload(200) = (%+v, expired=%v, err=%v)", meta, expired, err)
	}

	mode.Store(1)
	meta, expired, err = cl.ProbeResumableUpload(ctx, sessionURI, 10)
	if err != nil || expired || meta != nil {
		t.Fatalf("ProbeResumableUpload(308) = (%+v, expired=%v, err=%v), want (nil, false, nil)", meta, expired, err)
	}

	mode.Store(2)
	meta, expired, err = cl.ProbeResumableUpload(ctx, sessionURI, 10)
	if err != nil || !expired || meta != nil {
		t.Fatalf("ProbeResumableUpload(410) = (%+v, expired=%v, err=%v), want (nil, true, nil)", meta, expired, err)
	}

	if _, _, err := cl.ProbeResumableUpload(ctx, "https://evil.example.com/upload/probe-item", 10); !errors.Is(err, ErrUploadHostMismatch) {
		t.Fatalf("ProbeResumableUpload(foreign host) err = %v, want ErrUploadHostMismatch", err)
	}
}

func TestHasNonTrashedChildrenCycleAndCrawlSubtreeEntries(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/drive/v3/files" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		q := r.URL.Query().Get("q")
		tok := r.URL.Query().Get("pageToken")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(q, "'loop-dir' in parents"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextPageToken": "loop-tok",
				"files":         []any{},
			})
		case strings.Contains(q, "'parent-dir' in parents") && tok == "":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextPageToken": "page-2",
				"files": []any{
					driveFileEntry("sub-dir", "SubFolder", MimeTypeFolder, "", "parent-dir"),
				},
			})
		case strings.Contains(q, "'parent-dir' in parents") && tok == "page-2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []any{
					driveFileEntry("top-file", "note.txt", "text/plain", "5", "parent-dir"),
				},
			})
		case strings.Contains(q, "'sub-dir' in parents"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []any{
					driveFileEntry("nested-doc", "Spec", MimeTypeDocument, "", "sub-dir"),
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"files": []any{}})
		}
	}))
	defer srv.Close()

	cl := newTestDriveClient(t, ClientOptions{HTTPClient: srv.Client(), Endpoint: srv.URL})

	if _, err := cl.HasNonTrashedChildren(ctx, "loop-dir"); err == nil || !strings.Contains(err.Error(), "duplicate nextPageToken") {
		t.Fatalf("HasNonTrashedChildren(loop-dir) err = %v, want duplicate nextPageToken", err)
	}

	entries, err := CrawlSubtreeEntries(ctx, cl, "parent-dir")
	if err != nil {
		t.Fatalf("CrawlSubtreeEntries: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("CrawlSubtreeEntries count = %d, want 3", len(entries))
	}
	if entries[0].Node.DriveName != "SubFolder" || !entries[0].Node.IsDir || entries[1].Node.DriveName != "note.txt" || entries[2].ParentDriveID != "sub-dir" || !entries[2].Node.IsWorkspaceStub {
		t.Fatalf("unexpected CrawlSubtreeEntries order/content: %+v", entries)
	}
}
