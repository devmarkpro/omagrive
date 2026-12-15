package fetch

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

type stubRangeDownloader func(ctx context.Context, driveID string, start, end int64) ([]byte, error)

func (fn stubRangeDownloader) DownloadRange(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
	return fn(ctx, driveID, start, end)
}

func (fn stubRangeDownloader) VerifyFileVersion(context.Context, string, string, string, int64) error {
	return nil
}

type verifyRangeDownloader struct {
	downloadFn func(ctx context.Context, driveID string, start, end int64) ([]byte, error)
	verifyFn   func(ctx context.Context, driveID, expectedRevisionID, expectedMD5 string, expectedSize int64) error
}

func (d verifyRangeDownloader) DownloadRange(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
	return d.downloadFn(ctx, driveID, start, end)
}

func (d verifyRangeDownloader) VerifyFileVersion(ctx context.Context, driveID, expectedRevisionID, expectedMD5 string, expectedSize int64) error {
	if d.verifyFn != nil {
		return d.verifyFn(ctx, driveID, expectedRevisionID, expectedMD5, expectedSize)
	}
	return nil
}

func upsertRevisionedFile(t *testing.T, st *store.Store, driveID, name string, size int64, rev, md5 string) store.Node {
	t.Helper()
	return seedNodeFull(t, st, driveID, name, size, true, true, rev, md5)
}

func setupFetcherEnv(t *testing.T, dl RangeDownloader, maxConc int) (*store.Store, *store.BlobStore, *Fetcher) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	blobs, err := store.NewBlobStore(filepath.Join(dir, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	f, err := NewFetcher(Options{
		Store:                  st,
		Blobs:                  blobs,
		Downloader:             dl,
		MaxConcurrentDownloads: maxConc,
	})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(f.Close)
	return st, blobs, f
}

func seedRemoteFile(t *testing.T, st *store.Store, driveID, name string, size int64, canEdit, canDownload bool) store.Node {
	t.Helper()
	return seedNodeFull(t, st, driveID, name, size, canEdit, canDownload, "", "")
}

func seedRevisionedNode(ctx context.Context, st *store.Store, driveID, name string, size int64, canEdit, canDownload bool, rev, md5 string) (store.Node, error) {
	rootID := store.RootNodeID
	return st.UpsertNode(ctx, store.Node{
		ParentID:         &rootID,
		DriveID:          &driveID,
		DriveName:        name,
		MimeType:         "application/octet-stream",
		Size:             size,
		MTime:            1700000000_000000000,
		CanEdit:          canEdit,
		CanDownload:      canDownload,
		CanTrash:         true,
		RemoteRevisionID: rev,
		RemoteMD5:        md5,
	})
}

func seedNodeFull(t *testing.T, st *store.Store, driveID, name string, size int64, canEdit, canDownload bool, rev, md5 string) store.Node {
	t.Helper()
	n, err := seedRevisionedNode(context.Background(), st, driveID, name, size, canEdit, canDownload, rev, md5)
	if err != nil {
		t.Fatalf("UpsertNode(%q %s): %v", driveID, rev, err)
	}
	return n
}

func deterministicBytes(seed byte, start, length int64) []byte {
	out := make([]byte, length)
	for i := int64(0); i < length; i++ {
		out[i] = byte((int64(seed) + start + i) % 251)
	}
	return out
}

func waitForFlightWaiters(t *testing.T, f *Fetcher, key chunkKey, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var got int
	for time.Now().Before(deadline) {
		f.mu.Lock()
		if fl := f.flights[key]; fl != nil {
			got = fl.waiters
		} else {
			got = 0
		}
		f.mu.Unlock()
		if got == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for flight %+v waiters = %d (last got %d)", key, want, got)
}

func TestNewFetcherAndReadAtGuards(t *testing.T) {
	st, blobs, f := setupFetcherEnv(t, nil, 0)

	if _, err := NewFetcher(Options{Blobs: blobs}); err == nil {
		t.Fatal("expected error for nil Store")
	}
	if _, err := NewFetcher(Options{Store: st}); err == nil {
		t.Fatal("expected error for nil Blobs")
	}

	fileNode := seedRemoteFile(t, st, "drv-guard", "guard.bin", 64, true, true)
	noDLNode := seedRemoteFile(t, st, "drv-nodl", "nodl.bin", 64, false, false)
	rootID := store.RootNodeID
	dirID := "drv-dir"
	dirNode, err := st.UpsertNode(context.Background(), store.Node{
		ParentID:  &rootID,
		DriveID:   &dirID,
		DriveName: "Subdir",
		MimeType:  drive.MimeTypeFolder,
		IsDir:     true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dir: %v", err)
	}

	var nilCtx context.Context
	if _, err := f.ReadAt(nilCtx, fileNode, make([]byte, 8), 0); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("nil ctx err = %v, want EINVAL", err)
	}
	if _, err := f.ReadAt(context.Background(), fileNode, make([]byte, 8), -1); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("negative offset err = %v, want EINVAL", err)
	}
	if _, err := f.ReadAt(context.Background(), dirNode, make([]byte, 8), 0); !errors.Is(err, syscall.EISDIR) {
		t.Fatalf("dir ReadAt err = %v, want EISDIR", err)
	}
	if n, err := f.ReadAt(context.Background(), fileNode, nil, 0); err != nil || n != 0 {
		t.Fatalf("empty dst ReadAt = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := f.ReadAt(context.Background(), noDLNode, make([]byte, 8), 0); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("CanDownload=false err = %v, want EACCES", err)
	}
	if n, err := f.ReadAt(context.Background(), fileNode, make([]byte, 8), 64); !errors.Is(err, io.EOF) || n != 0 {
		t.Fatalf("EOF ReadAt = (%d, %v), want (0, io.EOF)", n, err)
	}
}

func TestFetcher_SingleFlightCoalescing(t *testing.T) {
	const fileSize = 512 * 1024
	var calls atomic.Int32
	gate := make(chan struct{})

	dl := stubRangeDownloader(func(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
		calls.Add(1)
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return deterministicBytes(17, start, end-start+1), nil
	})

	st, _, f := setupFetcherEnv(t, dl, 0)
	node := seedRemoteFile(t, st, "drv-coal", "coal.bin", fileSize, true, true)

	const readers = 12
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	startBar := make(chan struct{})

	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBar
			off := int64(idx * 1024)
			buf := make([]byte, 2048)
			n, err := f.ReadAt(context.Background(), node, buf, off)
			if err != nil || n != len(buf) {
				errs <- fmt.Errorf("reader %d: n=%d err=%v", idx, n, err)
				return
			}
			want := deterministicBytes(17, off, int64(len(buf)))
			if !bytes.Equal(buf, want) {
				errs <- fmt.Errorf("reader %d payload mismatch", idx)
			}
		}(i)
	}

	close(startBar)
	waitForFlightWaiters(t, f, chunkKey{nodeID: node.NodeID, chunkIndex: 0}, readers)
	close(gate)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("DownloadRange calls = %d, want 1", got)
	}

	// Second read hits BlobStore cache with zero remote requests.
	buf := make([]byte, 4096)
	if n, err := f.ReadAt(context.Background(), node, buf, 4096); err != nil || n != len(buf) {
		t.Fatalf("cached ReadAt = (%d, %v)", n, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("cached read triggered extra DownloadRange call (%d)", got)
	}
}

func TestFetcher_WaiterCancellationSemantics(t *testing.T) {
	t.Run("cancel_one_waiter_leaves_peer_completing", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var flightCanceled atomic.Bool

		dl := stubRangeDownloader(func(ctx context.Context, _ string, start, end int64) ([]byte, error) {
			close(started)
			select {
			case <-release:
				return deterministicBytes(5, start, end-start+1), nil
			case <-ctx.Done():
				flightCanceled.Store(true)
				return nil, ctx.Err()
			}
		})

		st, _, f := setupFetcherEnv(t, dl, 2)
		node := seedRemoteFile(t, st, "drv-waiters", "waiters.bin", 64*1024, true, true)

		ctx1, cancel1 := context.WithCancel(context.Background())
		res1 := make(chan error, 1)
		res2 := make(chan error, 1)

		go func() {
			_, err := f.ReadAt(ctx1, node, make([]byte, 128), 0)
			res1 <- err
		}()
		<-started
		go func() {
			buf := make([]byte, 128)
			n, err := f.ReadAt(context.Background(), node, buf, 256)
			if err == nil && (n != 128 || !bytes.Equal(buf, deterministicBytes(5, 256, 128))) {
				err = errors.New("waiter 2 payload mismatch")
			}
			res2 <- err
		}()
		waitForFlightWaiters(t, f, chunkKey{nodeID: node.NodeID, chunkIndex: 0}, 2)

		cancel1()
		if err1 := <-res1; !errors.Is(err1, syscall.EINTR) {
			t.Fatalf("canceled waiter err = %v, want EINTR", err1)
		}
		if flightCanceled.Load() {
			t.Fatal("flight context was canceled despite active second waiter")
		}

		close(release)
		if err2 := <-res2; err2 != nil {
			t.Fatalf("remaining waiter err = %v", err2)
		}
	})

	t.Run("cancel_last_waiter_aborts_flight", func(t *testing.T) {
		started := make(chan struct{})
		aborted := make(chan struct{})

		dl := stubRangeDownloader(func(ctx context.Context, _ string, _, _ int64) ([]byte, error) {
			close(started)
			<-ctx.Done()
			close(aborted)
			return nil, ctx.Err()
		})

		st, _, f := setupFetcherEnv(t, dl, 2)
		node := seedRemoteFile(t, st, "drv-abort", "abort.bin", 64*1024, true, true)

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := f.ReadAt(ctx, node, make([]byte, 64), 0)
			errCh <- err
		}()

		<-started
		cancel()

		select {
		case <-aborted:
		case <-time.After(2 * time.Second):
			t.Fatal("last waiter cancellation did not cancel flight context")
		}
		if err := <-errCh; !errors.Is(err, syscall.EINTR) {
			t.Fatalf("canceled single waiter err = %v, want EINTR", err)
		}
	})
}

func TestFetcher_MaxConcurrentDownloadsBound(t *testing.T) {
	const limit = 3
	const jobs = 9

	var active atomic.Int32
	var maxActive atomic.Int32

	dl := stubRangeDownloader(func(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
		active.Add(-1)
		return deterministicBytes(driveID[len(driveID)-1], start, end-start+1), nil
	})

	st, _, f := setupFetcherEnv(t, dl, limit)
	nodes := make([]store.Node, jobs)
	for i := 0; i < jobs; i++ {
		nodes[i] = seedRemoteFile(t, st, fmt.Sprintf("drv-conc-%d", i), fmt.Sprintf("f%d.bin", i), 4096, true, true)
	}

	var wg sync.WaitGroup
	errs := make(chan error, jobs)
	for i := 0; i < jobs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			buf := make([]byte, 4096)
			n, err := f.ReadAt(context.Background(), nodes[idx], buf, 0)
			if err != nil || n != 4096 {
				errs <- fmt.Errorf("job %d: n=%d err=%v", idx, n, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if maxSeen := maxActive.Load(); maxSeen > limit || maxSeen < 2 {
		t.Fatalf("max concurrent downloads = %d, want in [2, %d]", maxSeen, limit)
	}
}

func TestFetcher_MultiChunkBoundaryAndPartialTail(t *testing.T) {
	const totalSize = 5*1024*1024 + 123
	var seenRanges []string
	var mu sync.Mutex

	dl := stubRangeDownloader(func(_ context.Context, _ string, start, end int64) ([]byte, error) {
		mu.Lock()
		seenRanges = append(seenRanges, fmt.Sprintf("%d-%d", start, end))
		mu.Unlock()
		return deterministicBytes(33, start, end-start+1), nil
	})

	st, blobs, f := setupFetcherEnv(t, dl, 4)
	node := seedRemoteFile(t, st, "drv-multi", "multi.bin", totalSize, true, true)

	// Read 192 bytes spanning chunk 0 -> chunk 1 boundary.
	crossOff := store.ChunkSize - 64
	crossBuf := make([]byte, 192)
	n, err := f.ReadAt(context.Background(), node, crossBuf, crossOff)
	if err != nil || n != len(crossBuf) {
		t.Fatalf("cross-boundary ReadAt = (%d, %v)", n, err)
	}
	if !bytes.Equal(crossBuf, deterministicBytes(33, crossOff, int64(len(crossBuf)))) {
		t.Fatal("cross-boundary bytes mismatch")
	}

	// Read past EOF from final partial chunk: returns remaining tail bytes cleanly.
	tailOff := int64(totalSize - 50)
	tailBuf := make([]byte, 200)
	nTail, err := f.ReadAt(context.Background(), node, tailBuf, tailOff)
	if err != nil || nTail != 50 {
		t.Fatalf("tail ReadAt = (%d, %v), want (50, nil)", nTail, err)
	}
	if !bytes.Equal(tailBuf[:50], deterministicBytes(33, tailOff, 50)) {
		t.Fatal("tail bytes mismatch")
	}

	if len(seenRanges) != 2 {
		t.Fatalf("seenRanges = %v, want 2 chunk downloads", seenRanges)
	}
	ok0, _ := blobs.HasChunk(context.Background(), node.NodeID, 0)
	ok1, _ := blobs.HasChunk(context.Background(), node.NodeID, 1)
	if !ok0 || !ok1 {
		t.Fatalf("expected chunks 0 and 1 cached, got (%v, %v)", ok0, ok1)
	}
}

func TestFetcher_WorkspaceStubRead(t *testing.T) {
	var dlCalls atomic.Int32
	dl := stubRangeDownloader(func(_ context.Context, _ string, _, _ int64) ([]byte, error) {
		dlCalls.Add(1)
		return nil, errors.New("downloader must not be called for stubs")
	})

	st, _, f := setupFetcherEnv(t, dl, 2)
	rootID := store.RootNodeID
	docID := "doc-stub-1"
	wantStub, err := drive.MarshalStub(drive.RemoteFile{
		ID:          docID,
		MimeType:    drive.MimeTypeDocument,
		WebViewLink: "https://docs.google.com/document/d/doc-stub-1/edit",
	})
	if err != nil {
		t.Fatalf("MarshalStub: %v", err)
	}
	node, err := st.UpsertNode(context.Background(), store.Node{
		ParentID:        &rootID,
		DriveID:         &docID,
		DriveName:       "Notes",
		LocalName:       "Notes.gdoc",
		MimeType:        drive.MimeTypeDocument,
		Size:            int64(len(wantStub)),
		IsWorkspaceStub: true,
		WebViewLink:     "https://docs.google.com/document/d/doc-stub-1/edit",
		CanDownload:     false,
	})
	if err != nil {
		t.Fatalf("UpsertNode stub: %v", err)
	}

	buf := make([]byte, len(wantStub)+32)
	n, err := f.ReadAt(context.Background(), node, buf, 0)
	if err != nil || n != len(wantStub) || !bytes.Equal(buf[:n], wantStub) {
		t.Fatalf("stub ReadAt = (%q, %v), want %q", string(buf[:n]), err, string(wantStub))
	}
	if nSlice, sErr := f.ReadAt(context.Background(), node, buf[:10], 5); sErr != nil || nSlice != 10 || !bytes.Equal(buf[:10], wantStub[5:15]) {
		t.Fatalf("stub slice ReadAt = (%d, %v)", nSlice, sErr)
	}
	if _, eofErr := f.ReadAt(context.Background(), node, buf[:8], int64(len(wantStub))); !errors.Is(eofErr, io.EOF) {
		t.Fatalf("stub EOF err = %v, want io.EOF", eofErr)
	}
	if dlCalls.Load() != 0 {
		t.Fatalf("Downloader called %d times for stub", dlCalls.Load())
	}

	badStub := node
	badStub.Size++
	if _, mErr := f.ReadAt(context.Background(), badStub, buf[:8], 0); !errors.Is(mErr, syscall.EIO) {
		t.Fatalf("mismatched stub size err = %v, want EIO", mErr)
	}
}

func TestFetcher_ErrorMappingAndShortRead(t *testing.T) {
	cases := []struct {
		name      string
		dl        RangeDownloader
		wantErrno syscall.Errno
		wantSub   string
	}{
		{
			name:      "nil_downloader_offline",
			dl:        nil,
			wantErrno: syscall.EIO,
		},
		{
			name: "offline_sentinel",
			dl: stubRangeDownloader(func(context.Context, string, int64, int64) ([]byte, error) {
				return nil, fmt.Errorf("%w: no route", drive.ErrOffline)
			}),
			wantErrno: syscall.EIO,
		},
		{
			name: "auth_required_redacted",
			dl: stubRangeDownloader(func(context.Context, string, int64, int64) ([]byte, error) {
				return nil, fmt.Errorf("%w: ya29.secret-leak-token", auth.ErrAuthRequired)
			}),
			wantErrno: syscall.EIO,
			wantSub:   "[REDACTED]",
		},
		{
			name: "insufficient_permissions",
			dl: stubRangeDownloader(func(context.Context, string, int64, int64) ([]byte, error) {
				return nil, drive.ErrInsufficientPermissions
			}),
			wantErrno: syscall.EACCES,
		},
		{
			name: "short_corrupt_download",
			dl: stubRangeDownloader(func(context.Context, string, int64, int64) ([]byte, error) {
				return []byte("short"), nil
			}),
			wantErrno: syscall.EIO,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, blobs, f := setupFetcherEnv(t, tc.dl, 2)
			node := seedRemoteFile(t, st, "drv-"+tc.name, tc.name+".bin", 4096, true, true)
			_, err := f.ReadAt(context.Background(), node, make([]byte, 64), 0)
			if !errors.Is(err, tc.wantErrno) {
				t.Fatalf("ReadAt err = %v, want %v", err, tc.wantErrno)
			}
			if strings.Contains(err.Error(), "ya29.secret-leak-token") {
				t.Fatalf("error leaked secret: %v", err)
			}
			if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantSub)
			}
			if has, hErr := blobs.HasChunk(context.Background(), node.NodeID, 0); hErr != nil || has {
				t.Fatalf("corrupt/failed chunk persisted: (%v, %v)", has, hErr)
			}
		})
	}
}

func TestFetcher_CloseWaitsForCanceledFlights(t *testing.T) {
	started := make(chan struct{})
	var exited atomic.Bool

	dl := stubRangeDownloader(func(ctx context.Context, _ string, _, _ int64) ([]byte, error) {
		close(started)
		<-ctx.Done()
		time.Sleep(25 * time.Millisecond)
		exited.Store(true)
		return nil, ctx.Err()
	})

	st, _, f := setupFetcherEnv(t, dl, 2)
	node := seedRemoteFile(t, st, "drv-close", "close.bin", 4096, true, true)

	readErrCh := make(chan error, 1)
	go func() {
		_, err := f.ReadAt(context.Background(), node, make([]byte, 64), 0)
		readErrCh <- err
	}()

	<-started
	f.Close()
	if !exited.Load() {
		t.Fatal("Close returned before flight goroutine exited")
	}
	if err := <-readErrCh; !errors.Is(err, syscall.EIO) {
		t.Fatalf("ReadAt during Close err = %v, want EIO", err)
	}

	// Idempotent Close and post-close ReadAt fail cleanly with EIO.
	f.Close()
	if _, err := f.ReadAt(context.Background(), node, make([]byte, 64), 0); !errors.Is(err, syscall.EIO) {
		t.Fatalf("post-Close ReadAt err = %v, want EIO", err)
	}
}

func TestFetcher_WaiterZeroCancelDoesNotPoisonNextReader(t *testing.T) {
	flight1Started := make(chan struct{})
	flight1SawCancel := make(chan struct{})
	releaseFlight1 := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseFlight1) })
	}
	var calls atomic.Int32

	dl := stubRangeDownloader(func(ctx context.Context, _ string, start, end int64) ([]byte, error) {
		if calls.Add(1) == 1 {
			close(flight1Started)
			<-ctx.Done()
			close(flight1SawCancel)
			<-releaseFlight1
			return nil, ctx.Err()
		}
		return deterministicBytes(9, start, end-start+1), nil
	})

	st, _, f := setupFetcherEnv(t, dl, 2)
	t.Cleanup(release)
	node := seedRemoteFile(t, st, "drv-nopoison", "nopoison.bin", 64*1024, true, true)

	ctx1, cancel1 := context.WithCancel(context.Background())
	res1 := make(chan error, 1)
	go func() {
		_, err := f.ReadAt(ctx1, node, make([]byte, 128), 0)
		res1 <- err
	}()

	<-flight1Started
	cancel1()
	<-flight1SawCancel
	if err1 := <-res1; !errors.Is(err1, syscall.EINTR) {
		t.Fatalf("canceled waiter 1 err = %v, want EINTR", err1)
	}

	// Waiter 2 arrives while flight 1 is still exiting DownloadRange:
	// waiter 2 must not receive EIO from flight 1 and must cleanly download.
	waiter2Ctx, waiter2Cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waiter2Cancel()
	buf2 := make([]byte, 128)
	n2, err2 := f.ReadAt(waiter2Ctx, node, buf2, 64)
	release()
	if err2 != nil || n2 != len(buf2) {
		t.Fatalf("waiter 2 ReadAt = (%d, %v), want (128, nil)", n2, err2)
	}
	if !bytes.Equal(buf2, deterministicBytes(9, 64, 128)) {
		t.Fatal("waiter 2 payload mismatch")
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("DownloadRange calls = %d, want 2", got)
	}
}

func TestFetcher_PartialErrorTouchesAccessAndBounds(t *testing.T) {
	const totalSize = store.ChunkSize + 512
	dl := stubRangeDownloader(func(_ context.Context, _ string, start, end int64) ([]byte, error) {
		if start == 0 {
			return deterministicBytes(11, start, end-start+1), nil
		}
		return nil, drive.ErrOffline
	})

	st, _, f := setupFetcherEnv(t, dl, 2)
	node := seedRemoteFile(t, st, "drv-partial", "partial.bin", totalSize, true, true)

	buf := make([]byte, 256)
	n, err := f.ReadAt(context.Background(), node, buf, store.ChunkSize-64)
	if !errors.Is(err, syscall.EIO) || n != 64 {
		t.Fatalf("partial ReadAt = (%d, %v), want (64, EIO)", n, err)
	}
	if err := st.FlushAccessTimes(context.Background()); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}
	updated, err := st.GetNode(context.Background(), node.NodeID)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if updated.LastAccessed <= 0 {
		t.Fatalf("LastAccessed = %d, want > 0 after partial read", updated.LastAccessed)
	}

	// Huge node near MaxInt64 rejects overflowed chunk boundary cleanly without wrapping.
	hugeNode := node
	hugeNode.Size = math.MaxInt64
	if _, bErr := f.ReadAt(context.Background(), hugeNode, make([]byte, 16), math.MaxInt64-16); !errors.Is(bErr, syscall.EINVAL) {
		t.Fatalf("near-MaxInt64 ReadAt err = %v, want EINVAL", bErr)
	}
}

func TestFetcher_RevisionChangeInFlightDoesNotCacheStaleChunk(t *testing.T) {
	dlStarted := make(chan struct{})
	releaseDL1 := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDL1) }) }

	var calls atomic.Int32
	dl := stubRangeDownloader(func(_ context.Context, _ string, start, end int64) ([]byte, error) {
		if calls.Add(1) == 1 {
			close(dlStarted)
			<-releaseDL1
			return deterministicBytes(41, start, end-start+1), nil
		}
		return deterministicBytes(83, start, end-start+1), nil
	})

	st, blobs, f := setupFetcherEnv(t, dl, 2)
	t.Cleanup(release)
	revANode := upsertRevisionedFile(t, st, "drv-rev-race", "doc.bin", 8192, "rev-A", "md5-A")

	resA := make(chan error, 1)
	go func() {
		_, rErr := f.ReadAt(context.Background(), revANode, make([]byte, 128), 1024)
		resA <- rErr
	}()

	<-dlStarted
	// Commit same-size revision B while revision A download is still in flight.
	revBNode := upsertRevisionedFile(t, st, "drv-rev-race", "doc.bin", 8192, "rev-B", "md5-B")
	release()

	errA := <-resA
	if !errors.Is(errA, store.ErrStaleNodeVersion) || !errors.Is(errA, syscall.EIO) {
		t.Fatalf("stale revA read err = %v, want ErrStaleNodeVersion + EIO", errA)
	}
	if has, hErr := blobs.HasChunk(context.Background(), revBNode.NodeID, 0); hErr != nil || has {
		t.Fatalf("stale revA chunk recorded in chunks table: (%v, %v)", has, hErr)
	}

	// Reading under revision B fetches B cleanly and serves cached sub-slice reads.
	bufB := make([]byte, 256)
	if n, rErr := f.ReadAt(context.Background(), revBNode, bufB, 2048); rErr != nil || n != len(bufB) {
		t.Fatalf("revB ReadAt = (%d, %v)", n, rErr)
	}
	if !bytes.Equal(bufB, deterministicBytes(83, 2048, 256)) {
		t.Fatal("revB payload mismatch (got stale revA bytes)")
	}
}

func TestFetcher_RemoteRevisionMismatchBeforeCacheDoesNotPublish(t *testing.T) {
	var verifyCalls atomic.Int32
	dl := verifyRangeDownloader{
		downloadFn: func(_ context.Context, _ string, start, end int64) ([]byte, error) {
			return deterministicBytes(17, start, end-start+1), nil
		},
		verifyFn: func(_ context.Context, driveID, expRev, expMD5 string, expSize int64) error {
			verifyCalls.Add(1)
			if driveID != "drv-rev-verify" || expRev != "rev-A" || expMD5 != "md5-A" || expSize != 8192 {
				return fmt.Errorf("unexpected VerifyFileVersion args: (%q, %q, %q, %d)", driveID, expRev, expMD5, expSize)
			}
			return fmt.Errorf("%w: remote changed to rev-B", drive.ErrRevisionMismatch)
		},
	}

	st, blobs, f := setupFetcherEnv(t, dl, 2)
	node := upsertRevisionedFile(t, st, "drv-rev-verify", "verify.bin", 8192, "rev-A", "md5-A")

	_, err := f.ReadAt(context.Background(), node, make([]byte, 128), 0)
	if !errors.Is(err, drive.ErrRevisionMismatch) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("ReadAt on VerifyFileVersion mismatch err = %v, want ErrRevisionMismatch + EIO", err)
	}
	if verifyCalls.Load() != 1 {
		t.Fatalf("VerifyFileVersion calls = %d, want 1", verifyCalls.Load())
	}
	if has, hErr := blobs.HasChunk(context.Background(), node.NodeID, 0); hErr != nil || has {
		t.Fatalf("chunk cached despite VerifyFileVersion mismatch: (%v, %v)", has, hErr)
	}
}

func TestFetcher_MultiChunkReadFailsOnMidReadRevisionChange(t *testing.T) {
	const totalSize = store.ChunkSize + 512
	var st *store.Store
	var blobs *store.BlobStore

	dl := stubRangeDownloader(func(dlCtx context.Context, _ string, start, end int64) ([]byte, error) {
		if start == store.ChunkSize {
			revB, err := seedRevisionedNode(dlCtx, st, "drv-multi-rev", "multi.bin", totalSize, true, true, "rev-B", "md5-B")
			if err != nil {
				return nil, fmt.Errorf("UpsertNode rev B: %w", err)
			}
			if err := blobs.WriteChunk(dlCtx, revB.NodeID, 1, deterministicBytes(99, store.ChunkSize, 512)); err != nil {
				return nil, fmt.Errorf("WriteChunk rev B chunk 1: %w", err)
			}
		}
		return deterministicBytes(99, start, end-start+1), nil
	})

	var f *Fetcher
	st, blobs, f = setupFetcherEnv(t, dl, 2)

	revA := upsertRevisionedFile(t, st, "drv-multi-rev", "multi.bin", totalSize, "rev-A", "md5-A")
	if err := blobs.WriteChunk(context.Background(), revA.NodeID, 0, deterministicBytes(23, 0, store.ChunkSize)); err != nil {
		t.Fatalf("seed revA chunk 0: %v", err)
	}

	ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel1()
	buf := make([]byte, 128)
	n, err := f.ReadAt(ctx1, revA, buf, store.ChunkSize-64)
	if n != 64 || !errors.Is(err, store.ErrStaleNodeVersion) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("mid-read rev change ReadAt = (%d, %v), want (64, ErrStaleNodeVersion + EIO)", n, err)
	}

	// Even when chunk 0 and chunk 1 are now cached under revB, reading with stale revA fails before chunk 0.
	if err := blobs.WriteChunk(context.Background(), revA.NodeID, 0, deterministicBytes(99, 0, store.ChunkSize)); err != nil {
		t.Fatalf("seed revB chunk 0: %v", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if n2, err2 := f.ReadAt(ctx2, revA, buf, store.ChunkSize-64); n2 != 0 || !errors.Is(err2, store.ErrStaleNodeVersion) || !errors.Is(err2, syscall.EIO) {
		t.Fatalf("cached stale revA ReadAt = (%d, %v), want (0, ErrStaleNodeVersion + EIO)", n2, err2)
	}
}

func setupFetcherOptsEnv(t *testing.T, opts Options) (*store.Store, *store.BlobStore, *Fetcher) {
	t.Helper()
	dir := t.TempDir()
	dbPath, blobsDir := filepath.Join(dir, "index.db"), filepath.Join(dir, "blobs")
	st, stErr := store.Open(dbPath)
	blobs, bErr := store.NewBlobStore(blobsDir, st)
	opts.Store, opts.Blobs = st, blobs
	f, fErr := NewFetcher(opts)
	if stErr != nil || bErr != nil || fErr != nil {
		t.Fatalf("init fetcher test env: store=%v blobs=%v fetcher=%v", stErr, bErr, fErr)
	}
	t.Cleanup(func() {
		f.Close()
		_ = st.Close()
	})
	return st, blobs, f
}

func TestPrioritySem_PreemptionAndHeadroom(t *testing.T) {
	t.Run("total_1_preempts_queued_background", func(t *testing.T) {
		sem := newPrioritySem(1, 1)
		t0, err := sem.Acquire(context.Background(), PriorityBackground)
		if err != nil {
			t.Fatalf("acquire bg0: %v", err)
		}

		var order []string
		var orderMu sync.Mutex
		done := make(chan error, 2)
		enqueueWaiter := func(prio DownloadPriority, label string, qCount func() int) {
			queued := make(chan struct{})
			go func() {
				w := sem.NewWaiter(prio)
				close(queued)
				tk, wErr := sem.AcquireWaiter(context.Background(), w)
				if wErr == nil {
					orderMu.Lock()
					order = append(order, label)
					orderMu.Unlock()
					tk.Release()
				}
				done <- wErr
			}()
			<-queued
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				sem.mu.Lock()
				n := qCount()
				sem.mu.Unlock()
				if n == 1 {
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatalf("waiter %s did not park in queue", label)
		}

		enqueueWaiter(PriorityBackground, "bg1", func() int { return len(sem.backgroundQ) })
		enqueueWaiter(PriorityInteractive, "int1", func() int { return len(sem.interactiveQ) })

		t0.Release()
		for i := range 2 {
			if err := <-done; err != nil {
				t.Fatalf("waiter %d err: %v", i, err)
			}
		}
		if len(order) != 2 || order[0] != "int1" || order[1] != "bg1" {
			t.Fatalf("acquisition order = %v, want [int1 bg1]", order)
		}
	})

	t.Run("total_4_bg_2_leaves_immediate_interactive_headroom", func(t *testing.T) {
		sem := newPrioritySem(4, 2)
		bg1, err := sem.Acquire(context.Background(), PriorityBackground)
		if err != nil {
			t.Fatalf("bg1: %v", err)
		}
		bg2, err := sem.Acquire(context.Background(), PriorityBackground)
		if err != nil {
			t.Fatalf("bg2: %v", err)
		}
		defer bg1.Release()
		defer bg2.Release()

		// Third background must block because bgLimit=2, while 2 interactive acquire immediately.
		bg3Ctx, bg3Cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer bg3Cancel()
		if _, err := sem.Acquire(bg3Ctx, PriorityBackground); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("bg3 err = %v, want DeadlineExceeded while bgLimit full", err)
		}

		int1, err := sem.Acquire(context.Background(), PriorityInteractive)
		if err != nil {
			t.Fatalf("int1 while bg saturated: %v", err)
		}
		int2, err := sem.Acquire(context.Background(), PriorityInteractive)
		if err != nil {
			t.Fatalf("int2 while bg saturated: %v", err)
		}
		int1.Release()
		int2.Release()
	})
}

func TestFetcher_InteractivePromotesQueuedBackgroundFlight(t *testing.T) {
	gate0 := make(chan struct{})
	started0 := make(chan struct{})
	var mu sync.Mutex
	var downloadOrder []string

	dl := stubRangeDownloader(func(dlCtx context.Context, driveID string, start, end int64) ([]byte, error) {
		mu.Lock()
		downloadOrder = append(downloadOrder, driveID)
		mu.Unlock()
		if driveID == "drv-p0" {
			close(started0)
			select {
			case <-gate0:
			case <-dlCtx.Done():
				return nil, dlCtx.Err()
			}
		}
		return deterministicBytes(3, start, end-start+1), nil
	})

	st, _, f := setupFetcherOptsEnv(t, Options{
		Downloader:             dl,
		MaxConcurrentDownloads: 1,
		MaxBackgroundDownloads: 1,
	})
	n0 := seedRemoteFile(t, st, "drv-p0", "p0.bin", 64, true, true)
	n1 := seedRemoteFile(t, st, "drv-p1", "p1.bin", 64, true, true)
	n2 := seedRemoteFile(t, st, "drv-p2", "p2.bin", 64, true, true)

	waitSemQ := func(desc string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			f.sem.mu.Lock()
			ok := cond()
			f.sem.mu.Unlock()
			if ok {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", desc)
	}

	errCh := make(chan error, 4)
	go func() { errCh <- f.HydrateFile(context.Background(), n0, nil) }()
	select {
	case <-started0:
	case <-time.After(2 * time.Second):
		t.Fatal("drv-p0 download did not start")
	}

	// Enqueue p1 first and wait until it is visibly parked in backgroundQ before spawning p2.
	go func() { errCh <- f.HydrateFile(context.Background(), n1, nil) }()
	waitForFlightWaiters(t, f, chunkKey{nodeID: n1.NodeID, chunkIndex: 0}, 1)
	waitSemQ("backgroundQ == 1 (p1 parked)", func() bool { return len(f.sem.backgroundQ) == 1 })

	go func() { errCh <- f.HydrateFile(context.Background(), n2, nil) }()
	waitForFlightWaiters(t, f, chunkKey{nodeID: n2.NodeID, chunkIndex: 0}, 1)
	waitSemQ("backgroundQ == 2 (p1 and p2 parked)", func() bool { return len(f.sem.backgroundQ) == 2 })

	// Interactive ReadAt joins queued background flight for n2 -> promotes n2 ahead of n1!
	go func() {
		buf := make([]byte, 64)
		_, rErr := f.ReadAt(context.Background(), n2, buf, 0)
		errCh <- rErr
	}()
	waitForFlightWaiters(t, f, chunkKey{nodeID: n2.NodeID, chunkIndex: 0}, 2)
	waitSemQ("interactiveQ == 1 (p2 promoted)", func() bool { return len(f.sem.interactiveQ) == 1 })

	close(gate0)
	for i := range 4 {
		if err := <-errCh; err != nil {
			t.Fatalf("op %d failed: %v", i, err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(downloadOrder) != 3 || downloadOrder[0] != "drv-p0" || downloadOrder[1] != "drv-p2" || downloadOrder[2] != "drv-p1" {
		t.Fatalf("downloadOrder = %v, want [drv-p0 drv-p2 drv-p1]", downloadOrder)
	}
}

func TestFetcher_HydrateFileAndErrorPropagation(t *testing.T) {
	const multiSize = store.ChunkSize + 1024
	fullData := deterministicBytes(71, 0, multiSize)
	sum := md5.Sum(fullData)
	goodMD5 := hex.EncodeToString(sum[:])

	var written []string
	var writtenMu sync.Mutex

	dl := stubRangeDownloader(func(_ context.Context, driveID string, start, end int64) ([]byte, error) {
		if driveID == "drv-corrupt" {
			return bytes.Repeat([]byte("Z"), int(end-start+1)), nil
		}
		return append([]byte(nil), fullData[start:end+1]...), nil
	})

	st, blobs, f := setupFetcherOptsEnv(t, Options{
		Downloader:             dl,
		MaxConcurrentDownloads: 2,
		OnChunkWritten: func(nodeID, chunkIdx int64) {
			writtenMu.Lock()
			written = append(written, fmt.Sprintf("%d:%d", nodeID, chunkIdx))
			writtenMu.Unlock()
		},
	})

	var nilCtx context.Context
	if err := f.HydrateFile(nilCtx, store.Node{}, nil); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("HydrateFile(nil ctx) err = %v, want EINVAL", err)
	}

	// Skips dir, workspace stub, and empty file; rejects CanDownload=false with EACCES.
	for _, skipNode := range []store.Node{
		{NodeID: 2, IsDir: true},
		{NodeID: 3, IsWorkspaceStub: true},
		{NodeID: 4, CanDownload: true, Size: 0},
	} {
		if err := f.HydrateFile(context.Background(), skipNode, nil); err != nil {
			t.Fatalf("HydrateFile skip node %+v err = %v", skipNode, err)
		}
	}
	if err := f.HydrateFile(context.Background(), store.Node{NodeID: 5, CanDownload: false, Size: 64}, nil); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("CanDownload=false err = %v, want EACCES", err)
	}
	if err := f.HydrateFile(context.Background(), store.Node{NodeID: 6, Dirty: true, CanDownload: true, Size: 64}, nil); !errors.Is(err, store.ErrDirtyNode) {
		t.Fatalf("Dirty=true err = %v, want store.ErrDirtyNode", err)
	}

	// Multi-chunk hydration + MD5 verification + OnChunkWritten + cache-hit TouchChunkAccess.
	goodNode := upsertRevisionedFile(t, st, "drv-hydrate-ok", "ok.bin", multiSize, "rev-1", goodMD5)
	if err := f.HydrateFile(context.Background(), goodNode, nil); err != nil {
		t.Fatalf("HydrateFile goodNode: %v", err)
	}
	writtenMu.Lock()
	if len(written) != 2 {
		writtenMu.Unlock()
		t.Fatalf("OnChunkWritten calls = %v, want 2", written)
	}
	writtenMu.Unlock()

	// Cached ReadAt touches chunk access timestamp.
	var origChunkTS int64
	if err := st.Reader().QueryRowContext(context.Background(), `SELECT last_accessed FROM chunks WHERE node_id = ? AND chunk_index = 0`, goodNode.NodeID).Scan(&origChunkTS); err != nil {
		t.Fatalf("query chunk ts: %v", err)
	}
	time.Sleep(2 * time.Millisecond)
	buf := make([]byte, 32)
	if n, err := f.ReadAt(context.Background(), goodNode, buf, 0); err != nil || n != 32 {
		t.Fatalf("cached ReadAt = (%d, %v)", n, err)
	}
	if err := st.FlushAccessTimes(context.Background()); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}
	var updatedChunkTS int64
	if err := st.Reader().QueryRowContext(context.Background(), `SELECT last_accessed FROM chunks WHERE node_id = ? AND chunk_index = 0`, goodNode.NodeID).Scan(&updatedChunkTS); err != nil {
		t.Fatalf("query updated chunk ts: %v", err)
	}
	if updatedChunkTS <= origChunkTS {
		t.Fatalf("expected chunk 0 last_accessed to advance on cache hit: orig=%d updated=%d", origChunkTS, updatedChunkTS)
	}

	// MD5 mismatch purges chunks cleanly.
	badNode := upsertRevisionedFile(t, st, "drv-corrupt", "bad.bin", 512, "rev-bad", goodMD5)
	if err := f.HydrateFile(context.Background(), badNode, nil); !errors.Is(err, store.ErrChecksumMismatch) {
		t.Fatalf("HydrateFile MD5 mismatch err = %v, want ErrChecksumMismatch", err)
	}
	if has, _ := blobs.HasChunk(context.Background(), badNode.NodeID, 0); has {
		t.Fatal("corrupted chunk survived MD5 purge")
	}

	// preChunkCheck interruption stops before downloading second chunk.
	stopNode := upsertRevisionedFile(t, st, "drv-precheck", "stop.bin", multiSize, "rev-s", "")
	errPaused := errors.New("paused before chunk 1")
	checks := 0
	err := f.HydrateFile(context.Background(), stopNode, func() error {
		checks++
		if checks == 2 {
			return errPaused
		}
		return nil
	})
	if !errors.Is(err, errPaused) {
		t.Fatalf("preChunkCheck abort err = %v, want %v", err, errPaused)
	}
	has0, _ := blobs.HasChunk(context.Background(), stopNode.NodeID, 0)
	has1, _ := blobs.HasChunk(context.Background(), stopNode.NodeID, 1)
	if !has0 || has1 {
		t.Fatalf("expected only chunk 0 hydrated before preChunkCheck abort, got (%v, %v)", has0, has1)
	}

	// ENOSPC during WriteChunk propagates unwrapped syscall.ENOSPC through mapReadError.
	enospcNode := upsertRevisionedFile(t, st, "drv-enospc", "full.bin", 512, "rev-full", "")
	blobs.SetWriteFailureHookForTest(func(int64, int64) error { return syscall.ENOSPC })
	err = f.HydrateFile(context.Background(), enospcNode, nil)
	blobs.SetWriteFailureHookForTest(nil)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("HydrateFile ENOSPC err = %v, want syscall.ENOSPC", err)
	}
}

func TestReadAtDirtyAndLocalOnlyOfflineAndHydrateForWrite(t *testing.T) {
	ctx := context.Background()
	const fileSize = store.ChunkSize + 123
	remoteData := deterministicBytes(7, 0, fileSize)
	sum := md5.Sum(remoteData)
	remoteMD5 := hex.EncodeToString(sum[:])

	var dlCalls atomic.Int32
	dl := stubRangeDownloader(func(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
		dlCalls.Add(1)
		if driveID != "drv-hydrate" {
			return nil, fmt.Errorf("unexpected download for %s", driveID)
		}
		return append([]byte(nil), remoteData[start:end+1]...), nil
	})
	st, blobs, f := setupFetcherEnv(t, dl, 2)

	// 1. Local-only file reads directly from local blob with zero downloads.
	localFile, err := st.CreateLocalNode(ctx, store.RootNodeID, "local.txt", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	_, localFile, err = blobs.WriteLocalAt(ctx, localFile.NodeID, []byte("offline-local"), 0, 200)
	if err != nil {
		t.Fatalf("WriteLocalAt local: %v", err)
	}
	buf := make([]byte, 32)
	n, err := f.ReadAt(ctx, localFile, buf, 0)
	if !errors.Is(err, io.EOF) || n != len("offline-local") || string(buf[:n]) != "offline-local" {
		t.Fatalf("ReadAt local = (%d, %q, %v)", n, buf[:n], err)
	}
	if dlCalls.Load() != 0 {
		t.Fatalf("expected 0 download calls for local file, got %d", dlCalls.Load())
	}

	// 2. HydrateForWrite downloads full multi-chunk file and verifies MD5.
	remoteNode := upsertRevisionedFile(t, st, "drv-hydrate", "remote.bin", fileSize, "rev-h", remoteMD5)
	if err := f.HydrateForWrite(ctx, remoteNode); err != nil {
		t.Fatalf("HydrateForWrite: %v", err)
	}
	if dlCalls.Load() != 2 {
		t.Fatalf("download calls during HydrateForWrite = %d, want 2", dlCalls.Load())
	}

	// 3. After modifying hydrated file locally (dirty=true), ReadAt reads modified local bytes without hitting downloader.
	_, dirtyNode, err := blobs.WriteLocalAt(ctx, remoteNode.NodeID, []byte("EDITED"), 10, 300)
	if err != nil {
		t.Fatalf("WriteLocalAt remoteNode: %v", err)
	}
	beforeCalls := dlCalls.Load()
	got := make([]byte, 6)
	n, err = f.ReadAt(ctx, dirtyNode, got, 10)
	if err != nil || n != 6 || string(got) != "EDITED" {
		t.Fatalf("ReadAt dirty = (%d, %q, %v)", n, got, err)
	}
	if dlCalls.Load() != beforeCalls {
		t.Fatalf("ReadAt dirty triggered network download (%d -> %d)", beforeCalls, dlCalls.Load())
	}
}

func TestReadAtRetriesAcrossDirtyCleanTransitions(t *testing.T) {
	ctx := context.Background()
	dl := stubRangeDownloader(func(_ context.Context, _ string, start, end int64) ([]byte, error) {
		data := []byte("clean-drive-bytes")
		return append([]byte(nil), data[start:end+1]...), nil
	})
	st, blobs, f := setupFetcherEnv(t, dl, 2)

	// Case 1: Caller holds dirty=true snapshot, Uploader commits dirty: 1 -> 0 before ReadAt reads local blob.
	n, err := st.CreateLocalNode(ctx, store.RootNodeID, "flip.txt", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	_, dirtySnap, err := blobs.WriteLocalAt(ctx, n.NodeID, []byte("clean-drive-bytes"), 0, 200)
	if err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	opID, err := st.EnqueueOrCoalesceContentUpload(ctx, n.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if _, err := st.ApplyUploadCreateResult(ctx, n.NodeID, opID, dirtySnap.Generation, "drv-flip", "r1", "", "", int64(len("clean-drive-bytes")), 300, int64(len("clean-drive-bytes")), dirtySnap.MTime, false); err != nil {
		t.Fatalf("ApplyUploadCreateResult: %v", err)
	}
	got := make([]byte, len("clean-drive-bytes"))
	nr, err := f.ReadAt(ctx, dirtySnap, got, 0)
	if err != nil || nr != len(got) || string(got) != "clean-drive-bytes" {
		t.Fatalf("ReadAt across dirty->clean transition = (%d, %q, %v)", nr, got, err)
	}

	// Case 2: Caller holds clean snapshot, local writer flips dirty: 0 -> 1 before ReadChunkRangeExpected runs.
	cleanNode := seedNodeFull(t, st, "drv-flip2", "flip2.txt", 12, true, true, "rev1", "")
	if err := blobs.WriteChunk(ctx, cleanNode.NodeID, 0, []byte("0123456789ab")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, cleanNode.NodeID, []byte("LOCAL-NEW-12"), 0, 400); err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	got2 := make([]byte, 12)
	nr2, err := f.ReadAt(ctx, cleanNode, got2, 0)
	if err != nil || nr2 != 12 || string(got2) != "LOCAL-NEW-12" {
		t.Fatalf("ReadAt across clean->dirty transition = (%d, %q, %v)", nr2, got2, err)
	}
}

func TestReadAtRetriesWhenWriteLocalAtCommitsMidDownload(t *testing.T) {
	ctx := context.Background()
	var st *store.Store
	var blobs *store.BlobStore
	var targetNodeID int64

	dl := stubRangeDownloader(func(dlCtx context.Context, _ string, _, _ int64) ([]byte, error) {
		if _, err := blobs.TruncateLocal(dlCtx, targetNodeID, 0, 500); err != nil {
			return nil, fmt.Errorf("mid-download TruncateLocal: %w", err)
		}
		if _, _, err := blobs.WriteLocalAt(dlCtx, targetNodeID, []byte("MID-WRITTEN!"), 0, 501); err != nil {
			return nil, fmt.Errorf("mid-download WriteLocalAt: %w", err)
		}
		return []byte("remote-12345"), nil
	})
	var f *Fetcher
	st, blobs, f = setupFetcherEnv(t, dl, 2)
	midNode := seedNodeFull(t, st, "drv-mid", "mid.bin", 12, true, true, "rev1", "")
	targetNodeID = midNode.NodeID

	got := make([]byte, 12)
	nr, err := f.ReadAt(ctx, midNode, got, 0)
	if err != nil || nr != 12 || string(got) != "MID-WRITTEN!" {
		t.Fatalf("ReadAt mid-download dirty commit = (%d, %q, %v), want (12, %q, nil)", nr, got, err, "MID-WRITTEN!")
	}
}

func TestReadAtRetriesAcrossDirtyCleanRedirtyGeneration(t *testing.T) {
	ctx := context.Background()
	st, blobs, f := setupFetcherEnv(t, nil, 1)

	n, err := st.CreateLocalNode(ctx, store.RootNodeID, "redirty.txt", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	_, snap1, err := blobs.WriteLocalAt(ctx, n.NodeID, []byte("FIRST-BODY"), 0, 200)
	if err != nil {
		t.Fatalf("WriteLocalAt 1: %v", err)
	}
	opID, err := st.EnqueueOrCoalesceContentUpload(ctx, n.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}
	if _, err := st.ApplyUploadCreateResult(ctx, n.NodeID, opID, snap1.Generation, "drv-redirty", "r1", "", "", int64(len("FIRST-BODY")), 300, int64(len("FIRST-BODY")), snap1.MTime, false); err != nil {
		t.Fatalf("ApplyUploadCreateResult: %v", err)
	}
	if _, err := blobs.TruncateLocal(ctx, n.NodeID, 0, 400); err != nil {
		t.Fatalf("TruncateLocal: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, n.NodeID, []byte("RE-DIRTIED"), 0, 401); err != nil {
		t.Fatalf("WriteLocalAt 2: %v", err)
	}
	got := make([]byte, len("RE-DIRTIED"))
	nr, err := f.ReadAt(ctx, snap1, got, 0)
	if err != nil || nr != len(got) || string(got) != "RE-DIRTIED" {
		t.Fatalf("ReadAt dirty->clean->re-dirty = (%d, %q, %v), want (%d, %q, nil)", nr, got, err, len(got), "RE-DIRTIED")
	}
}

func TestReadAtRetriesAcrossCleanDirtyCleanGeneration(t *testing.T) {
	ctx := context.Background()
	st, blobs, f := setupFetcherEnv(t, nil, 1)

	cleanSnap := seedNodeFull(t, st, "drv-cdc", "cdc.txt", 11, true, true, "rev-1", "md5-1")
	if err := blobs.WriteChunk(ctx, cleanSnap.NodeID, 0, []byte("INITIAL-V11")); err != nil {
		t.Fatalf("WriteChunk initial: %v", err)
	}
	if _, dirtySnap, err := blobs.WriteLocalAt(ctx, cleanSnap.NodeID, []byte("CLEAN-V2-OK"), 0, 500); err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	} else {
		opID, enqErr := st.EnqueueOrCoalesceContentUpload(ctx, cleanSnap.NodeID, 0)
		if enqErr != nil {
			t.Fatalf("EnqueueOrCoalesceContentUpload: %v", enqErr)
		}
		if _, appErr := st.ApplyUploadUpdateResult(ctx, cleanSnap.NodeID, opID, dirtySnap.Generation, "drv-cdc", "rev-2", "md5-2", 11, 600, 11, dirtySnap.MTime); appErr != nil {
			t.Fatalf("ApplyUploadUpdateResult: %v", appErr)
		}
	}
	// Hydrate cached chunk for rev-2/gen-2 (as cache/sync after clean upload) while caller still holds cleanSnap (rev-1/gen-1).
	if err := blobs.WriteChunk(ctx, cleanSnap.NodeID, 0, []byte("CLEAN-V2-OK")); err != nil {
		t.Fatalf("WriteChunk clean v2: %v", err)
	}
	got := make([]byte, 11)
	nr, err := f.ReadAt(ctx, cleanSnap, got, 0)
	if err != nil || nr != 11 || string(got) != "CLEAN-V2-OK" {
		t.Fatalf("ReadAt clean->dirty->clean = (%d, %q, %v), want (11, %q, nil)", nr, got, err, "CLEAN-V2-OK")
	}
}
