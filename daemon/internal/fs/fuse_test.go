//go:build fuse

package fs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/fetch"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

func newTestShutdownContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}

type fakeRangeFunc func(ctx context.Context, driveID string, start, end int64) ([]byte, error)

func (fn fakeRangeFunc) DownloadRange(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
	return fn(ctx, driveID, start, end)
}

func (fn fakeRangeFunc) VerifyFileVersion(context.Context, string, string, string, int64) error {
	return nil
}

func registerMountCleanup(t *testing.T, mnt string, mfsPtr **MountedFS) {
	t.Helper()
	t.Cleanup(func() {
		var uErr error
		if mfsPtr != nil && *mfsPtr != nil {
			uCtx, uCancel := newTestShutdownContext()
			uErr = (*mfsPtr).Unmount(uCtx)
			uCancel()
			if uErr != nil {
				t.Errorf("Unmount(%s): %v", mnt, uErr)
			}
		}
		mounted, checkErr := IsOmaGDriveMount(mnt)
		if checkErr != nil {
			t.Errorf("IsOmaGDriveMount(%s): %v", mnt, checkErr)
			return
		}
		if uErr != nil || mounted {
			staleCtx, staleCancel := newTestShutdownContext()
			defer staleCancel()
			if _, staleErr := UnmountStale(staleCtx, mnt); staleErr != nil {
				t.Errorf("fallback UnmountStale(%s): %v (initial unmount err: %v)", mnt, staleErr, uErr)
			}
			if stillMounted, postErr := IsOmaGDriveMount(mnt); postErr != nil || stillMounted {
				t.Errorf("mountpoint %s still attached after fallback UnmountStale: mounted=%v err=%v", mnt, stillMounted, postErr)
			}
		}
	})
}

func requireFUSE(t *testing.T) {
	t.Helper()
	failOrSkip := func(format string, args ...any) {
		if os.Getenv("OMAGDRIVE_REQUIRE_FUSE") == "1" {
			t.Fatalf("OMAGDRIVE_REQUIRE_FUSE=1: "+format, args...)
		}
		t.Skipf("live FUSE unavailable: "+format, args...)
	}
	if _, err := os.Stat("/dev/fuse"); err != nil {
		failOrSkip("/dev/fuse stat failed: %v", err)
	}
	if _, err := FindFusermount3(); err != nil {
		failOrSkip("fusermount3 unavailable: %v", err)
	}
}

func setupFuseStorage(t *testing.T) (dbPath, blobsDir string, st *store.Store, blobs *store.BlobStore) {
	t.Helper()
	base := t.TempDir()
	dbPath = filepath.Join(base, "index.db")
	blobsDir = filepath.Join(base, "blobs")
	var err error
	st, err = store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	blobs, err = store.NewBlobStore(blobsDir, st)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewBlobStore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return dbPath, blobsDir, st, blobs
}

func mountTestFS(t *testing.T, mnt string, st *store.Store, reader ContentReader) *MountedFS {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var mfs *MountedFS
	registerMountCleanup(t, mnt, &mfs)

	var err error
	mfs, err = Mount(ctx, MountOptions{
		Mountpoint:          mnt,
		Store:               st,
		Reader:              reader,
		AccessFlushInterval: 100 * time.Millisecond,
	})
	if err != nil {
		if os.Getenv("OMAGDRIVE_REQUIRE_FUSE") == "1" {
			t.Fatalf("OMAGDRIVE_REQUIRE_FUSE=1: Mount(%s): %v", mnt, err)
		}
		t.Skipf("live FUSE Mount unavailable: %v", err)
	}
	return mfs
}

func buildStubPayload(t *testing.T, rawURL, docID, mimeType string) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	err := enc.Encode(struct {
		URL      string `json:"url"`
		DocID    string `json:"doc_id"`
		MimeType string `json:"mime_type"`
	}{URL: rawURL, DocID: docID, MimeType: mimeType})
	if err != nil {
		t.Fatalf("encode stub: %v", err)
	}
	return buf.Bytes()
}

func insertNode(t *testing.T, st *store.Store, parentID int64, driveID, driveName, localName, mime string, size int64, isDir, isStub, canEdit, canDownload, canTrash bool, webURL, targetID string) store.Node {
	t.Helper()
	n, err := st.UpsertNode(context.Background(), store.Node{
		ParentID:         &parentID,
		DriveID:          &driveID,
		DriveName:        driveName,
		LocalName:        localName,
		MimeType:         mime,
		Size:             size,
		MTime:            1700000010_000000000,
		CanEdit:          canEdit,
		CanDownload:      canDownload,
		CanTrash:         canTrash,
		IsDir:            isDir,
		IsWorkspaceStub:  isStub,
		WebViewLink:      webURL,
		ShortcutTargetID: targetID,
	})
	if err != nil {
		t.Fatalf("UpsertNode(%q): %v", driveName, err)
	}
	return n
}

func statMountEntry(t *testing.T, path string) unix.Stat_t {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return st
}

func TestFUSE_BrowseAndStubAttrs(t *testing.T) {
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)

	var dlCalls atomic.Int32
	f, err := fetch.NewFetcher(fetch.Options{
		Store: st,
		Blobs: blobs,
		Downloader: fakeRangeFunc(func(context.Context, string, int64, int64) ([]byte, error) {
			dlCalls.Add(1)
			return nil, errors.New("browse must not download")
		}),
	})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(f.Close)

	dir := insertNode(t, st, store.RootNodeID, "drv-dir", "Projects", "", "application/vnd.google-apps.folder", 0, true, false, true, true, true, "", "")
	roDir := insertNode(t, st, store.RootNodeID, "drv-rodir", "ReadOnly", "", "application/vnd.google-apps.folder", 0, true, false, false, true, false, "", "")
	editFile := insertNode(t, st, dir.NodeID, "drv-edit", "large.bin", "", "application/octet-stream", 9*1024*1024+1, false, false, true, true, true, "", "")
	roFile := insertNode(t, st, dir.NodeID, "drv-ro", "locked.txt", "", "text/plain", 1000, false, false, false, true, false, "", "")
	zeroFile := insertNode(t, st, dir.NodeID, "drv-zero", "empty.txt", "", "text/plain", 0, false, false, true, true, true, "", "")

	gdocPayload := buildStubPayload(t, "https://docs.google.com/document/d/doc-1/edit", "doc-1", "application/vnd.google-apps.document")
	gsheetPayload := buildStubPayload(t, "https://docs.google.com/spreadsheets/d/sheet-1/edit", "sheet-1", "application/vnd.google-apps.spreadsheet")
	gslidesPayload := buildStubPayload(t, "https://docs.google.com/presentation/d/slide-1/edit", "slide-1", "application/vnd.google-apps.presentation")
	glinkPayload := buildStubPayload(t, "https://drive.google.com/open?id=target-9", "target-9", "application/vnd.google-apps.shortcut")

	insertNode(t, st, store.RootNodeID, "doc-1", "Spec", "", "application/vnd.google-apps.document", int64(len(gdocPayload)), false, true, true, false, true, "https://docs.google.com/document/d/doc-1/edit", "")
	insertNode(t, st, store.RootNodeID, "sheet-1", "Budget", "", "application/vnd.google-apps.spreadsheet", int64(len(gsheetPayload)), false, true, true, true, true, "https://docs.google.com/spreadsheets/d/sheet-1/edit", "")
	insertNode(t, st, store.RootNodeID, "slide-1", "Deck", "", "application/vnd.google-apps.presentation", int64(len(gslidesPayload)), false, true, true, true, true, "https://docs.google.com/presentation/d/slide-1/edit", "")
	insertNode(t, st, store.RootNodeID, "short-1", "FolderLink", "", "application/vnd.google-apps.shortcut", int64(len(glinkPayload)), false, true, true, true, true, "https://drive.google.com/open?id=target-9", "target-9")

	mnt := t.TempDir()
	mountTestFS(t, mnt, st, f)

	if ok, mErr := IsOmaGDriveMount(mnt); mErr != nil || !ok {
		t.Fatalf("IsOmaGDriveMount(%s) = (%v, %v)", mnt, ok, mErr)
	}

	rootEntries, err := os.ReadDir(mnt)
	if err != nil || len(rootEntries) != 6 {
		t.Fatalf("ReadDir root = (%d entries, %v), want 6", len(rootEntries), err)
	}

	stEdit := statMountEntry(t, filepath.Join(mnt, "Projects", "large.bin"))
	wantBlocks := uint64((editFile.Size + 511) / 512)
	if stEdit.Ino != uint64(editFile.NodeID) || stEdit.Size != editFile.Size || uint64(stEdit.Blocks) != wantBlocks || stEdit.Mode&0o777 != 0o644 {
		t.Fatalf("large.bin stat = %+v (want ino=%d size=%d blocks=%d mode=0644)", stEdit, editFile.NodeID, editFile.Size, wantBlocks)
	}

	stRO := statMountEntry(t, filepath.Join(mnt, "Projects", "locked.txt"))
	if stRO.Ino != uint64(roFile.NodeID) || stRO.Mode&0o777 != 0o444 {
		t.Fatalf("locked.txt stat = %+v, want ino=%d mode=0444", stRO, roFile.NodeID)
	}
	zeroPath := filepath.Join(mnt, "Projects", "empty.txt")
	stZero := statMountEntry(t, zeroPath)
	if stZero.Ino != uint64(zeroFile.NodeID) || stZero.Size != 0 || stZero.Blocks != 0 || stZero.Mode&0o777 != 0o644 {
		t.Fatalf("empty.txt stat = %+v, want ino=%d size=0 blocks=0 mode=0644", stZero, zeroFile.NodeID)
	}
	if zeroData, zErr := os.ReadFile(zeroPath); zErr != nil || len(zeroData) != 0 {
		t.Fatalf("ReadFile(empty.txt) = (%d bytes, %v), want (0, nil)", len(zeroData), zErr)
	}
	stRODir := statMountEntry(t, filepath.Join(mnt, "ReadOnly"))
	if stRODir.Ino != uint64(roDir.NodeID) || stRODir.Mode&0o777 != 0o555 {
		t.Fatalf("ReadOnly stat = %+v, want ino=%d mode=0555", stRODir, roDir.NodeID)
	}

	stubChecks := []struct {
		name string
		want []byte
	}{
		{"Spec.gdoc", gdocPayload},
		{"Budget.gsheet", gsheetPayload},
		{"Deck.gslides", gslidesPayload},
		{"FolderLink.glink", glinkPayload},
	}
	for _, sc := range stubChecks {
		p := filepath.Join(mnt, sc.name)
		stStub := statMountEntry(t, p)
		if stStub.Mode&0o777 != 0o444 || stStub.Size != int64(len(sc.want)) {
			t.Fatalf("%s stat mode=%o size=%d, want 0444/%d", sc.name, stStub.Mode&0o777, stStub.Size, len(sc.want))
		}
		got, rErr := os.ReadFile(p)
		if rErr != nil || !bytes.Equal(got, sc.want) {
			t.Fatalf("ReadFile(%s) = (%q, %v), want %q", sc.name, got, rErr, sc.want)
		}
	}
	if gotCalls := dlCalls.Load(); gotCalls != 0 {
		t.Fatalf("unexpected DownloadRange calls during browse/stub/zero reads: %d", gotCalls)
	}
}

func TestFUSE_StreamingChunksAndMmap(t *testing.T) {
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)

	const fileSize = 5*1024*1024 + 123
	var mu sync.Mutex
	downloads := make(map[string][]string)

	dl := fakeRangeFunc(func(_ context.Context, driveID string, start, end int64) ([]byte, error) {
		mu.Lock()
		downloads[driveID] = append(downloads[driveID], driveID)
		mu.Unlock()
		out := make([]byte, end-start+1)
		for i := range out {
			out[i] = byte((start + int64(i) + 19) % 251)
		}
		return out, nil
	})

	f, err := fetch.NewFetcher(fetch.Options{Store: st, Blobs: blobs, Downloader: dl})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(f.Close)

	target := insertNode(t, st, store.RootNodeID, "drv-stream", "stream.bin", "", "application/octet-stream", fileSize, false, false, true, true, true, "", "")
	insertNode(t, st, store.RootNodeID, "drv-sibling", "sibling.bin", "", "application/octet-stream", 8*1024*1024, false, false, true, true, true, "", "")

	mnt := t.TempDir()
	mountTestFS(t, mnt, st, f)

	fh, err := os.Open(filepath.Join(mnt, "stream.bin"))
	if err != nil {
		t.Fatalf("open stream.bin: %v", err)
	}
	defer func() { _ = fh.Close() }()

	crossOff := store.ChunkSize - 64
	got := make([]byte, 192)
	n, err := fh.ReadAt(got, crossOff)
	if err != nil || n != len(got) {
		t.Fatalf("ReadAt cross-boundary = (%d, %v)", n, err)
	}
	for i, b := range got {
		want := byte((crossOff + int64(i) + 19) % 251)
		if b != want {
			t.Fatalf("cross-boundary byte %d = %d, want %d", i, b, want)
		}
	}

	mapped, err := unix.Mmap(int(fh.Fd()), 0, 4096, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		t.Fatalf("unix.Mmap: %v", err)
	}
	for i := 0; i < 64; i++ {
		if mapped[i] != byte((int64(i)+19)%251) {
			_ = unix.Munmap(mapped)
			t.Fatalf("mmap byte %d mismatch", i)
		}
	}
	if err := unix.Munmap(mapped); err != nil {
		t.Fatalf("unix.Munmap: %v", err)
	}

	mu.Lock()
	targetHits := len(downloads["drv-stream"])
	siblingHits := len(downloads["drv-sibling"])
	mu.Unlock()
	if targetHits != 2 || siblingHits != 0 {
		t.Fatalf("downloads target=%d sibling=%d, want 2 and 0", targetHits, siblingHits)
	}
	allocBytes, err := blobs.AllocatedBytes(target.NodeID)
	if err != nil || allocBytes <= 0 {
		t.Fatalf("AllocatedBytes = (%d, %v), want > 0", allocBytes, err)
	}
}

func TestFUSE_ReadOnlyErrnos(t *testing.T) {
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)

	f, err := fetch.NewFetcher(fetch.Options{Store: st, Blobs: blobs})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(f.Close)

	insertNode(t, st, store.RootNodeID, "drv-ed", "edit.txt", "", "text/plain", 12, false, false, true, true, true, "", "")
	insertNode(t, st, store.RootNodeID, "drv-ro", "ro.txt", "", "text/plain", 12, false, false, false, true, false, "", "")
	stubBytes := buildStubPayload(t, "https://docs.google.com/document/d/doc-ro/edit", "doc-ro", "application/vnd.google-apps.document")
	insertNode(t, st, store.RootNodeID, "doc-ro", "Doc", "", "application/vnd.google-apps.document", int64(len(stubBytes)), false, true, true, true, true, "https://docs.google.com/document/d/doc-ro/edit", "")

	mnt := t.TempDir()
	mountTestFS(t, mnt, st, f)

	errnoChecks := []struct {
		name string
		fn   func() error
		want syscall.Errno
	}{
		{"open_editable_wronly", func() error { _, e := os.OpenFile(filepath.Join(mnt, "edit.txt"), os.O_WRONLY, 0); return e }, syscall.EROFS},
		{"open_ro_wronly", func() error { _, e := os.OpenFile(filepath.Join(mnt, "ro.txt"), os.O_WRONLY, 0); return e }, syscall.EACCES},
		{"open_stub_trunc", func() error {
			_, e := os.OpenFile(filepath.Join(mnt, "Doc.gdoc"), os.O_RDWR|os.O_TRUNC, 0)
			return e
		}, syscall.EACCES},
		{"chmod_editable", func() error { return os.Chmod(filepath.Join(mnt, "edit.txt"), 0o600) }, syscall.EROFS},
		{"truncate_ro", func() error { return os.Truncate(filepath.Join(mnt, "ro.txt"), 0) }, syscall.EACCES},
		{"unlink_editable", func() error { return os.Remove(filepath.Join(mnt, "edit.txt")) }, syscall.EROFS},
		{"unlink_stub", func() error { return os.Remove(filepath.Join(mnt, "Doc.gdoc")) }, syscall.EROFS},
		{"unlink_ro", func() error { return os.Remove(filepath.Join(mnt, "ro.txt")) }, syscall.EACCES},
		{"mkdir", func() error { return os.Mkdir(filepath.Join(mnt, "newdir"), 0o755) }, syscall.EROFS},
		{"rename", func() error { return os.Rename(filepath.Join(mnt, "edit.txt"), filepath.Join(mnt, "moved.txt")) }, syscall.EROFS},
		{"symlink", func() error { return os.Symlink("edit.txt", filepath.Join(mnt, "sym")) }, syscall.EPERM},
		{"hardlink", func() error { return os.Link(filepath.Join(mnt, "edit.txt"), filepath.Join(mnt, "hard")) }, syscall.EPERM},
		{"getxattr", func() error { _, e := unix.Getxattr(filepath.Join(mnt, "edit.txt"), "user.test", nil); return e }, syscall.ENOTSUP},
		{"setxattr", func() error {
			return unix.Setxattr(filepath.Join(mnt, "edit.txt"), "user.test", []byte("1"), 0)
		}, syscall.ENOTSUP},
	}

	for _, tc := range errnoChecks {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.fn()
			if !errors.Is(err, tc.want) {
				t.Fatalf("%s err = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

func TestFUSE_OfflineEIOAndRebootRemount(t *testing.T) {
	requireFUSE(t)
	dbPath, blobsDir, st1, blobs1 := setupFuseStorage(t)

	const payload = "cached-across-reboot-payload"
	onlineDL := fakeRangeFunc(func(_ context.Context, driveID string, _, _ int64) ([]byte, error) {
		if driveID == "drv-cached" {
			return []byte(payload), nil
		}
		return nil, syscall.EIO
	})
	f1, err := fetch.NewFetcher(fetch.Options{Store: st1, Blobs: blobs1, Downloader: onlineDL})
	if err != nil {
		t.Fatalf("NewFetcher 1: %v", err)
	}

	dir := insertNode(t, st1, store.RootNodeID, "drv-docs", "Docs", "", "application/vnd.google-apps.folder", 0, true, false, true, true, true, "", "")
	insertNode(t, st1, dir.NodeID, "drv-cached", "cached.txt", "", "text/plain", int64(len(payload)), false, false, true, true, true, "", "")
	insertNode(t, st1, dir.NodeID, "drv-uncached", "uncached.bin", "", "application/octet-stream", 65536, false, false, true, true, true, "", "")
	stubBytes := buildStubPayload(t, "https://docs.google.com/document/d/doc-off/edit", "doc-off", "application/vnd.google-apps.document")
	insertNode(t, st1, dir.NodeID, "doc-off", "Notes", "", "application/vnd.google-apps.document", int64(len(stubBytes)), false, true, true, true, true, "https://docs.google.com/document/d/doc-off/edit", "")

	mnt := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mfs1, err := Mount(ctx, MountOptions{Mountpoint: mnt, Store: st1, Reader: f1})
	if err != nil {
		t.Fatalf("Mount 1: %v", err)
	}
	t.Cleanup(func() {
		uCtx, uCancel := newTestShutdownContext()
		defer uCancel()
		_ = mfs1.Unmount(uCtx)
	})

	got1, err := os.ReadFile(filepath.Join(mnt, "Docs", "cached.txt"))
	if err != nil || string(got1) != payload {
		t.Fatalf("initial cached read = (%q, %v)", got1, err)
	}
	if err := mfs1.Unmount(ctx); err != nil {
		t.Fatalf("Unmount 1: %v", err)
	}
	f1.Close()
	if err := st1.Close(); err != nil {
		t.Fatalf("st1.Close: %v", err)
	}

	// Simulate reboot: reopen Store + BlobStore with offline Fetcher (nil Downloader).
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	blobs2, err := store.NewBlobStore(blobsDir, st2)
	if err != nil {
		t.Fatalf("reopen BlobStore: %v", err)
	}
	if err := blobs2.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	f2, err := fetch.NewFetcher(fetch.Options{Store: st2, Blobs: blobs2, Downloader: nil})
	if err != nil {
		t.Fatalf("NewFetcher 2: %v", err)
	}
	t.Cleanup(f2.Close)

	mountTestFS(t, mnt, st2, f2)

	entries, err := os.ReadDir(filepath.Join(mnt, "Docs"))
	if err != nil || len(entries) != 3 {
		t.Fatalf("offline ReadDir Docs = (%d, %v), want 3", len(entries), err)
	}
	gotCached, err := os.ReadFile(filepath.Join(mnt, "Docs", "cached.txt"))
	if err != nil || string(gotCached) != payload {
		t.Fatalf("offline cached read = (%q, %v)", gotCached, err)
	}
	gotStub, err := os.ReadFile(filepath.Join(mnt, "Docs", "Notes.gdoc"))
	if err != nil || !bytes.Equal(gotStub, stubBytes) {
		t.Fatalf("offline stub read = (%q, %v)", gotStub, err)
	}

	start := time.Now()
	_, uncachedErr := os.ReadFile(filepath.Join(mnt, "Docs", "uncached.bin"))
	elapsed := time.Since(start)
	if !errors.Is(uncachedErr, syscall.EIO) {
		t.Fatalf("offline uncached read err = %v, want EIO", uncachedErr)
	}
	if elapsed >= time.Second {
		t.Fatalf("offline uncached read took %v, expected prompt EIO", elapsed)
	}
}

func TestFUSE_BusyLazyUnmount(t *testing.T) {
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)

	dl := fakeRangeFunc(func(_ context.Context, _ string, _, _ int64) ([]byte, error) {
		return []byte("busy-open-handle-bytes"), nil
	})
	f, err := fetch.NewFetcher(fetch.Options{Store: st, Blobs: blobs, Downloader: dl})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(f.Close)

	insertNode(t, st, store.RootNodeID, "drv-busy", "busy.txt", "", "text/plain", 22, false, false, true, true, true, "", "")

	mnt := t.TempDir()
	mfs := mountTestFS(t, mnt, st, f)

	openFile, err := os.Open(filepath.Join(mnt, "busy.txt"))
	if err != nil {
		t.Fatalf("open busy.txt: %v", err)
	}
	var one [1]byte
	if _, err := io.ReadFull(openFile, one[:]); err != nil {
		_ = openFile.Close()
		t.Fatalf("read busy.txt: %v", err)
	}

	// Unmount must complete promptly via lazy fusermount3 -u -z while openFile stays open.
	uCtx, uCancel := newTestShutdownContext()
	defer uCancel()
	start := time.Now()
	if err := mfs.Unmount(uCtx); err != nil {
		_ = openFile.Close()
		t.Fatalf("Unmount with busy open fd failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		_ = openFile.Close()
		t.Fatalf("busy lazy Unmount took too long: %v", elapsed)
	}
	if mounted, mErr := IsOmaGDriveMount(mnt); mErr != nil || mounted {
		_ = openFile.Close()
		t.Fatalf("mountpoint still listed in mountinfo after lazy unmount: (%v, %v)", mounted, mErr)
	}
	if err := openFile.Close(); err != nil {
		t.Fatalf("close held fd after lazy unmount: %v", err)
	}
}

func TestFUSE_MountAbortsIfFileAppearsDuringAttach(t *testing.T) {
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)

	f, err := fetch.NewFetcher(fetch.Options{Store: st, Blobs: blobs})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(f.Close)

	mnt := t.TempDir()
	var mfs *MountedFS
	registerMountCleanup(t, mnt, &mfs)

	raceFile := filepath.Join(mnt, "race.txt")
	ctx, cancel := newTestShutdownContext()
	defer cancel()

	mfs, err = Mount(ctx, MountOptions{
		Mountpoint: mnt,
		Store:      st,
		Reader:     f,
		beforeAttachHook: func() {
			if wErr := os.WriteFile(raceFile, []byte("keep-local"), 0o600); wErr != nil {
				t.Errorf("beforeAttachHook write: %v", wErr)
			}
		},
	})
	if !errors.Is(err, ErrMountpointNotEmpty) || mfs != nil {
		t.Fatalf("Mount = (%v, %v), want ErrMountpointNotEmpty", mfs, err)
	}
	if mounted, mErr := IsOmaGDriveMount(mnt); mErr != nil || mounted {
		t.Fatalf("mount remained active after attach abort: (%v, %v)", mounted, mErr)
	}
	got, rErr := os.ReadFile(raceFile)
	if rErr != nil || string(got) != "keep-local" {
		t.Fatalf("race file after aborted Mount = (%q, %v), want %q", string(got), rErr, "keep-local")
	}
}

type failingVerifierDownloader struct {
	fakeRangeFunc
	err error
}

func (d failingVerifierDownloader) VerifyFileVersion(context.Context, string, string, string, int64) error {
	return d.err
}

func TestFUSE_VerifierFailureReturnsEIO(t *testing.T) {
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)

	dl := failingVerifierDownloader{
		fakeRangeFunc: func(_ context.Context, _ string, _, _ int64) ([]byte, error) {
			return []byte("stale-payload"), nil
		},
		err: errors.New("version mismatch in mock verifier"),
	}
	f, err := fetch.NewFetcher(fetch.Options{Store: st, Blobs: blobs, Downloader: dl})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(f.Close)

	node := insertNode(t, st, store.RootNodeID, "drv-verfail", "verfail.txt", "", "text/plain", 13, false, false, true, true, true, "", "")

	mnt := t.TempDir()
	mountTestFS(t, mnt, st, f)

	if _, rErr := os.ReadFile(filepath.Join(mnt, "verfail.txt")); !errors.Is(rErr, syscall.EIO) {
		t.Fatalf("ReadFile after VerifyFileVersion failure err = %v, want EIO", rErr)
	}
	if has, hErr := blobs.HasChunk(context.Background(), node.NodeID, 0); hErr != nil || has {
		t.Fatalf("chunk cached despite verifier failure: (%v, %v)", has, hErr)
	}
}

type testHandleTracker struct {
	mu       sync.Mutex
	counts   map[int64]int
	opens    int
	releases int
}

func newTestHandleTracker() *testHandleTracker {
	return &testHandleTracker{counts: make(map[int64]int)}
}

func (tr *testHandleTracker) OnOpen(nodeID int64) {
	tr.mu.Lock()
	tr.counts[nodeID]++
	tr.opens++
	tr.mu.Unlock()
}

func (tr *testHandleTracker) OnRelease(nodeID int64) {
	tr.mu.Lock()
	tr.counts[nodeID]--
	tr.releases++
	tr.mu.Unlock()
}

func (tr *testHandleTracker) snapshot(nodeID int64) (count, opens, releases int) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.counts[nodeID], tr.opens, tr.releases
}

func TestFUSE_OpenHandleTrackerLifecycle(t *testing.T) {
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)
	mountpoint := t.TempDir()
	f, fErr := fetch.NewFetcher(fetch.Options{
		Store: st, Blobs: blobs,
		Downloader: fakeRangeFunc(func(_ context.Context, _ string, _, _ int64) ([]byte, error) {
			return []byte("tracked-open-content"), nil
		}),
	})
	if fErr != nil {
		t.Fatalf("NewFetcher: %v", fErr)
	}
	t.Cleanup(f.Close)

	dir := insertNode(t, st, store.RootNodeID, "drv-track-dir", "Docs", "", "application/vnd.google-apps.folder", 0, true, false, true, true, true, "", "")
	fileNode := insertNode(t, st, dir.NodeID, "drv-track-file", "track.bin", "", "application/octet-stream", 20, false, false, true, true, true, "", "")

	tracker := newTestHandleTracker()
	var mfs *MountedFS
	registerMountCleanup(t, mountpoint, &mfs)
	ctx, cancel := newTestShutdownContext()
	defer cancel()
	var err error
	if mfs, err = Mount(ctx, MountOptions{Mountpoint: mountpoint, Store: st, Reader: f, HandleTracker: tracker, AccessFlushInterval: 100 * time.Millisecond}); err != nil {
		t.Fatalf("Mount: %v", err)
	}

	// Opening/reading directory must NOT notify HandleTracker.
	if entries, rErr := os.ReadDir(filepath.Join(mountpoint, "Docs")); rErr != nil || len(entries) != 1 {
		t.Fatalf("ReadDir Docs = (%d, %v), want 1", len(entries), rErr)
	}
	if cnt, opens, releases := tracker.snapshot(dir.NodeID); cnt != 0 || opens != 0 || releases != 0 {
		t.Fatalf("Opendir touched HandleTracker: count=%d opens=%d releases=%d", cnt, opens, releases)
	}

	// Two simultaneous opens on the same file increment count to 2.
	p := filepath.Join(mountpoint, "Docs", "track.bin")
	fh1, err := os.Open(p)
	if err != nil {
		t.Fatalf("open fh1: %v", err)
	}
	fh2, err := os.Open(p)
	if err != nil {
		_ = fh1.Close()
		t.Fatalf("open fh2: %v", err)
	}
	if cnt, opens, _ := tracker.snapshot(fileNode.NodeID); cnt != 2 || opens != 2 {
		_ = fh1.Close()
		_ = fh2.Close()
		t.Fatalf("after 2 simultaneous opens: count=%d opens=%d, want 2/2", cnt, opens)
	}

	buf := make([]byte, 20)
	if n, rErr := io.ReadFull(fh1, buf); rErr != nil || n != 20 {
		_ = fh1.Close()
		_ = fh2.Close()
		t.Fatalf("ReadFull fh1 = (%d, %v)", n, rErr)
	}

	waitCount := func(want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if cnt, _, _ := tracker.snapshot(fileNode.NodeID); cnt == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		cnt, opens, releases := tracker.snapshot(fileNode.NodeID)
		t.Fatalf("timed out waiting for open count = %d (got count=%d opens=%d releases=%d)", want, cnt, opens, releases)
	}

	if err := fh1.Close(); err != nil {
		_ = fh2.Close()
		t.Fatalf("close fh1: %v", err)
	}
	waitCount(1)

	if err := fh2.Close(); err != nil {
		t.Fatalf("close fh2: %v", err)
	}
	waitCount(0)

	if _, opens, releases := tracker.snapshot(fileNode.NodeID); opens != 2 || releases != 2 {
		t.Fatalf("final tracker totals: opens=%d releases=%d, want 2/2", opens, releases)
	}
}

type fuseTestUploadNotifier struct {
	count atomic.Int32
}

func (n *fuseTestUploadNotifier) Notify() { n.count.Add(1) }

func mountWritableTestFS(t *testing.T, dl fetch.RangeDownloader, notif UploadNotifier) (string, *store.Store, *store.BlobStore) {
	t.Helper()
	requireFUSE(t)
	_, _, st, blobs := setupFuseStorage(t)
	fetcher, err := fetch.NewFetcher(fetch.Options{
		Store:                  st,
		Blobs:                  blobs,
		Downloader:             dl,
		MaxConcurrentDownloads: 2,
	})
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(fetcher.Close)

	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		t.Fatalf("MkdirAll mountpoint: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var mfs *MountedFS
	registerMountCleanup(t, mnt, &mfs)

	mfs, err = Mount(ctx, MountOptions{
		Mountpoint:          mnt,
		Store:               st,
		Reader:              fetcher,
		Blobs:               blobs,
		Hydrator:            fetcher,
		UploadNotifier:      notif,
		UploadDebounce:      20 * time.Millisecond,
		AccessFlushInterval: 100 * time.Millisecond,
	})
	if err != nil {
		if os.Getenv("OMAGDRIVE_REQUIRE_FUSE") == "1" {
			t.Fatalf("OMAGDRIVE_REQUIRE_FUSE=1: Mount(%s): %v", mnt, err)
		}
		t.Skipf("live FUSE Mount unavailable: %v", err)
	}
	return mnt, st, blobs
}

func TestFUSE_WriteCreateMkdirTruncateAndSpikeS04(t *testing.T) {
	ctx := context.Background()
	var dlCalls atomic.Int32
	offlineErr := errors.New("offline")
	dl := fakeRangeFunc(func(_ context.Context, driveID string, start, end int64) ([]byte, error) {
		dlCalls.Add(1)
		switch driveID {
		case "drv-remote":
			payload := []byte("0123456789ABCDEF")
			return append([]byte(nil), payload[start:end+1]...), nil
		case "drv-offline":
			return nil, offlineErr
		default:
			return nil, errors.New("unexpected download for " + driveID)
		}
	})
	notif := &fuseTestUploadNotifier{}
	mnt, st, _ := mountWritableTestFS(t, dl, notif)

	remoteNode := insertNode(t, st, store.RootNodeID, "drv-remote", "remote.txt", "", "text/plain", 16, false, false, true, true, true, "", "")
	_ = insertNode(t, st, store.RootNodeID, "drv-trunc", "trunc.txt", "", "text/plain", 100, false, false, true, true, true, "", "")
	_ = insertNode(t, st, store.RootNodeID, "drv-offline", "offline.txt", "", "text/plain", 32, false, false, true, true, true, "", "")
	_ = insertNode(t, st, store.RootNodeID, "drv-ro", "readonly.txt", "", "text/plain", 8, false, false, false, true, false, "", "")
	stubNode := insertNode(t, st, store.RootNodeID, "drv-stub", "doc", "", "application/vnd.google-apps.document", 32, false, true, true, false, true, "https://docs.google.com/document/d/drv-stub/edit", "")

	// 1. Mkdir + Create + Write + Fsync + Release debounced upload + Chmod no-op.
	subDir := filepath.Join(mnt, "work")
	if err := os.Mkdir(subDir, 0o755); err != nil {
		t.Fatalf("Mkdir work: %v", err)
	}
	createdPath := filepath.Join(subDir, "draft.txt")
	cf, err := os.OpenFile(createdPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("Create draft.txt: %v", err)
	}
	if _, err := cf.WriteString("hello "); err != nil {
		_ = cf.Close()
		t.Fatalf("WriteString 1: %v", err)
	}
	if _, err := cf.WriteString("world"); err != nil {
		_ = cf.Close()
		t.Fatalf("WriteString 2: %v", err)
	}
	if err := cf.Sync(); err != nil {
		_ = cf.Close()
		t.Fatalf("Sync draft.txt: %v", err)
	}
	if err := cf.Close(); err != nil {
		t.Fatalf("Close draft.txt: %v", err)
	}
	if err := os.Chmod(createdPath, 0o755); err != nil {
		t.Fatalf("Chmod no-op failed: %v", err)
	}
	gotDraft, err := os.ReadFile(createdPath)
	if err != nil || string(gotDraft) != "hello world" {
		t.Fatalf("ReadFile draft.txt = (%q, %v)", gotDraft, err)
	}
	if pending, err := st.CountPendingUploads(ctx); err != nil || pending < 2 {
		t.Fatalf("expected mkdir+create queued, got pending=%d err=%v", pending, err)
	}

	// 2. Spike S04: O_WRONLY without O_TRUNC on remote.txt does zero download or dirtying.
	probeF, err := os.OpenFile(filepath.Join(mnt, "remote.txt"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("Spike S04 Open(O_WRONLY): %v", err)
	}
	if err := probeF.Close(); err != nil {
		t.Fatalf("Close probeF: %v", err)
	}
	afterProbe, _ := st.GetNode(ctx, remoteNode.NodeID)
	if dlCalls.Load() != 0 || afterProbe.Dirty {
		t.Fatalf("Spike S04 violated: dlCalls=%d dirty=%v", dlCalls.Load(), afterProbe.Dirty)
	}

	// 3. Partial write hydrates remote.txt first, then writes cleanly.
	rf, err := os.OpenFile(filepath.Join(mnt, "remote.txt"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("Open(O_WRONLY) remote.txt: %v", err)
	}
	if _, err := rf.WriteAt([]byte("ZZ"), 4); err != nil {
		_ = rf.Close()
		t.Fatalf("WriteAt remote.txt: %v", err)
	}
	_ = rf.Close()
	if dlCalls.Load() != 1 {
		t.Fatalf("expected 1 hydration download for partial write, got %d", dlCalls.Load())
	}
	gotRemote, err := os.ReadFile(filepath.Join(mnt, "remote.txt"))
	if err != nil || string(gotRemote) != "0123ZZ6789ABCDEF" {
		t.Fatalf("ReadFile patched remote.txt = (%q, %v)", gotRemote, err)
	}

	// 4. O_TRUNC on uncached file truncates to 0 with ZERO remote download.
	beforeTruncCalls := dlCalls.Load()
	tf, err := os.OpenFile(filepath.Join(mnt, "trunc.txt"), os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		t.Fatalf("Open(O_WRONLY|O_TRUNC) trunc.txt: %v", err)
	}
	if _, err := tf.WriteString("tiny"); err != nil {
		_ = tf.Close()
		t.Fatalf("WriteString trunc.txt: %v", err)
	}
	_ = tf.Close()
	if dlCalls.Load() != beforeTruncCalls {
		t.Fatalf("O_TRUNC triggered remote download (%d -> %d)", beforeTruncCalls, dlCalls.Load())
	}
	gotTrunc, err := os.ReadFile(filepath.Join(mnt, "trunc.txt"))
	if err != nil || string(gotTrunc) != "tiny" {
		t.Fatalf("ReadFile trunc.txt = (%q, %v)", gotTrunc, err)
	}

	// 5. Offline hydration failure on partial truncate/write surfaces EIO.
	if err := os.Truncate(filepath.Join(mnt, "offline.txt"), 10); !errors.Is(err, syscall.EIO) {
		t.Fatalf("offline non-zero truncate err = %v, want EIO", err)
	}

	// 6. Read-only & Workspace stub edits rejected with EACCES.
	for _, p := range []string{filepath.Join(mnt, "readonly.txt"), filepath.Join(mnt, stubNode.LocalName)} {
		if _, err := os.OpenFile(p, os.O_WRONLY, 0); !errors.Is(err, syscall.EACCES) {
			t.Fatalf("Open(O_WRONLY) %s err = %v, want EACCES", p, err)
		}
	}

	// 7. utimens updates mtime live via FUSE.
	customTime := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	if err := os.Chtimes(createdPath, customTime, customTime); err != nil {
		t.Fatalf("Chtimes draft.txt: %v", err)
	}
	stInfo, err := os.Stat(createdPath)
	if err != nil || !stInfo.ModTime().Equal(customTime) {
		t.Fatalf("Stat after Chtimes = (%v, %v), want %v", stInfo, err, customTime)
	}
}

func TestFUSE_INV_STORE_03_DirtyAndOpenWriteLiveGetAttr(t *testing.T) {
	ctx := context.Background()
	dl := fakeRangeFunc(func(context.Context, string, int64, int64) ([]byte, error) {
		return nil, errors.New("unexpected download")
	})
	mnt, st, blobs := mountWritableTestFS(t, dl, nil)

	rootID := store.RootNodeID
	drvID := "drv-online-only"
	if _, err := st.UpsertNode(ctx, store.Node{
		ParentID:    &rootID,
		DriveID:     &drvID,
		DriveName:   "online.bin",
		Size:        1025,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		MTime:       1700000000_000000000,
	}); err != nil {
		t.Fatalf("UpsertNode online.bin: %v", err)
	}

	// Online-only uncached file reports ceil(1025/512) = 3 blocks via Getattr.
	var onlineStat unix.Stat_t
	if err := unix.Stat(filepath.Join(mnt, "online.bin"), &onlineStat); err != nil {
		t.Fatalf("unix.Stat online.bin: %v", err)
	}
	if onlineStat.Size != 1025 || onlineStat.Blocks != 3 {
		t.Fatalf("online-only stat = (size=%d blocks=%d), want (1025, 3)", onlineStat.Size, onlineStat.Blocks)
	}

	// Drive-backed cached file dirtied via write reflects dirty blob size/blocks/mtime over stale SQLite metadata.
	const blobMTimeSec = int64(1700000999)
	dirtyDriveID := "drv-dirty-cached"
	dirtyNode, err := st.UpsertNode(ctx, store.Node{
		ParentID:    &rootID,
		DriveID:     &dirtyDriveID,
		DriveName:   "dirty.bin",
		Size:        4,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		MTime:       1700000050_000000000,
	})
	if err != nil {
		t.Fatalf("UpsertNode dirty.bin: %v", err)
	}
	if err := blobs.WriteChunk(ctx, dirtyNode.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk dirty.bin: %v", err)
	}
	df, err := os.OpenFile(filepath.Join(mnt, "dirty.bin"), os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("OpenFile dirty.bin: %v", err)
	}
	if _, err := df.Write(bytes.Repeat([]byte("D"), 2048)); err != nil {
		_ = df.Close()
		t.Fatalf("Write dirty.bin: %v", err)
	}
	if err := df.Close(); err != nil {
		t.Fatalf("Close dirty.bin: %v", err)
	}
	if err := blobs.SetLocalBlobMTime(ctx, dirtyNode.NodeID, blobMTimeSec*1_000_000_000); err != nil {
		t.Fatalf("SetLocalBlobMTime dirty.bin: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET size = 100, mtime = 1700000100000000000 WHERE node_id = ?`, dirtyNode.NodeID); err != nil {
		t.Fatalf("skew SQLite size/mtime: %v", err)
	}
	// Let 1s kernel attrTimeout from the preceding Write expire so os.Stat issues live Getattr.
	time.Sleep(1100 * time.Millisecond)
	dirtyOSStat, err := os.Stat(filepath.Join(mnt, "dirty.bin"))
	if err != nil {
		t.Fatalf("os.Stat dirty.bin: %v", err)
	}
	dirtySysStat, ok := dirtyOSStat.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("expected *syscall.Stat_t from os.Stat, got %T", dirtyOSStat.Sys())
	}
	if dirtyOSStat.Size() != 2048 || dirtySysStat.Blocks != 4 || dirtyOSStat.ModTime().Unix() != blobMTimeSec {
		t.Fatalf("dirty blob os.Stat = (size=%d blocks=%d mtime=%d), want (2048, 4, %d)",
			dirtyOSStat.Size(), dirtySysStat.Blocks, dirtyOSStat.ModTime().Unix(), blobMTimeSec)
	}

	// Open-write file reflects live size & ceil(size/512) blocks even before close(2).
	livePath := filepath.Join(mnt, "live.bin")
	f, err := os.OpenFile(livePath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("Create live.bin: %v", err)
	}
	defer func() { _ = f.Close() }()

	if _, err := f.Write(bytes.Repeat([]byte("A"), 1500)); err != nil {
		t.Fatalf("Write live.bin: %v", err)
	}
	var liveStat unix.Stat_t
	if err := unix.Stat(livePath, &liveStat); err != nil {
		t.Fatalf("unix.Stat open-write live.bin: %v", err)
	}
	if liveStat.Size != 1500 || liveStat.Blocks != 3 {
		t.Fatalf("live open-write stat = (size=%d blocks=%d), want (1500, 3)", liveStat.Size, liveStat.Blocks)
	}
}

func TestFUSE_AppendPartialCleanProbeAndDirUtimens(t *testing.T) {
	ctx := context.Background()
	const tailPayload = "0123456789ABCDEF"
	totalSize := int64(store.ChunkSize) + int64(len(tailPayload))
	chunk0 := bytes.Repeat([]byte("A"), int(store.ChunkSize))
	dl := fakeRangeFunc(func(_ context.Context, driveID string, start, end int64) ([]byte, error) {
		if driveID == "drv-append-partial" && start >= store.ChunkSize {
			return append([]byte(nil), tailPayload[start-store.ChunkSize:end-store.ChunkSize+1]...), nil
		}
		return nil, errors.New("unexpected download for " + driveID)
	})
	mnt, st, blobs := mountWritableTestFS(t, dl, nil)

	rootID := store.RootNodeID
	drvID := "drv-append-partial"
	node, err := st.UpsertNode(ctx, store.Node{
		ParentID:    &rootID,
		DriveID:     &drvID,
		DriveName:   "append.bin",
		Size:        totalSize,
		MTime:       5_000_000_000,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode append.bin: %v", err)
	}
	if err := blobs.WriteChunk(ctx, node.NodeID, 0, chunk0); err != nil {
		t.Fatalf("WriteChunk partial local blob: %v", err)
	}

	target := filepath.Join(mnt, "append.bin")
	probeF, err := os.OpenFile(target, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("Open(O_WRONLY) probe: %v", err)
	}
	var stProbe unix.Stat_t
	if err := unix.Stat(target, &stProbe); err != nil {
		_ = probeF.Close()
		t.Fatalf("unix.Stat under probe: %v", err)
	}
	_ = probeF.Close()
	if stProbe.Size != totalSize || stProbe.Mtim.Sec != 5 {
		t.Fatalf("open O_WRONLY probe leaked partial blob attr: size=%d mtime=%d (want %d, 5)", stProbe.Size, stProbe.Mtim.Sec, totalSize)
	}

	appendF, err := os.OpenFile(target, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("Open(O_WRONLY|O_APPEND): %v", err)
	}
	if _, err := appendF.WriteString("TAIL"); err != nil {
		_ = appendF.Close()
		t.Fatalf("WriteString append: %v", err)
	}
	if err := appendF.Close(); err != nil {
		t.Fatalf("Close append: %v", err)
	}
	got, err := os.ReadFile(target)
	if err != nil || int64(len(got)) != totalSize+4 || string(got[store.ChunkSize:]) != tailPayload+"TAIL" {
		t.Fatalf("ReadFile after append: len=%d err=%v tail=%q", len(got), err, string(got[min(len(got), int(store.ChunkSize)):]))
	}

	customTime := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	dirPath := filepath.Join(mnt, "utimens-dir")
	if err := os.Mkdir(dirPath, 0o755); err != nil {
		t.Fatalf("Mkdir utimens-dir: %v", err)
	}
	if err := os.Chtimes(dirPath, customTime, customTime); err != nil {
		t.Fatalf("os.Chtimes(subdir): %v", err)
	}
	if info, err := os.Stat(dirPath); err != nil || !info.ModTime().Equal(customTime) {
		t.Fatalf("Stat(subdir) after Chtimes = (%v, %v), want %v", info, err, customTime)
	}
	if err := os.Chtimes(mnt, customTime, customTime); err != nil {
		t.Fatalf("os.Chtimes(mount root): %v", err)
	}
	if rootNode, err := st.GetNode(ctx, store.RootNodeID); err != nil || rootNode.MTime != customTime.UnixNano() {
		t.Fatalf("root GetNode mtime after Chtimes = (%d, %v), want %d", rootNode.MTime, err, customTime.UnixNano())
	}
}

func TestFUSE_ReadOnlyFileChmodChownNoOpAndRejectsEdits(t *testing.T) {
	requireFUSE(t)
	ctx := context.Background()
	dl := fakeRangeFunc(func(context.Context, string, int64, int64) ([]byte, error) {
		return nil, errors.New("no download expected")
	})
	mnt, st, _ := mountWritableTestFS(t, dl, nil)

	roID := "drv-ro-live"
	rootID := store.RootNodeID
	if _, err := st.UpsertNode(ctx, store.Node{
		ParentID:    &rootID,
		DriveID:     &roID,
		DriveName:   "readonly.txt",
		MimeType:    "text/plain",
		Size:        10,
		CanEdit:     false,
		CanDownload: true,
	}); err != nil {
		t.Fatalf("UpsertNode readonly.txt: %v", err)
	}
	stubID := "doc-ro-live"
	stubJSON := `{"url":"https://docs.google.com/document/d/doc-ro-live/edit","doc_id":"doc-ro-live","mime_type":"application/vnd.google-apps.document"}`
	if _, err := st.UpsertNode(ctx, store.Node{
		ParentID:        &rootID,
		DriveID:         &stubID,
		DriveName:       "DocLive",
		MimeType:        "application/vnd.google-apps.document",
		Size:            int64(len(stubJSON)),
		IsWorkspaceStub: true,
		CanEdit:         true,
		CanDownload:     true,
		WebViewLink:     "https://docs.google.com/document/d/doc-ro-live/edit",
	}); err != nil {
		t.Fatalf("UpsertNode DocLive: %v", err)
	}

	roPath := filepath.Join(mnt, "readonly.txt")
	stubPath := filepath.Join(mnt, "DocLive.gdoc")
	for _, p := range []string{roPath, stubPath} {
		if err := os.Chmod(p, 0o755); err != nil {
			t.Fatalf("os.Chmod(%q) no-op failed: %v", p, err)
		}
		if err := os.Chown(p, os.Getuid(), os.Getgid()); err != nil {
			t.Fatalf("os.Chown(%q) no-op failed: %v", p, err)
		}
		if err := os.Truncate(p, 0); !errors.Is(err, syscall.EACCES) {
			t.Fatalf("os.Truncate(%q, 0) err = %v, want EACCES", p, err)
		}
		ts := time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)
		if err := os.Chtimes(p, ts, ts); !errors.Is(err, syscall.EACCES) {
			t.Fatalf("os.Chtimes(%q) err = %v, want EACCES", p, err)
		}
	}
}
