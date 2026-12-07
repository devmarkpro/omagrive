//go:build fuse

package fuseprobe

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

const smokePayload = "omagdrive-fuse-ok\n"

type probeRoot struct {
	fs.Inode
}

var (
	_ fs.NodeLookuper  = (*probeRoot)(nil)
	_ fs.NodeReaddirer = (*probeRoot)(nil)
)

func (r *probeRoot) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if name != "hello.txt" {
		return nil, syscall.ENOENT
	}
	out.Mode = fuse.S_IFREG | 0o444
	out.Size = uint64(len(smokePayload))
	out.Blocks = (out.Size + 511) / 512
	child := r.NewPersistentInode(ctx, &probeFile{}, fs.StableAttr{Mode: fuse.S_IFREG, Ino: 2})
	return child, 0
}

func (r *probeRoot) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	return fs.NewListDirStream([]fuse.DirEntry{
		{Name: "hello.txt", Mode: fuse.S_IFREG, Ino: 2},
	}), 0
}

type probeFile struct {
	fs.Inode
}

var (
	_ fs.NodeGetattrer = (*probeFile)(nil)
	_ fs.NodeOpener    = (*probeFile)(nil)
)

func (f *probeFile) Getattr(ctx context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	out.Mode = fuse.S_IFREG | 0o444
	out.Size = uint64(len(smokePayload))
	out.Blocks = (out.Size + 511) / 512
	return 0
}

func (f *probeFile) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	return &probeHandle{}, 0, 0
}

type probeHandle struct{}

var _ fs.FileReader = (*probeHandle)(nil)

func (h *probeHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off >= int64(len(smokePayload)) {
		return fuse.ReadResultData(nil), 0
	}
	end := off + int64(len(dest))
	if end > int64(len(smokePayload)) {
		end = int64(len(smokePayload))
	}
	return fuse.ReadResultData([]byte(smokePayload[off:end])), 0
}

func skipOrFailFUSE(t *testing.T, format string, args ...any) {
	t.Helper()
	if os.Getenv("OMAGDRIVE_REQUIRE_FUSE") == "1" {
		t.Fatalf("OMAGDRIVE_REQUIRE_FUSE=1: "+format, args...)
	}
	t.Skipf("live FUSE unavailable (set OMAGDRIVE_REQUIRE_FUSE=1 to fail): "+format, args...)
}

func TestFUSEMountSmoke(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFailFUSE(t, "/dev/fuse unavailable: %v", err)
	}
	if _, err := exec.LookPath("fusermount3"); err != nil {
		skipOrFailFUSE(t, "fusermount3 not on PATH: %v", err)
	}

	mnt := t.TempDir()
	entryTimeout := time.Second
	attrTimeout := time.Second
	server, err := fs.Mount(mnt, &probeRoot{}, &fs.Options{
		EntryTimeout: &entryTimeout,
		AttrTimeout:  &attrTimeout,
		MountOptions: fuse.MountOptions{
			Name:   "omagdrive",
			FsName: "omagdrive",
		},
	})
	if err != nil {
		skipOrFailFUSE(t, "fs.Mount failed: %v", err)
	}
	t.Cleanup(func() {
		if err := server.Unmount(); err != nil {
			_ = exec.Command("fusermount3", "-uz", mnt).Run()
		}
	})

	readDone := make(chan struct{})
	var got []byte
	var readErr error
	go func() {
		defer close(readDone)
		got, readErr = os.ReadFile(filepath.Join(mnt, "hello.txt"))
	}()

	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		_ = exec.Command("fusermount3", "-uz", mnt).Run()
		select {
		case <-readDone:
		case <-time.After(2 * time.Second):
		}
		t.Fatal("timed out reading from live FUSE mount")
	}
	if readErr != nil {
		t.Fatalf("read hello.txt: %v", readErr)
	}
	if string(got) != smokePayload {
		t.Fatalf("hello.txt = %q, want %q", string(got), smokePayload)
	}

	mountinfo, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatalf("read /proc/self/mountinfo: %v", err)
	}
	wantMountPoint := strings.ReplaceAll(mnt, " ", `\040`)
	foundMount := false
	for _, line := range strings.Split(string(mountinfo), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 5 && fields[4] == wantMountPoint && strings.Contains(line, " - fuse.omagdrive omagdrive ") {
			foundMount = true
			break
		}
	}
	if !foundMount {
		t.Fatalf("expected fuse.omagdrive entry mounted at %q in /proc/self/mountinfo", mnt)
	}
}
