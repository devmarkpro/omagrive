//go:build fuse && drive

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	omafs "github.com/devmarkpro/omagrive/daemon/internal/fs"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

func TestDriveReadOnlySmoke(t *testing.T) {
	rootFolderID := strings.TrimSpace(os.Getenv("OMAGDRIVE_TEST_ROOT_FOLDER_ID"))
	testStateDir := strings.TrimSpace(os.Getenv("OMAGDRIVE_TEST_STATE_DIR"))
	if rootFolderID == "" || testStateDir == "" {
		t.Skip("set OMAGDRIVE_TEST_ROOT_FOLDER_ID and isolated OMAGDRIVE_TEST_STATE_DIR to run real-Drive smoke test")
	}

	homeDir, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}
	realStateDir := filepath.Clean(filepath.Join(homeDir, ".local", "state", "omagdrive"))
	absTestState, err := filepath.Abs(testStateDir)
	if err != nil {
		t.Fatalf("Abs(OMAGDRIVE_TEST_STATE_DIR): %v", err)
	}
	if absTestState == realStateDir {
		t.Fatalf("OMAGDRIVE_TEST_STATE_DIR must not point at real state directory %q", realStateDir)
	}
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Fatalf("/dev/fuse required for drive smoke test: %v", err)
	}
	if _, err := omafs.FindFusermount3(); err != nil {
		t.Fatalf("fusermount3 required for drive smoke test: %v", err)
	}

	base := t.TempDir()
	t.Setenv("OMAGDRIVE_STATE_DIR", absTestState)
	t.Setenv("OMAGDRIVE_CONFIG_DIR", filepath.Join(base, "config"))
	t.Setenv("OMAGDRIVE_DATA_DIR", filepath.Join(base, "data"))
	t.Setenv("OMAGDRIVE_RUNTIME_DIR", filepath.Join(base, "runtime"))
	t.Setenv("OMAGDRIVE_MOUNT", filepath.Join(base, "mount"))

	paths, err := config.ResolvePaths()
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	mgr := config.NewManager(paths)
	tok, err := mgr.LoadToken()
	if err != nil || strings.TrimSpace(tok.AccountID) == "" {
		t.Fatalf("isolated OMAGDRIVE_TEST_STATE_DIR missing valid token.json with account_id: err=%v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
	defer cancel()

	mountedCh := make(chan string, 1)
	type crawlOutcome struct {
		res drive.CrawlResult
		err error
	}
	crawlCh := make(chan crawlOutcome, 1)

	hooks := &daemonHooks{
		onMounted:          func(mnt string) { mountedCh <- mnt },
		onInitialCrawlDone: func(res drive.CrawlResult, err error) { crawlCh <- crawlOutcome{res: res, err: err} },
	}

	var stdout, stderr bytes.Buffer
	exitCh := make(chan int, 1)
	go func() {
		exitCh <- run(ctx, nil, &stdout, &stderr, hooks)
	}()

	select {
	case <-mountedCh:
	case code := <-exitCh:
		t.Fatalf("daemon exited early (%d): %s", code, stderr.String())
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatal("timed out waiting for FUSE mount")
	}

	select {
	case out := <-crawlCh:
		if out.err != nil {
			cancel()
			t.Fatalf("InitialCrawl failed: %v", out.err)
		}
		t.Logf("InitialCrawl inserted %d items (discarded %d)", out.res.Inserted, out.res.DiscardedOrphans)
	case <-time.After(90 * time.Second):
		cancel()
		t.Fatal("timed out waiting for InitialCrawl")
	}

	targetDir, err := resolveMountFolderPath(ctx, paths, tok.AccountID, rootFolderID)
	if err != nil {
		cancel()
		t.Fatalf("resolveMountFolderPath(%q): %v", rootFolderID, err)
	}

	entries, err := os.ReadDir(targetDir)
	if err != nil {
		cancel()
		t.Fatalf("ReadDir(%q): %v", targetDir, err)
	}
	t.Logf("Listed %d entries under %q", len(entries), targetDir)

	var readRegular, readStub bool
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		fullPath := filepath.Join(targetDir, de.Name())
		switch filepath.Ext(de.Name()) {
		case ".gdoc", ".gsheet", ".gslides", ".glink":
			if !readStub {
				data, rErr := os.ReadFile(fullPath)
				if rErr != nil || len(data) == 0 {
					cancel()
					t.Fatalf("ReadFile stub %s: (%d bytes, %v)", de.Name(), len(data), rErr)
				}
				readStub = true
			}
		default:
			if !readRegular {
				fh, oErr := os.Open(fullPath)
				if oErr != nil {
					cancel()
					t.Fatalf("Open %s: %v", de.Name(), oErr)
				}
				var buf [4096]byte
				_, rErr := fh.Read(buf[:])
				_ = fh.Close()
				if rErr != nil && !errors.Is(rErr, io.EOF) {
					cancel()
					t.Fatalf("Read %s: %v", de.Name(), rErr)
				}
				readRegular = true
			}
		}
		if readRegular && readStub {
			break
		}
	}

	cancel()
	if code := <-exitCh; code != 0 {
		t.Fatalf("daemon exit code = %d, stderr=%s", code, stderr.String())
	}
	if mounted, mErr := omafs.IsOmaGDriveMount(paths.MountDir); mErr != nil || mounted {
		t.Fatalf("mount remained active after smoke test: (%v, %v)", mounted, mErr)
	}
}

func resolveMountFolderPath(ctx context.Context, paths config.Paths, accountID, driveFolderID string) (string, error) {
	if driveFolderID == "root" {
		return paths.MountDir, nil
	}
	dbPath, err := paths.IndexDBPath(accountID)
	if err != nil {
		return "", err
	}
	st, err := store.Open(dbPath)
	if err != nil {
		return "", err
	}
	defer func() { _ = st.Close() }()

	node, err := st.GetByDriveID(ctx, driveFolderID)
	if err != nil {
		return "", err
	}
	var segments []string
	cur := node
	for cur.NodeID != store.RootNodeID {
		segments = append(segments, cur.LocalName)
		if cur.ParentID == nil {
			break
		}
		cur, err = st.GetNode(ctx, *cur.ParentID)
		if err != nil {
			return "", err
		}
	}
	for i, j := 0, len(segments)-1; i < j; i, j = i+1, j-1 {
		segments[i], segments[j] = segments[j], segments[i]
	}
	parts := append([]string{paths.MountDir}, segments...)
	return filepath.Join(parts...), nil
}
