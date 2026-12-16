package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestIsIgnoredEditorTempNameAndQueueSkip(t *testing.T) {
	ignored := []string{
		"4913",
		"foo.txt~",
		"~",
		".foo.txt.swp",
		"file.swp",
		"file.swx",
		".file.swpx",
		".~lock.report.docx#",
		".goutputstream-ABC123",
		"lu9981abc.tmp",
	}
	for _, name := range ignored {
		if !IsIgnoredEditorTempName(name) {
			t.Fatalf("IsIgnoredEditorTempName(%q) = false, want true", name)
		}
	}

	notIgnored := []string{
		"",
		"normal.txt",
		"report.docx.Xy12Za", // QSaveFile temp must still close/rename normally
		".Trash-1000",
		".~lock.report.docx",
		"lu1234.txt",
		"49130",
	}
	for _, name := range notIgnored {
		if IsIgnoredEditorTempName(name) {
			t.Fatalf("IsIgnoredEditorTempName(%q) = true, want false", name)
		}
	}

	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	tmpNode, err := st.CreateLocalNode(ctx, RootNodeID, ".note.txt.swp", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, tmpNode.NodeID, 0); !errors.Is(err, ErrIgnoredTemp) {
		t.Fatalf("EnqueueOrCoalesceContentUpload(.note.txt.swp) err = %v, want ErrIgnoredTemp", err)
	}

	// ReconcileDirtyUploadQueue skips local-only ignored files while queuing normal dirty files.
	normalNode, err := st.CreateLocalNode(ctx, RootNodeID, "real.txt", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode real.txt: %v", err)
	}
	n, err := st.ReconcileDirtyUploadQueue(ctx)
	if err != nil {
		t.Fatalf("ReconcileDirtyUploadQueue: %v", err)
	}
	if n != 1 {
		t.Fatalf("ReconcileDirtyUploadQueue = %d, want 1", n)
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops) != 1 || ops[0].NodeID == nil || *ops[0].NodeID != normalNode.NodeID {
		t.Fatalf("ListPendingUploadOps = (%+v, %v), want single op for node %d", ops, err, normalNode.NodeID)
	}
}
