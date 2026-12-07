package store

import (
	"context"
	"errors"
	"testing"
)

func TestINV_STORE_02_DirectAndInheritedPins(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	folderA, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("drv-a"),
		DriveName:   "A",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert A: %v", err)
	}
	folderB, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(folderA.NodeID),
		DriveID:     strPtr("drv-b"),
		DriveName:   "B",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert B: %v", err)
	}
	file1, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(folderB.NodeID),
		DriveID:     strPtr("drv-f1"),
		DriveName:   "file1.bin",
		Size:        1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert file1: %v", err)
	}
	file2, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(folderA.NodeID),
		DriveID:     strPtr("drv-f2"),
		DriveName:   "file2.bin",
		Size:        2048,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert file2: %v", err)
	}
	stub, err := st.UpsertNode(ctx, Node{
		ParentID:        intPtr(folderA.NodeID),
		DriveID:         strPtr("drv-stub"),
		DriveName:       "Doc",
		MimeType:        "application/vnd.google-apps.document",
		IsWorkspaceStub: true,
		CanTrash:        true,
	})
	if err != nil {
		t.Fatalf("upsert stub: %v", err)
	}
	unpinnedFile, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("drv-u"),
		DriveName:   "unpinned.bin",
		Size:        512,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert unpinnedFile: %v", err)
	}

	// Pin both A and A/B directly; descendants must NOT have direct_pin materialized.
	if err := st.SetDirectPin(ctx, folderA.NodeID, true); err != nil {
		t.Fatalf("SetDirectPin A: %v", err)
	}
	if err := st.SetDirectPin(ctx, folderB.NodeID, true); err != nil {
		t.Fatalf("SetDirectPin B: %v", err)
	}

	// Check direct vs inherited states.
	dA, iA, err := st.IsEffectivelyPinned(ctx, folderA.NodeID)
	if err != nil || !dA || iA {
		t.Fatalf("A pin = (%v, %v, %v), want (true, false, nil)", dA, iA, err)
	}
	dB, iB, err := st.IsEffectivelyPinned(ctx, folderB.NodeID)
	if err != nil || !dB || !iB {
		t.Fatalf("B pin = (%v, %v, %v), want (true, true, nil)", dB, iB, err)
	}
	dF1, iF1, err := st.IsEffectivelyPinned(ctx, file1.NodeID)
	if err != nil || dF1 || !iF1 {
		t.Fatalf("file1 pin = (%v, %v, %v), want (false, true, nil)", dF1, iF1, err)
	}
	dF2, iF2, err := st.IsEffectivelyPinned(ctx, file2.NodeID)
	if err != nil || dF2 || !iF2 {
		t.Fatalf("file2 pin = (%v, %v, %v), want (false, true, nil)", dF2, iF2, err)
	}
	dU, iU, err := st.IsEffectivelyPinned(ctx, unpinnedFile.NodeID)
	if err != nil || dU || iU {
		t.Fatalf("unpinnedFile pin = (%v, %v, %v), want (false, false, nil)", dU, iU, err)
	}
	_ = stub

	// ListDirectPins returns strictly A and B.
	directPins, err := st.ListDirectPins(ctx)
	if err != nil {
		t.Fatalf("ListDirectPins: %v", err)
	}
	if len(directPins) != 2 || directPins[0].NodeID != folderA.NodeID || directPins[1].NodeID != folderB.NodeID {
		t.Fatalf("ListDirectPins = %+v, want [A, B]", directPins)
	}

	// ListEffectivelyPinnedFiles returns file1 and file2 once each (no dirs, no stubs, no unpinned).
	effFiles, err := st.ListEffectivelyPinnedFiles(ctx)
	if err != nil {
		t.Fatalf("ListEffectivelyPinnedFiles: %v", err)
	}
	if len(effFiles) != 2 || effFiles[0].NodeID != file1.NodeID || effFiles[1].NodeID != file2.NodeID {
		t.Fatalf("ListEffectivelyPinnedFiles = %+v, want [file1, file2]", effFiles)
	}

	// Unpinning A keeps B directly pinned and file1 inherited-pinned, while file2 becomes unpinned.
	if err := st.SetDirectPin(ctx, folderA.NodeID, false); err != nil {
		t.Fatalf("unpin A: %v", err)
	}
	dB, iB, err = st.IsEffectivelyPinned(ctx, folderB.NodeID)
	if err != nil || !dB || iB {
		t.Fatalf("B after unpin A = (%v, %v, %v), want (true, false, nil)", dB, iB, err)
	}
	dF1, iF1, err = st.IsEffectivelyPinned(ctx, file1.NodeID)
	if err != nil || dF1 || !iF1 {
		t.Fatalf("file1 after unpin A = (%v, %v, %v), want (false, true, nil)", dF1, iF1, err)
	}
	dF2, iF2, err = st.IsEffectivelyPinned(ctx, file2.NodeID)
	if err != nil || dF2 || iF2 {
		t.Fatalf("file2 after unpin A = (%v, %v, %v), want (false, false, nil)", dF2, iF2, err)
	}

	if _, err := st.HasPinnedAncestor(ctx, 99999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("HasPinnedAncestor missing err = %v, want ErrNotFound", err)
	}
}

func TestINV_STORE_02_PinCycleGuardTerminates(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	cycA, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		LocalName: "cycA",
		IsDir:     true,
		CanEdit:   true,
	})
	if err != nil {
		t.Fatalf("insert cycA: %v", err)
	}
	cycB, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(cycA.NodeID),
		LocalName: "cycB",
		IsDir:     true,
		CanEdit:   true,
	})
	if err != nil {
		t.Fatalf("insert cycB: %v", err)
	}
	leaf, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(cycB.NodeID),
		LocalName: "leaf.txt",
		CanEdit:   true,
	})
	if err != nil {
		t.Fatalf("insert leaf: %v", err)
	}

	// Inject an artificial parent_id cycle (cycA -> cycB -> cycA).
	if _, err := st.Writer().ExecContext(
		ctx,
		`UPDATE nodes SET parent_id = ? WHERE node_id = ?`,
		cycB.NodeID, cycA.NodeID,
	); err != nil {
		t.Fatalf("inject cycle: %v", err)
	}

	has, err := st.HasPinnedAncestor(ctx, leaf.NodeID)
	if err != nil {
		t.Fatalf("HasPinnedAncestor on cycle: %v", err)
	}
	if has {
		t.Fatal("HasPinnedAncestor on unpinned cycle = true, want false")
	}

	if err := st.SetDirectPin(ctx, cycA.NodeID, true); err != nil {
		t.Fatalf("pin cycA: %v", err)
	}
	eff, err := st.ListEffectivelyPinnedFiles(ctx)
	if err != nil {
		t.Fatalf("ListEffectivelyPinnedFiles on cycle: %v", err)
	}
	if len(eff) != 1 || eff[0].NodeID != leaf.NodeID {
		t.Fatalf("ListEffectivelyPinnedFiles on cycle = %+v, want [leaf]", eff)
	}
}

func TestINV_STORE_02_TrashedAncestorAndPinRejection(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	grandparent, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("gp"),
		DriveName:   "Grandparent",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert grandparent: %v", err)
	}
	if err := st.SetDirectPin(ctx, grandparent.NodeID, true); err != nil {
		t.Fatalf("pin grandparent: %v", err)
	}

	trashedMid, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(grandparent.NodeID),
		DriveID:     strPtr("mid"),
		DriveName:   "Mid",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		Trashed:     true,
	})
	if err != nil {
		t.Fatalf("upsert trashedMid: %v", err)
	}
	childUnderTrashed, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(trashedMid.NodeID),
		DriveID:     strPtr("child-tr"),
		DriveName:   "child.bin",
		Size:        100,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert childUnderTrashed: %v", err)
	}

	// Trashed intermediate folder must cut off pin inheritance from pinned grandparent.
	has, err := st.HasPinnedAncestor(ctx, childUnderTrashed.NodeID)
	if err != nil {
		t.Fatalf("HasPinnedAncestor: %v", err)
	}
	if has {
		t.Fatal("HasPinnedAncestor = true across trashed intermediate ancestor, want false")
	}
	direct, inherited, err := st.IsEffectivelyPinned(ctx, childUnderTrashed.NodeID)
	if err != nil || direct || inherited {
		t.Fatalf("IsEffectivelyPinned = (%v, %v, %v), want (false, false, nil)", direct, inherited, err)
	}
	eff, err := st.ListEffectivelyPinnedFiles(ctx)
	if err != nil {
		t.Fatalf("ListEffectivelyPinnedFiles: %v", err)
	}
	if len(eff) != 0 {
		t.Fatalf("ListEffectivelyPinnedFiles = %+v, want empty across trashed folder", eff)
	}

	// Pinning a trashed node directly must be rejected.
	if err := st.SetDirectPin(ctx, trashedMid.NodeID, true); err == nil {
		t.Fatal("SetDirectPin unexpectedly succeeded on trashed node")
	}
}
