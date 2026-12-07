package store

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestINV_STORE_02_EscapePOSIXNameEdgeCases(t *testing.T) {
	cases := []struct {
		name      string
		driveName string
		ext       string
		wantExact string
	}{
		{name: "slash", driveName: "Q1/Summary", wantExact: "Q1" + string(divisionSlashRune) + "Summary"},
		{name: "only_slash", driveName: "/", wantExact: string(divisionSlashRune)},
		{name: "dot", driveName: ".", wantExact: oneDotLeader},
		{name: "dotdot", driveName: "..", wantExact: oneDotLeader + oneDotLeader},
		{name: "empty", driveName: "", wantExact: unnamedFallback},
		{name: "empty_stub", driveName: "", ext: ".gdoc", wantExact: unnamedFallback + ".gdoc"},
		{name: "dot_stub", driveName: ".", ext: ".gdoc", wantExact: oneDotLeader + ".gdoc"},
		{name: "dotdot_stub", driveName: "..", ext: ".gdoc", wantExact: oneDotLeader + oneDotLeader + ".gdoc"},
		{name: "nul_and_controls", driveName: "a\x00b\nc\x1b[31md\x7fe", wantExact: "a_b_c_[31md_e"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := EscapePOSIXName(tc.driveName, tc.ext)
			if tc.wantExact != "" && got != tc.wantExact {
				t.Fatalf("EscapePOSIXName(%q, %q) = %q, want %q", tc.driveName, tc.ext, got, tc.wantExact)
			}
			if !IsValidPOSIXName(got) {
				t.Fatalf("escaped name %q failed IsValidPOSIXName", got)
			}
		})
	}

	// Oversized ASCII name preserves extension and deterministic hash suffix <= 255 bytes.
	long1 := strings.Repeat("a", 300) + ".pdf"
	long2 := strings.Repeat("a", 299) + "b.pdf"
	esc1 := EscapePOSIXName(long1, "")
	esc2 := EscapePOSIXName(long2, "")
	if len(esc1) > MaxPOSIXNameBytes || !strings.HasSuffix(esc1, ".pdf") || !IsValidPOSIXName(esc1) {
		t.Fatalf("invalid truncated name esc1=%q (len=%d)", esc1, len(esc1))
	}
	if esc1 != EscapePOSIXName(long1, "") {
		t.Fatal("EscapePOSIXName is not deterministic")
	}
	if esc1 == esc2 {
		t.Fatalf("distinct >255-byte names collided: %q", esc1)
	}

	// Multi-byte UTF-8 > 255 bytes must truncate cleanly on rune boundaries with stub suffix intact.
	emojiName := strings.Repeat("😀", 80) // 320 UTF-8 bytes
	escEmoji := EscapePOSIXName(emojiName, ".gdoc")
	if len(escEmoji) > MaxPOSIXNameBytes {
		t.Fatalf("len(escEmoji) = %d > %d", len(escEmoji), MaxPOSIXNameBytes)
	}
	if !strings.HasSuffix(escEmoji, ".gdoc") {
		t.Fatalf("escEmoji missing .gdoc suffix: %q", escEmoji)
	}
	if !utf8.ValidString(escEmoji) || !IsValidPOSIXName(escEmoji) {
		t.Fatalf("escEmoji invalid UTF-8/POSIX: %q", escEmoji)
	}
}

func TestINV_STORE_02_StableDuplicateAllocation(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// 1. First-seen item keeps plain name; subsequent duplicates get (2), (3).
	d1, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("d1"),
		DriveName:   "Report.txt",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert d1: %v", err)
	}
	if d1.LocalName != "Report.txt" {
		t.Fatalf("d1.LocalName = %q, want Report.txt", d1.LocalName)
	}

	d2, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("d2"),
		DriveName:   "Report.txt",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert d2: %v", err)
	}
	if d2.LocalName != "Report (2).txt" {
		t.Fatalf("d2.LocalName = %q, want Report (2).txt", d2.LocalName)
	}

	d3, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("d3"),
		DriveName:   "Report.txt",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert d3: %v", err)
	}
	if d3.LocalName != "Report (3).txt" {
		t.Fatalf("d3.LocalName = %q, want Report (3).txt", d3.LocalName)
	}

	// Trash d2 and update d3's metadata; existing d1 and d3 MUST NOT swap local names.
	d2.Trashed = true
	if _, err := st.UpsertNode(ctx, d2); err != nil {
		t.Fatalf("trash d2: %v", err)
	}
	d3.Size = 999
	d3Updated, err := st.UpsertNode(ctx, d3)
	if err != nil {
		t.Fatalf("update d3: %v", err)
	}
	if d3Updated.LocalName != "Report (3).txt" {
		t.Fatalf("d3 local_name mutated to %q, want Report (3).txt", d3Updated.LocalName)
	}
	d1Check, err := st.GetNode(ctx, d1.NodeID)
	if err != nil || d1Check.LocalName != "Report.txt" {
		t.Fatalf("d1 local_name mutated to %+v (err=%v)", d1Check, err)
	}

	// Newcomer reuses the lowest unused gap ("Report (2).txt").
	d4, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("d4"),
		DriveName:   "Report.txt",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert d4: %v", err)
	}
	if d4.LocalName != "Report (2).txt" {
		t.Fatalf("d4.LocalName = %q, want Report (2).txt", d4.LocalName)
	}

	// Workspace stub collision with literal .gdoc file.
	docStub, err := st.UpsertNode(ctx, Node{
		ParentID:        intPtr(RootNodeID),
		DriveID:         strPtr("doc-1"),
		DriveName:       "Deck",
		MimeType:        "application/vnd.google-apps.document",
		IsWorkspaceStub: true,
		CanDownload:     false,
		CanTrash:        true,
	})
	if err != nil {
		t.Fatalf("upsert docStub: %v", err)
	}
	if docStub.LocalName != "Deck.gdoc" {
		t.Fatalf("docStub.LocalName = %q, want Deck.gdoc", docStub.LocalName)
	}
	literalGdoc, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("file-gdoc"),
		DriveName:   "Deck.gdoc",
		MimeType:    "application/octet-stream",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert literalGdoc: %v", err)
	}
	if literalGdoc.LocalName != "Deck (2).gdoc" {
		t.Fatalf("literalGdoc.LocalName = %q, want Deck (2).gdoc", literalGdoc.LocalName)
	}

	// 255-byte name duplicate allocation stays strictly <= 255 bytes and valid UTF-8.
	maxName := strings.Repeat("x", 251) + ".txt" // exactly 255 bytes
	m1, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("max-1"),
		DriveName:   maxName,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert m1: %v", err)
	}
	if len(m1.LocalName) != MaxPOSIXNameBytes {
		t.Fatalf("len(m1.LocalName) = %d, want %d", len(m1.LocalName), MaxPOSIXNameBytes)
	}
	m2, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("max-2"),
		DriveName:   maxName,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert m2: %v", err)
	}
	if len(m2.LocalName) > MaxPOSIXNameBytes || !strings.HasSuffix(m2.LocalName, " (2).txt") || !IsValidPOSIXName(m2.LocalName) {
		t.Fatalf("m2.LocalName = %q (len=%d) violates 255-byte collision bound", m2.LocalName, len(m2.LocalName))
	}

	// Dotfile duplicate preserves dot prefix instead of turning into " (2).hidden".
	dot1, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("dot-1"),
		DriveName:   ".env",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert dot1: %v", err)
	}
	dot2, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("dot-2"),
		DriveName:   ".env",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert dot2: %v", err)
	}
	if dot1.LocalName != ".env" || dot2.LocalName != ".env (2)" {
		t.Fatalf("dotfile duplicate names = (%q, %q), want (.env, .env (2))", dot1.LocalName, dot2.LocalName)
	}

	// Multi-byte UTF-8 collision at 255-byte boundary keeps valid UTF-8.
	utf8Base := strings.Repeat("é", 125) + ".txt" // 250 + 4 = 254 bytes
	u1, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("utf8-1"),
		DriveName:   utf8Base,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert u1: %v", err)
	}
	u2, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("utf8-2"),
		DriveName:   utf8Base,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert u2: %v", err)
	}
	if len(u1.LocalName) > MaxPOSIXNameBytes || len(u2.LocalName) > MaxPOSIXNameBytes || !utf8.ValidString(u2.LocalName) || !strings.HasSuffix(u2.LocalName, " (2).txt") {
		t.Fatalf("unexpected UTF-8 duplicate allocation: u1=%q (len=%d), u2=%q (len=%d)", u1.LocalName, len(u1.LocalName), u2.LocalName, len(u2.LocalName))
	}

	// Restoring a trashed duplicate re-allocates against current active siblings.
	d2.Trashed = false
	d2Restored, err := st.UpsertNode(ctx, d2)
	if err != nil {
		t.Fatalf("restore d2: %v", err)
	}
	if d2Restored.LocalName != "Report (4).txt" {
		t.Fatalf("restored d2.LocalName = %q, want Report (4).txt", d2Restored.LocalName)
	}
}

func TestINV_STORE_02_MimeChangePreservesLocalName(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	first, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("mime-1"),
		DriveName:   "data",
		MimeType:    "application/octet-stream",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert first: %v", err)
	}
	second, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("mime-2"),
		DriveName:   "data",
		MimeType:    "application/octet-stream",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert second: %v", err)
	}
	if first.LocalName != "data" || second.LocalName != "data (2)" {
		t.Fatalf("unexpected initial names: %q, %q", first.LocalName, second.LocalName)
	}

	// Trash first so "data" becomes free, then change MIME type of second;
	// regular MIME change must NOT swap second's existing local_name.
	first.Trashed = true
	if _, err := st.UpsertNode(ctx, first); err != nil {
		t.Fatalf("trash first: %v", err)
	}
	second.MimeType = "text/plain"
	updated, err := st.UpsertNode(ctx, second)
	if err != nil {
		t.Fatalf("update second MimeType: %v", err)
	}
	if updated.LocalName != "data (2)" {
		t.Fatalf("MIME change mutated local_name to %q, want data (2)", updated.LocalName)
	}
}
