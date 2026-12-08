package drive

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

const (
	// MimeTypeFolder is the Google Drive folder MIME type.
	MimeTypeFolder = "application/vnd.google-apps.folder"
	// MimeTypeDocument is the Google Docs MIME type (.gdoc).
	MimeTypeDocument = "application/vnd.google-apps.document"
	// MimeTypeSpreadsheet is the Google Sheets MIME type (.gsheet).
	MimeTypeSpreadsheet = "application/vnd.google-apps.spreadsheet"
	// MimeTypePresentation is the Google Slides MIME type (.gslides).
	MimeTypePresentation = "application/vnd.google-apps.presentation"
	// MimeTypeShortcut is the Google Drive shortcut MIME type (.glink).
	MimeTypeShortcut = "application/vnd.google-apps.shortcut"
	// MimeTypeAppsPrefix identifies Google Workspace native MIME types.
	MimeTypeAppsPrefix = "application/vnd.google-apps."
)

// StubDocument is the deterministic JSON payload exposed inside read-only
// Google Workspace and Drive shortcut stub files (.gdoc/.gsheet/.gslides/.glink).
// Mutable item names are intentionally omitted so renames never alter nodes.size.
type StubDocument struct {
	URL      string `json:"url"`
	DocID    string `json:"doc_id"`
	MimeType string `json:"mime_type"`
}

// StubExtension maps a Google Drive MIME type to its local stub extension.
// Folders return ("", false) because they map to real directories, whereas
// shortcuts (including folder shortcuts) and other Google Workspace types map to ".glink".
func StubExtension(mimeType string) (ext string, isStub bool) {
	switch mimeType {
	case MimeTypeFolder:
		return "", false
	case MimeTypeDocument:
		return ".gdoc", true
	case MimeTypeSpreadsheet:
		return ".gsheet", true
	case MimeTypePresentation:
		return ".gslides", true
	case MimeTypeShortcut:
		return ".glink", true
	default:
		if strings.HasPrefix(mimeType, MimeTypeAppsPrefix) {
			return ".glink", true
		}
		return "", false
	}
}

// ResolveStubURL returns rawWebViewLink if it is a strictly valid https:// URL,
// or falls back to the canonical https://drive.google.com/open?id=<docID> URL
// (appending &resourcekey=<resourceKey> when non-empty).
func ResolveStubURL(docID, resourceKey, rawWebViewLink string) (string, error) {
	cleanID := strings.TrimSpace(docID)
	if cleanID == "" {
		return "", errors.New("stub document requires non-empty doc_id")
	}
	if u, ok := parseStrictHTTPSLink(rawWebViewLink); ok {
		return u.String(), nil
	}
	fallback := "https://drive.google.com/open?id=" + url.QueryEscape(cleanID)
	if cleanKey := strings.TrimSpace(resourceKey); cleanKey != "" {
		fallback += "&resourcekey=" + url.QueryEscape(cleanKey)
	}
	return fallback, nil
}

// BuildStub builds the deterministic JSON stub payload (ending with '\n') and
// resolved HTTPS target URL for a Google Workspace item or Drive shortcut.
func BuildStub(f RemoteFile) (stubBytes []byte, resolvedURL string, err error) {
	docID := strings.TrimSpace(f.ID)
	var resourceKey string
	if f.MimeType == MimeTypeShortcut {
		if target := strings.TrimSpace(f.ShortcutTargetID); target != "" {
			docID = target
		}
		resourceKey = f.ShortcutTargetResourceKey
	}
	if docID == "" {
		return nil, "", errors.New("cannot build stub for file with empty ID")
	}
	resolvedURL, err = ResolveStubURL(docID, resourceKey, f.WebViewLink)
	if err != nil {
		return nil, "", err
	}

	doc := StubDocument{
		URL:      resolvedURL,
		DocID:    docID,
		MimeType: f.MimeType,
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, "", fmt.Errorf("encode stub json: %w", err)
	}
	return buf.Bytes(), resolvedURL, nil
}

// MarshalStub encodes a RemoteFile's deterministic JSON stub payload ending with '\n'.
func MarshalStub(f RemoteFile) ([]byte, error) {
	data, _, err := BuildStub(f)
	return data, err
}

// MarshalStubFromNode deterministically reconstructs the stub JSON bytes from
// persisted SQLite metadata so offline reads match nodes.size byte-for-byte.
func MarshalStubFromNode(n store.Node) ([]byte, error) {
	if !n.IsWorkspaceStub {
		return nil, errors.New("MarshalStubFromNode requires a workspace stub node")
	}
	var driveID string
	if n.DriveID != nil {
		driveID = *n.DriveID
	}
	return MarshalStub(RemoteFile{
		ID:               driveID,
		MimeType:         n.MimeType,
		WebViewLink:      n.WebViewLink,
		ShortcutTargetID: n.ShortcutTargetID,
	})
}

func parseStrictHTTPSLink(raw string) (*url.URL, bool) {
	if raw == "" {
		return nil, false
	}
	for _, r := range raw {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r) {
			return nil, false
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, false
	}
	if u.Scheme != "https" || u.Host == "" || u.Hostname() == "" || u.User != nil {
		return nil, false
	}
	return u, true
}
