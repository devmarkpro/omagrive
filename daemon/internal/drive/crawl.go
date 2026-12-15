package drive

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

// CrawlClient abstracts the Drive read operations needed for initial My Drive indexing.
type CrawlClient interface {
	GetStartPageToken(ctx context.Context) (string, error)
	GetRootID(ctx context.Context) (string, error)
	ListMyDrivePage(ctx context.Context, pageToken string) (*FileListPage, error)
}

// SubtreeListClient lists active direct children under a Drive folder for
// subtree recovery without importing syncer internals.
type SubtreeListClient interface {
	ListFolderChildrenPage(ctx context.Context, folderDriveID, pageToken string) (*FileListPage, error)
}

// CrawlResult summarizes the outcome of InitialCrawl.
type CrawlResult struct {
	RootDriveID      string
	StartPageToken   string
	TotalListed      int
	Inserted         int
	DiscardedOrphans int
	CheckpointErr    error
}

// InitialCrawl captures the starting change token and root folder ID first,
// stages all paginated non-trashed Drive items, builds the topological My Drive
// subgraph in memory, and commits the crawl + start_page_token atomically in one
// SQLite transaction without downloading any file bytes (INV-DATA-01).
func InitialCrawl(ctx context.Context, cl CrawlClient, st *store.Store) (CrawlResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cl == nil {
		return CrawlResult{}, errors.New("InitialCrawl requires non-nil CrawlClient")
	}
	if st == nil {
		return CrawlResult{}, errors.New("InitialCrawl requires non-nil Store")
	}

	// Step 1: Acquire startPageToken BEFORE listing files so concurrent edits are
	// never missed between initial listing and future incremental changes.list sync.
	startToken, err := cl.GetStartPageToken(ctx)
	if err != nil {
		return CrawlResult{}, fmt.Errorf("initial crawl start page token: %w", err)
	}
	if strings.TrimSpace(startToken) == "" {
		return CrawlResult{}, errors.New("initial crawl received empty start page token")
	}

	// Step 2: Fetch opaque My Drive root ID without mutating SQLite yet so an
	// aborted crawl leaves no partial root binding or nodes behind.
	rootID, err := cl.GetRootID(ctx)
	if err != nil {
		return CrawlResult{}, fmt.Errorf("initial crawl root id: %w", err)
	}
	if strings.TrimSpace(rootID) == "" {
		return CrawlResult{}, errors.New("initial crawl received empty root id")
	}

	// Step 3: Stage paginated files.list results in memory. Pages may return
	// children before parents and include Shared-with-me items or descendants
	// inside trashed folders whose own trashed flag remains false.
	byID := make(map[string]RemoteFile)
	children := make(map[string][]RemoteFile)
	seenPageTokens := make(map[string]struct{})
	pageToken := ""

	for {
		page, listErr := cl.ListMyDrivePage(ctx, pageToken)
		if listErr != nil {
			return CrawlResult{}, fmt.Errorf("initial crawl list page: %w", listErr)
		}
		if page != nil {
			for _, f := range page.Files {
				if f.ID == "" || f.ID == rootID || f.Trashed {
					continue
				}
				if _, dup := byID[f.ID]; dup {
					continue
				}
				byID[f.ID] = f
				for _, pid := range f.Parents {
					if pid != "" {
						children[pid] = append(children[pid], f)
					}
				}
			}
			if page.NextPageToken == "" {
				break
			}
			if _, seen := seenPageTokens[page.NextPageToken]; seen {
				return CrawlResult{}, fmt.Errorf("initial crawl encountered duplicate nextPageToken %q", page.NextPageToken)
			}
			seenPageTokens[page.NextPageToken] = struct{}{}
			pageToken = page.NextPageToken
		} else {
			break
		}
	}

	// Step 4: Topological BFS starting from My Drive root purely in memory.
	queue := []string{rootID}
	visited := make(map[string]struct{}, len(byID))
	entries := make([]store.CrawlEntry, 0, len(byID))

	for len(queue) > 0 {
		parentDriveID := queue[0]
		queue = queue[1:]

		kids := children[parentDriveID]
		if len(kids) == 0 {
			continue
		}
		sort.Slice(kids, func(i, j int) bool {
			if kids[i].Name != kids[j].Name {
				return kids[i].Name < kids[j].Name
			}
			return kids[i].ID < kids[j].ID
		})

		for _, f := range kids {
			if _, seen := visited[f.ID]; seen {
				continue
			}
			visited[f.ID] = struct{}{}

			node, convErr := remoteFileToStoreNode(f, store.RootNodeID)
			if convErr != nil {
				return CrawlResult{}, fmt.Errorf("initial crawl convert %q: %w", f.ID, convErr)
			}
			entries = append(entries, store.CrawlEntry{
				ParentDriveID: parentDriveID,
				Node:          node,
			})

			// Only traverse true Drive folders; shortcuts (including folder
			// shortcuts) become .glink stubs and never enter the directory BFS queue.
			if node.IsDir {
				queue = append(queue, f.ID)
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return CrawlResult{}, err
	}

	// Step 5: Atomically commit root binding, stale-clean reconciliation,
	// topological upserts, and start_page_token in one SQLite transaction.
	applyRes, err := st.ApplyInitialCrawl(ctx, rootID, startToken, entries)
	if err != nil {
		return CrawlResult{}, fmt.Errorf("initial crawl commit: %w", err)
	}

	return CrawlResult{
		RootDriveID:      rootID,
		StartPageToken:   startToken,
		TotalListed:      len(byID),
		Inserted:         applyRes.Applied,
		DiscardedOrphans: len(byID) - applyRes.Applied,
		CheckpointErr:    applyRes.CheckpointErr,
	}, nil
}

// CrawlSubtreeEntries performs a cycle-protected BFS listing of all active
// non-trashed descendants under rootFolderDriveID without downloading file bytes.
func CrawlSubtreeEntries(ctx context.Context, cl SubtreeListClient, rootFolderDriveID string) ([]store.CrawlEntry, error) {
	if ctx == nil {
		return nil, errors.New("CrawlSubtreeEntries: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cl == nil {
		return nil, errors.New("CrawlSubtreeEntries requires non-nil SubtreeListClient")
	}
	rootID := strings.TrimSpace(rootFolderDriveID)
	if rootID == "" {
		return nil, errors.New("CrawlSubtreeEntries requires non-empty rootFolderDriveID")
	}

	queue := []string{rootID}
	queuedFolders := map[string]struct{}{rootID: {}}
	seenItems := make(map[string]struct{})
	var entries []store.CrawlEntry

	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		parentDriveID := queue[0]
		queue = queue[1:]

		seenTokens := make(map[string]struct{})
		pageToken := ""
		var kids []RemoteFile
		for {
			page, err := cl.ListFolderChildrenPage(ctx, parentDriveID, pageToken)
			if err != nil {
				return nil, fmt.Errorf("crawl subtree %q: %w", parentDriveID, err)
			}
			if page == nil {
				break
			}
			for _, f := range page.Files {
				if f.ID == "" || f.ID == rootID || f.Trashed {
					continue
				}
				kids = append(kids, f)
			}
			if page.NextPageToken == "" {
				break
			}
			if _, seen := seenTokens[page.NextPageToken]; seen {
				return nil, fmt.Errorf("crawl subtree %q encountered duplicate nextPageToken %q", parentDriveID, page.NextPageToken)
			}
			seenTokens[page.NextPageToken] = struct{}{}
			pageToken = page.NextPageToken
		}

		sort.Slice(kids, func(i, j int) bool {
			if kids[i].Name != kids[j].Name {
				return kids[i].Name < kids[j].Name
			}
			return kids[i].ID < kids[j].ID
		})
		for _, f := range kids {
			if _, dup := seenItems[f.ID]; dup {
				continue
			}
			seenItems[f.ID] = struct{}{}
			node, convErr := RemoteFileToStoreNode(f, store.RootNodeID)
			if convErr != nil {
				return nil, fmt.Errorf("crawl subtree convert %q: %w", f.ID, convErr)
			}
			entries = append(entries, store.CrawlEntry{
				ParentDriveID: parentDriveID,
				Node:          node,
			})
			if node.IsDir {
				if _, seenDir := queuedFolders[f.ID]; !seenDir {
					queuedFolders[f.ID] = struct{}{}
					queue = append(queue, f.ID)
				}
			}
		}
	}
	return entries, nil
}

// RemoteFileToStoreNode converts normalized Drive metadata into an unparented store.Node
// with deterministic stub byte sizes computed for Workspace files and shortcuts.
func RemoteFileToStoreNode(f RemoteFile, parentNodeID int64) (store.Node, error) {
	return remoteFileToStoreNode(f, parentNodeID)
}

func remoteFileToStoreNode(f RemoteFile, parentNodeID int64) (store.Node, error) {
	driveID := f.ID
	pid := parentNodeID

	n := store.Node{
		ParentID:         &pid,
		DriveID:          &driveID,
		DriveName:        f.Name,
		MimeType:         f.MimeType,
		MTime:            f.ModifiedTimeUnixNano,
		CanEdit:          f.CanEdit,
		CanDownload:      f.CanDownload,
		CanTrash:         f.CanTrash,
		BaseRevisionID:   f.HeadRevisionID,
		BaseMD5:          f.MD5Checksum,
		RemoteRevisionID: f.HeadRevisionID,
		RemoteMD5:        f.MD5Checksum,
		WebViewLink:      f.WebViewLink,
		ShortcutTargetID: f.ShortcutTargetID,
	}

	if f.MimeType == MimeTypeFolder {
		n.IsDir = true
		n.Size = 0
		return n, nil
	}

	if _, isStub := StubExtension(f.MimeType); isStub {
		stubBytes, resolvedURL, err := BuildStub(f)
		if err != nil {
			return store.Node{}, err
		}
		n.IsDir = false
		n.IsWorkspaceStub = true
		n.Size = int64(len(stubBytes))
		n.WebViewLink = resolvedURL
		return n, nil
	}

	if f.Size > 0 {
		n.Size = f.Size
	}
	return n, nil
}
