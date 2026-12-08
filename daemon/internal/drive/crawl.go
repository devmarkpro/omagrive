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

// CrawlResult summarizes the outcome of InitialCrawl.
type CrawlResult struct {
	RootDriveID      string
	StartPageToken   string
	TotalListed      int
	Inserted         int
	DiscardedOrphans int
}

// InitialCrawl captures the starting change token and root folder ID first,
// stages all paginated non-trashed Drive items, inserts only the subgraph
// reachable from My Drive root in topological BFS order, and commits the
// start_page_token without downloading any file bytes (INV-DATA-01).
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

	// Step 2: Fetch opaque My Drive root ID and bind node_id=1 + sync_state.
	rootID, err := cl.GetRootID(ctx)
	if err != nil {
		return CrawlResult{}, fmt.Errorf("initial crawl root id: %w", err)
	}
	if err := st.SetRootDriveID(ctx, rootID); err != nil {
		return CrawlResult{}, fmt.Errorf("initial crawl bind root id: %w", err)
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

	// Step 4: Topological BFS starting from My Drive root (store.RootNodeID = 1).
	type queueItem struct {
		driveID string
		nodeID  int64
	}
	queue := []queueItem{{driveID: rootID, nodeID: store.RootNodeID}}
	visited := make(map[string]struct{}, len(byID))
	inserted := 0

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		kids := children[cur.driveID]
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

			node, convErr := remoteFileToStoreNode(f, cur.nodeID)
			if convErr != nil {
				return CrawlResult{}, fmt.Errorf("initial crawl convert %q: %w", f.ID, convErr)
			}
			upserted, upErr := st.UpsertNode(ctx, node)
			if upErr != nil {
				return CrawlResult{}, fmt.Errorf("initial crawl upsert %q: %w", f.ID, upErr)
			}
			inserted++

			// Only traverse true Drive folders; shortcuts (including folder
			// shortcuts) become .glink stubs and never enter the directory BFS queue.
			if upserted.IsDir {
				queue = append(queue, queueItem{driveID: f.ID, nodeID: upserted.NodeID})
			}
		}
	}

	// Step 5: Persist start_page_token once the initial My Drive tree is indexed.
	if _, err := st.UpdateSyncState(ctx, func(ss *store.SyncState) error {
		ss.RootDriveID = rootID
		ss.StartPageToken = startToken
		return nil
	}); err != nil {
		return CrawlResult{}, fmt.Errorf("initial crawl persist start page token: %w", err)
	}

	return CrawlResult{
		RootDriveID:      rootID,
		StartPageToken:   startToken,
		TotalListed:      len(byID),
		Inserted:         inserted,
		DiscardedOrphans: len(byID) - inserted,
	}, nil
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
