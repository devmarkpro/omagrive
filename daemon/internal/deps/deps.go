// Package deps pins core daemon dependencies in go.mod and daemon/vendor
// during the M0 scaffold before M1 production packages import them directly.
package deps

import (
	_ "github.com/hanwen/go-fuse/v2/fs"
	_ "golang.org/x/oauth2"
	_ "golang.org/x/time/rate"
	_ "google.golang.org/api/drive/v3"
	_ "modernc.org/sqlite"
)
