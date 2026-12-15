package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	appDirName         = "omagdrive"
	configFileName     = "config.json"
	credsFileName      = "credentials.json"
	tokenFileName      = "token.json"
	socketFileName     = "daemon.sock"
	indexDBFileName    = "index.db"
	blobsDirName       = "blobs"
	trashDirName       = "trash"
	defaultMountFolder = "GoogleDrive"
	maxAccountIDBytes  = 255
)

var ErrInvalidAccountID = errors.New("invalid account id")

// Paths holds resolved filesystem directories for OmaGDrive configuration,
// secret OAuth state, per-account local data, runtime IPC, and mount point.
type Paths struct {
	ConfigDir  string
	StateDir   string
	DataDir    string
	RuntimeDir string
	MountDir   string
}

// ResolvePaths resolves directory locations from OMAGDRIVE_* environment
// overrides, falling back to XDG Base Directory paths and ~/GoogleDrive.
func ResolvePaths() (Paths, error) {
	var home string
	var homeErr error
	homeResolved := false
	getHome := func() (string, error) {
		if !homeResolved {
			home, homeErr = os.UserHomeDir()
			homeResolved = true
		}
		return home, homeErr
	}

	resolveXDGDir := func(overrideEnv, xdgEnv string, fallbackRel ...string) (string, error) {
		if v := strings.TrimSpace(os.Getenv(overrideEnv)); v != "" {
			abs, err := filepath.Abs(v)
			if err != nil {
				return "", fmt.Errorf("resolve %s: %w", overrideEnv, err)
			}
			return abs, nil
		}
		if xdg := strings.TrimSpace(os.Getenv(xdgEnv)); xdg != "" && filepath.IsAbs(xdg) {
			return filepath.Join(filepath.Clean(xdg), appDirName), nil
		}
		h, err := getHome()
		if err != nil {
			return "", fmt.Errorf("resolve home for %s: %w", overrideEnv, err)
		}
		parts := append([]string{h}, fallbackRel...)
		parts = append(parts, appDirName)
		return filepath.Join(parts...), nil
	}

	configDir, err := resolveXDGDir("OMAGDRIVE_CONFIG_DIR", "XDG_CONFIG_HOME", ".config")
	if err != nil {
		return Paths{}, err
	}
	stateDir, err := resolveXDGDir("OMAGDRIVE_STATE_DIR", "XDG_STATE_HOME", ".local", "state")
	if err != nil {
		return Paths{}, err
	}
	dataDir, err := resolveXDGDir("OMAGDRIVE_DATA_DIR", "XDG_DATA_HOME", ".local", "share")
	if err != nil {
		return Paths{}, err
	}

	var runtimeDir string
	if v := strings.TrimSpace(os.Getenv("OMAGDRIVE_RUNTIME_DIR")); v != "" {
		abs, absErr := filepath.Abs(v)
		if absErr != nil {
			return Paths{}, fmt.Errorf("resolve OMAGDRIVE_RUNTIME_DIR: %w", absErr)
		}
		runtimeDir = abs
	} else if xdgRuntime := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); xdgRuntime != "" && filepath.IsAbs(xdgRuntime) {
		runtimeDir = filepath.Join(filepath.Clean(xdgRuntime), appDirName)
	} else {
		runtimeDir = filepath.Join(os.TempDir(), appDirName+"-"+strconv.Itoa(os.Geteuid()))
	}

	var mountDir string
	if v := strings.TrimSpace(os.Getenv("OMAGDRIVE_MOUNT")); v != "" {
		abs, absErr := filepath.Abs(v)
		if absErr != nil {
			return Paths{}, fmt.Errorf("resolve OMAGDRIVE_MOUNT: %w", absErr)
		}
		mountDir = abs
	} else {
		h, hErr := getHome()
		if hErr != nil {
			return Paths{}, fmt.Errorf("resolve home for OMAGDRIVE_MOUNT: %w", hErr)
		}
		mountDir = filepath.Join(h, defaultMountFolder)
	}

	return Paths{
		ConfigDir:  configDir,
		StateDir:   stateDir,
		DataDir:    dataDir,
		RuntimeDir: runtimeDir,
		MountDir:   mountDir,
	}, nil
}

// ValidateAccountID ensures accountID is safe for use as a single path segment
// under DataDir (ASCII [A-Za-z0-9._@-], non-empty, not "." or "..").
func ValidateAccountID(accountID string) error {
	if accountID == "" || accountID == "." || accountID == ".." || len(accountID) > maxAccountIDBytes {
		return fmt.Errorf("%w: invalid length or dot segment", ErrInvalidAccountID)
	}
	for i := 0; i < len(accountID); i++ {
		c := accountID[i]
		isValid := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '@' || c == '-'
		if !isValid {
			return fmt.Errorf("%w: disallowed byte 0x%02x", ErrInvalidAccountID, c)
		}
	}
	return nil
}

// ConfigFilePath returns the non-secret config JSON path.
func (p Paths) ConfigFilePath() string {
	return filepath.Join(p.ConfigDir, configFileName)
}

// CredentialsFilePath returns the secret OAuth client credentials path.
func (p Paths) CredentialsFilePath() string {
	return filepath.Join(p.StateDir, credsFileName)
}

// TokenFilePath returns the secret OAuth token path.
func (p Paths) TokenFilePath() string {
	return filepath.Join(p.StateDir, tokenFileName)
}

// SocketPath returns the daemon UNIX domain socket path.
func (p Paths) SocketPath() string {
	return filepath.Join(p.RuntimeDir, socketFileName)
}

// AccountDataDir returns <DataDir>/<accountID> after strictly validating accountID.
func (p Paths) AccountDataDir(accountID string) (string, error) {
	if err := ValidateAccountID(accountID); err != nil {
		return "", err
	}
	if strings.TrimSpace(p.DataDir) == "" {
		return "", errors.New("data directory is empty")
	}
	return filepath.Join(p.DataDir, accountID), nil
}

// IndexDBPath returns <DataDir>/<accountID>/index.db.
func (p Paths) IndexDBPath(accountID string) (string, error) {
	dir, err := p.AccountDataDir(accountID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, indexDBFileName), nil
}

// BlobsDir returns <DataDir>/<accountID>/blobs.
func (p Paths) BlobsDir(accountID string) (string, error) {
	dir, err := p.AccountDataDir(accountID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, blobsDirName), nil
}

// TrashDir returns <DataDir>/<accountID>/trash.
func (p Paths) TrashDir(accountID string) (string, error) {
	dir, err := p.AccountDataDir(accountID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, trashDirName), nil
}
