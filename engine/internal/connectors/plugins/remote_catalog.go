package plugins

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors"
)

type RemoteCatalog struct {
	url    string
	signer ed25519.PublicKey
}

type RemoteRelease struct {
	PackageInfo
	URL string `json:"url"`
}

func NewRemoteCatalog(url, signer string) (*RemoteCatalog, error) {
	if url == "" && signer == "" {
		return nil, nil
	}
	if _, err := publicURL(url); err != nil {
		return nil, invalid("configure a public HTTPS catalog URL")
	}
	pub, err := base64.StdEncoding.DecodeString(signer)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return nil, invalid("configure the catalog's Base64 Ed25519 public key")
	}
	return &RemoteCatalog{url: url, signer: ed25519.PublicKey(pub)}, nil
}

func (c *RemoteCatalog) Source() string {
	sum := sha256.Sum256(append([]byte(c.url+"\n"), c.signer...))
	return hex.EncodeToString(sum[:])
}

func (s *Store) RemoteCatalogEntries(ctx context.Context, ws string) ([]RemoteRelease, error) {
	if s.Remote == nil {
		return nil, nil
	}
	var data []byte
	err := s.Pool.QueryRow(ctx, `SELECT entries FROM connector_plugin_catalogs WHERE workspace_id=$1 AND source=$2`, ws, s.Remote.Source()).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return cachedReleases(data)
}

func cachedReleases(data []byte) ([]RemoteRelease, error) {
	var entries []RemoteRelease
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, err
	}
	// A cache verified with the configured signer can outlive a runtime
	// interface. Keep usable cached entries when prerelease billing is retired.
	return slices.DeleteFunc(entries, func(e RemoteRelease) bool { return e.hasBilling() }), nil
}

func (s *Store) DownloadCatalog(ctx context.Context) ([]RemoteRelease, error) {
	if s.Remote == nil {
		return nil, ErrNotFound
	}
	b, err := s.Fetch(ctx, s.Remote.url)
	if err != nil {
		return nil, err
	}
	return s.Remote.verify(b)
}

func (c *RemoteCatalog) verify(data []byte) ([]RemoteRelease, error) {
	var envelope struct {
		Payload   []byte `json:"payload"`
		Signature []byte `json:"signature"`
	}
	if len(data) > 512<<10 || json.Unmarshal(data, &envelope) != nil ||
		!ed25519.Verify(c.signer, envelope.Payload, envelope.Signature) {
		return nil, invalid("the plugin catalog signature is invalid")
	}
	var entries []RemoteRelease
	if json.Unmarshal(envelope.Payload, &entries) != nil || len(entries) > 200 {
		return nil, invalid("invalid plugin catalog entries")
	}
	seen := map[string]bool{}
	for i := range entries {
		e := &entries[i]
		digest, err := hex.DecodeString(e.Digest)
		if err != nil || len(digest) != 32 || e.Digest != strings.ToLower(e.Digest) || seen[e.Digest] ||
			e.hasBilling() || e.ABI != ABI || !idPattern.MatchString(e.ID) || !idPattern.MatchString(e.Publisher) ||
			strings.Contains(e.ID, "__") || strings.Contains(e.Publisher, "__") ||
			strings.TrimSpace(e.Name) == "" || !versionPattern.MatchString(e.Version) ||
			!slices.Contains(categories, e.Category) ||
			!slices.Contains([]string{"", connectors.KindBrand, connectors.KindShared, connectors.KindSplit}, e.BrandKind) {
			return nil, invalid("invalid plugin catalog release")
		}
		for _, uri := range []string{e.URL, e.Website, e.DocsURL} {
			if _, err := publicURL(uri); err != nil {
				return nil, err
			}
		}
		for _, host := range e.Hosts {
			if !hostPattern.MatchString(host) {
				return nil, invalid("invalid plugin catalog host")
			}
		}
		e.Trusted = true
		e.Logo = "" // Show the validated package's logo after download.
		if e.Fields == nil {
			e.Fields = []connectors.Field{}
		}
		if e.Hosts == nil {
			e.Hosts = []string{}
		}
		if e.Capabilities == nil {
			e.Capabilities = []string{}
		}
		if e.Interfaces == nil {
			e.Interfaces = []string{}
		}
		seen[e.Digest] = true
	}
	return entries, nil
}
