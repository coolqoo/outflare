package plugins

import (
	"encoding/json"
	"io/fs"
	"path"
	"sync"

	"github.com/outflareai/outflare/engine/internal/connectors/manifest"
	"github.com/outflareai/outflare/integrations"
)

type CatalogItem struct {
	PackageInfo
	artifact []byte
}

// Catalog includes the connector releases reviewed alongside the engine.
func Catalog() ([]CatalogItem, error) {
	out, err := loadCatalog()
	return append([]CatalogItem{}, out...), err
}

var loadCatalog = sync.OnceValues(bundledCatalog)

func bundledCatalog() ([]CatalogItem, error) {
	out := []CatalogItem{}
	for _, id := range []string{"bouncer", "reoon"} {
		dir := path.Join("connectors", id)
		data, err := fs.ReadFile(integrations.FS, path.Join(dir, "manifest.yaml"))
		if err != nil {
			return nil, err
		}
		tests, err := fs.ReadFile(integrations.FS, path.Join(dir, "tests.yaml"))
		if err != nil {
			return nil, err
		}
		m, err := legacyMetadata(id, data)
		if err != nil {
			return nil, err
		}
		license, err := fs.ReadFile(integrations.FS, "LICENSE")
		if err != nil {
			return nil, err
		}
		b, err := Pack(map[string][]byte{"plugin.json": m, "manifest.yaml": data, "tests.yaml": tests, "LICENSE": license})
		if err != nil {
			return nil, err
		}
		p, err := Validate(b)
		if err != nil {
			return nil, err
		}
		out = append(out, CatalogItem{PackageInfo: PackageInfo{Metadata: p.Metadata, Digest: p.Digest, Trusted: true}, artifact: b})
	}
	return out, nil
}

func legacyMetadata(id string, b []byte) ([]byte, error) {
	m, err := manifest.Parse(b)
	if err != nil {
		return nil, err
	}
	return json.Marshal(Metadata{ABI: ABI, Publisher: "outflare", ID: id, Version: "1.0.0", Name: m.Name, Summary: m.Summary, Website: m.Website, DocsURL: m.DocsURL})
}

func (i CatalogItem) Artifact() []byte { return append([]byte(nil), i.artifact...) }
