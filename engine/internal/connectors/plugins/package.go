package plugins

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image/png"
	"io"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/manifest"
)

const MaxPackage = 8 << 20
const ABI = 1

var (
	ErrInvalid     = errors.New("invalid connector plugin")
	ErrConflict    = errors.New("plugin version or state conflict")
	ErrNotFound    = errors.New("connector plugin not found")
	idPattern      = regexp.MustCompile(`^[a-z][a-z0-9_]{1,31}$`)
	versionPattern = regexp.MustCompile(`^(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})$`)
	hostPattern    = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]*[a-z0-9])?\.)+[a-z]([a-z0-9-]*[a-z0-9])?$`)
)

type Metadata struct {
	Logo         string             `json:"logo,omitempty"`
	Operations   []Operation        `json:"operations,omitempty"`
	ABI          int                `json:"abi"`
	Publisher    string             `json:"publisher"`
	ID           string             `json:"id"`
	Version      string             `json:"version"`
	Name         string             `json:"name"`
	Category     string             `json:"category"`
	Summary      string             `json:"summary"`
	Website      string             `json:"website"`
	DocsURL      string             `json:"docs_url"`
	BrandKind    string             `json:"brand_kind,omitempty"`
	Capabilities []string           `json:"capabilities"`
	Interfaces   []string           `json:"interfaces"`
	Hosts        []string           `json:"hosts"`
	Fields       []connectors.Field `json:"fields"`
}

var categories = strings.Fields("email_verification email_sending sequencer mailbox_provider dns tags crm data signals analytics seo social cms code ads partners calendar registrar warehouse notification messaging knowledge support model media fraud custom")

// hasBilling also recognizes packages staged by early prerelease builds.
func (m Metadata) hasBilling() bool {
	return m.Category == "payments" || slices.Contains(m.Capabilities, connectors.CapPayments) || slices.Contains(m.Capabilities, connectors.CapPromoCodes) ||
		slices.ContainsFunc(m.Interfaces, func(i string) bool {
			return i == "PaymentReader" || i == "PromoCodeWriter" || i == "ManagedPromoCodeWriter"
		})
}

func (m Metadata) ConnectorID() string { return "plugin_" + m.Publisher + "__" + m.ID }

type Package struct {
	Metadata
	Digest      string `json:"digest"`
	wasm        []byte
	manifest    []byte
	fixtures    []byte
	legacyCases []manifest.Case
}

func invalid(msg string) error { return fmt.Errorf("%w: %s", ErrInvalid, msg) }

func publicURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Fragment != "" || u.Port() != "" ||
		!hostPattern.MatchString(u.Host) || net.ParseIP(u.Host) != nil {
		return nil, invalid("expected an HTTPS URL with a public DNS name")
	}
	return u, nil
}

func Validate(data []byte) (*Package, error) {
	if len(data) == 0 || len(data) > MaxPackage {
		return nil, invalid("package exceeds the size limit")
	}
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, invalid("expected an Outflare ZIP package")
	}
	files := map[string][]byte{}
	total := 0
	for _, entry := range z.File {
		limit := 256 << 10
		switch entry.Name {
		case "plugin.json", "manifest.yaml", "tests.yaml", "tests.json", "LICENSE":
		case "logo.png":
			limit = 64 << 10
		case "connector.wasm":
			limit = MaxPackage
		default:
			return nil, invalid("unknown package entry")
		}
		if _, exists := files[entry.Name]; exists || !entry.Mode().IsRegular() || entry.UncompressedSize64 > uint64(limit) {
			return nil, invalid("invalid, oversized or duplicate package entry")
		}
		r, err := entry.Open()
		if err != nil {
			return nil, invalid("unreadable package entry")
		}
		b, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
		r.Close()
		total += len(b)
		if err != nil || len(b) > limit || total > MaxPackage {
			return nil, invalid("expanded package exceeds the size limit")
		}
		files[entry.Name] = b
	}
	p := &Package{wasm: files["connector.wasm"], manifest: files["manifest.yaml"], fixtures: files["tests.json"]}
	p.Digest = Digest(data)
	d := json.NewDecoder(bytes.NewReader(files["plugin.json"]))
	d.DisallowUnknownFields()
	if err := d.Decode(&p.Metadata); err != nil || d.Decode(new(any)) != io.EOF {
		return nil, invalid("invalid plugin.json")
	}
	if p.ABI != ABI || !idPattern.MatchString(p.Publisher) || !idPattern.MatchString(p.ID) ||
		strings.Contains(p.Publisher, "__") || strings.Contains(p.ID, "__") || !versionPattern.MatchString(p.Version) ||
		strings.TrimSpace(p.Name) == "" || len(p.Name) > 80 || len(p.Summary) > 160 || len(files["LICENSE"]) == 0 ||
		!slices.Contains([]string{"", connectors.KindBrand, connectors.KindSplit, connectors.KindShared}, p.BrandKind) {
		return nil, invalid("invalid plugin identity, version, metadata or license")
	}
	if p.Logo != "" {
		return nil, invalid("use logo.png rather than a logo field in plugin.json")
	}
	if b := files["logo.png"]; len(b) != 0 {
		c, err := png.DecodeConfig(bytes.NewReader(b))
		if err != nil || c.Width > 512 || c.Height > 512 {
			return nil, invalid("logo.png must be a PNG at most 512 by 512 pixels")
		}
		p.Logo = base64.StdEncoding.EncodeToString(b)
	}
	for _, u := range []string{p.Website, p.DocsURL} {
		if _, err := publicURL(u); err != nil {
			return nil, err
		}
	}
	if (len(p.wasm) == 0) == (len(p.manifest) == 0) {
		return nil, invalid("include one connector.wasm or manifest.yaml")
	}
	if len(p.manifest) != 0 {
		if len(p.Capabilities) != 0 || len(p.Interfaces) != 0 || len(p.Hosts) != 0 || len(p.Fields) != 0 || len(p.fixtures) != 0 || len(p.Operations) != 0 {
			return nil, invalid("declarative packages take capabilities, hosts and credentials from manifest.yaml")
		}
		m, err := manifest.Parse(p.manifest)
		if err != nil {
			return nil, invalid("invalid connector manifest")
		}
		x, err := manifest.New(m, nilForPublisher(m))
		if err != nil {
			return nil, invalid("invalid connector manifest")
		}
		cases, err := manifest.ParseCases(files["tests.yaml"])
		if err != nil || len(cases) == 0 {
			return nil, invalid("missing connector fixtures")
		}
		p.legacyCases = cases
		p.Metadata.Category, p.Metadata.BrandKind = m.Category, m.BrandKind
		p.Metadata.Capabilities, p.Metadata.Fields = x.Definition().Capabilities, x.Definition().Fields
		u, err := publicURL(m.BaseURL)
		if err != nil {
			return nil, err
		}
		p.Metadata.Hosts = []string{u.Host}
		p.Metadata.Interfaces = []string{}
		if p.hasBilling() {
			return nil, invalid("billing capabilities are unavailable for connector plugins")
		}
		return p, nil
	}
	if p.Hosts == nil {
		p.Hosts = []string{}
	}
	if !slices.Contains(categories, p.Category) || len(p.Capabilities) == 0 || len(p.Interfaces) == 0 || len(p.Hosts) > 16 ||
		len(p.Fields) == 0 || len(p.Fields) > 24 || len(p.fixtures) == 0 {
		return nil, invalid("WASM plugins require capabilities, interfaces, credential fields and fixtures")
	}
	if p.hasBilling() {
		return nil, invalid("billing capabilities are unavailable for connector plugins")
	}
	for _, host := range p.Hosts {
		if !hostPattern.MatchString(host) {
			return nil, invalid("invalid permitted host")
		}
	}
	seen := map[string]bool{}
	for _, f := range p.Fields {
		if !idPattern.MatchString(f.Name) || seen[f.Name] || strings.TrimSpace(f.Label) == "" || !f.Secret {
			return nil, invalid("invalid credential field")
		}
		seen[f.Name] = true
	}
	if len(p.Operations) > 20 {
		return nil, invalid("too many custom operations")
	}
	seenOperations := map[string]bool{}
	for _, op := range p.Operations {
		if !idPattern.MatchString(op.ID) || seenOperations[op.ID] || len(op.Summary) == 0 || len(op.Summary) > 160 {
			return nil, invalid("invalid operation declaration")
		}
		seenOperations[op.ID] = true
	}
	return p, nil
}

// The legacy parser validates connector data. The package metadata and catalog
// provenance, rather than the manifest, determine its visible publisher.
func nilForPublisher(m *manifest.Manifest) map[string]manifest.PublisherEntry {
	return map[string]manifest.PublisherEntry{m.Publisher.ID: {Name: m.Publisher.Name, Website: m.Publisher.Website, Trust: connectors.TrustCommunity}}
}

func (p *Package) Definition() connectors.Definition {
	d := connectors.Definition{
		ID: p.ConnectorID(), Name: p.Name, Category: p.Category, Summary: p.Summary,
		Website: p.Website, DocsURL: p.DocsURL, BrandKind: p.BrandKind,
		Publisher: &connectors.Publisher{ID: p.Publisher, Name: p.Publisher, Website: p.Website},
		Trust:     connectors.TrustCommunity, Auth: connectors.AuthAPIKey, Status: connectors.Available,
		Capabilities: p.Capabilities, Fields: p.Fields,
	}
	d.BrandKind = connectors.KindFor(d)
	return d
}

func Pack(files map[string][]byte) ([]byte, error) {
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	for _, name := range []string{"plugin.json", "connector.wasm", "manifest.yaml", "tests.yaml", "tests.json", "logo.png", "LICENSE"} {
		data, ok := files[name]
		if !ok {
			continue
		}
		f, err := w.Create(name)
		if err != nil {
			return nil, err
		}
		if _, err = f.Write(data); err != nil {
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	if _, err := Validate(b.Bytes()); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// CheckURL validates a proposed package source before enqueueing its download.
func CheckURL(raw string) error {
	_, err := publicURL(raw)
	return err
}

// Digest returns the canonical spelling used for an exact ZIP's SHA-256.
func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
