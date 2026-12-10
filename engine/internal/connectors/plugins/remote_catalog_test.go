package plugins

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"testing"
)

func TestRemoteCatalogAuthenticatesExactReleaseList(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewRemoteCatalog("https://acme.example/plugins.json", base64.StdEncoding.EncodeToString(pub))
	if err != nil {
		t.Fatal(err)
	}
	zipHash := Digest([]byte("example package bytes"))
	entry := RemoteRelease{
		URL: "https://acme.example/verify.zip",
		PackageInfo: PackageInfo{
			Digest: zipHash,
			Metadata: Metadata{ABI: ABI, Publisher: "acme", ID: "verify", Name: "Example verifier", Version: "1.2.3",
				Category: "email_verification", Website: "https://acme.example", DocsURL: "https://acme.example/docs"},
		},
	}
	payload, err := json.Marshal([]RemoteRelease{entry})
	if err != nil {
		t.Fatal(err)
	}
	envelope := map[string][]byte{"payload": payload, "signature": ed25519.Sign(priv, payload)}
	b, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	list, err := c.verify(b)
	if err != nil || len(list) != 1 || !list[0].Trusted || list[0].Digest != zipHash {
		t.Fatalf("signed catalog: %v %v", list, err)
	}
	// A network or storage error that changes the payload must not be
	// able to replace a release's host, version or package digest.
	payload[len(payload)-2] ^= 1
	b, err = json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.verify(b); err == nil {
		t.Fatal("catalog accepted altered payload")
	}
}

func TestCachedReleasesKeepOnlySupportedPackages(t *testing.T) {
	entries, err := cachedReleases([]byte(`[{"id":"valid","interfaces":["ChatModelProvider"]},{"id":"billing","category":"payments"},{"id":"mixed","interfaces":["ManagedPromoCodeWriter"]},{"id":"other","capabilities":["promo_codes.write"]}]`))
	if err != nil || len(entries) != 1 || entries[0].ID != "valid" {
		t.Fatalf("cached releases: %v, %v", entries, err)
	}
}
