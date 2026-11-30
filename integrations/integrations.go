// Package integrations holds the connectors anyone can add to Outflare
// without writing Go: one folder per connector under connectors/, with a
// manifest, a logo and tests. The engine embeds this folder, so a merged
// manifest ships with the next deploy (and the next release for
// self-hosted installs). See README.md.
package integrations

import "embed"

// FS is publishers.yaml, every connector folder and the traffic-source and
// affiliate-network templates.
//
//go:embed LICENSE publishers.yaml connectors traffic-sources affiliate-networks
var FS embed.FS

//go:embed plugins/example/main.go plugins/example/plugin.json plugins/example/tests.json plugins/example/LICENSE
var PluginExample embed.FS
