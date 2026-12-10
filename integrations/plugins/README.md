# Build an Outflare connector plugin

Install a package under **Connectors → Plugin store**. An installation belongs to one workspace. After enabling it, connect an account with that workspace's own credentials and choose how the account is shared with brands. The store shows the package version, SHA-256 digest, declared capabilities, connector interfaces, custom operations and outbound hosts before you approve it.

## Build and test the example

From an Outflare checkout with the project's Go toolchain:

```sh
go build -o /tmp/outflare ./engine/cmd/outflare
/tmp/outflare plugin init ./my-connector
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared \
  -o ./my-connector/connector.wasm ./my-connector
/tmp/outflare plugin pack ./my-connector /tmp/example-verifier.zip
/tmp/outflare plugin test /tmp/example-verifier.zip
```

Upload the ZIP, approve the package, then connect it with the example key `test_not_a_real_plugin_key`. The example returns fixture data and makes zero network requests. Its `status` operation produces `{"ready":true}`.

If you develop outside this checkout, initialize a Go module and add a dependency on the Outflare revision that publishes ABI 1. The public Go helpers live at `github.com/outflareai/outflare/sdk/connectorplugin`. Any language that exports the same WASM functions can implement the ABI.

## Package format

An Outflare package is a ZIP containing regular files at the root. The compressed package and combined expanded contents are each limited to 8 MiB. Every entry other than `connector.wasm` is limited to 256 KiB.

| File | Contents |
| --- | --- |
| `plugin.json` | Package manifest and requested access |
| `connector.wasm` | WASI Preview 1 reactor |
| `tests.json` | Offline fixtures for every declared method and custom operation |
| `LICENSE` | License for distributing the package |
| `logo.png` | Optional icon, up to 512 by 512 pixels and 64 KiB |

For a connector that fits the existing [declarative manifest](../README.md), replace `connector.wasm` and `tests.json` with `manifest.yaml` and `tests.yaml`. Outflare derives the credential fields, category, brand kind, capabilities and allowed host from the declarative manifest.

Start with the [example manifest](example/plugin.json). The package identity combines `publisher` and `id`, each consisting of 2–32 lowercase letters, digits and underscores, starting with a letter. Double underscores are reserved. Use a version in `MAJOR.MINOR.PATCH` form. Release a new version when any package bytes change.

- Set `abi` to `1`. `category` and `brand_kind` use the [API contract](../../api/openapi.yaml).
- List the existing connector `capabilities` the product should discover and the `interfaces` your module implements. See [the connector protocol](capabilities.md) for method names and types. Declare an optional interface when you implement its full method set.
- For ad plugins, declare `AdsReader` to join the normal ad sync schedule and `AdChangeReader` to pull provider change history. Both schedules only use enabled plugins.
- For social metrics, declare `social.metrics` and `SocialMetrics`. Every account returned by `SocialAccounts` must include `channel` with its platform, such as `"channel": "linkedin"`. Supported channels are `x`, `linkedin`, `youtube`, `instagram`, `tiktok`, `facebook`, `reddit`, `github`, `discord`, `bluesky`, `threads`, `mastodon`, `dev_to` and `docker_hub`. Outflare passes the platform back to `SocialStats` and `SocialPosts`.
- List exact public DNS names in `hosts`. Specify each API, authorization and callback verification host your code contacts. Hosts must use HTTPS on the default port.
- Describe the workspace's own credential `fields`. Each field has a name, label, secret flag and optional flag. Use form help to explain where an administrator can obtain a scoped credential. Leave keys and tokens out of the artifact.
- Declare optional `operations` with an ID, summary, and JSON Schema objects in `input_schema` and `output_schema`. Schemas must describe JSON objects and work offline. Keep customer records in the existing domain integration paths. Custom operation arguments and results are stored with the brand and exposed to its authorized readers. Avoid personal data, credentials and tokens in these payloads.

## ABI 1

Export linear memory as `memory` and two functions. The host calls `_initialize` first when exported.

| Export | Signature | Behavior |
| --- | --- | --- |
| `outflare_alloc` | `(i32 size) -> i32 pointer` | Reserve input bytes in guest memory. |
| `outflare_invoke` | `(i32 pointer, i32 size) -> i64` | Read the UTF-8 invocation, execute it, and return the response pointer in the high 32 bits and byte length in the low 32 bits. |

Keep the returned memory alive until the host reads it. A fresh anonymous instance serves each call. Retain progress in the provider's cursors or in the engine's existing sync and task results.

The invocation is `{"method":"Interface.Method","args":[...]}`. Arguments match the method signature in order. The engine supplies context and HTTP transport, so `context.Context` and `*Client` are omitted. A callback argument is omitted from `args` and addressable through its original zero-based argument index. An HTTP request argument becomes an object with `method`, `url` and `headers`.

`ChatModelProvider.ChatModel` can use the text callback at index `5`. Outflare accepts chunks even when the caller only uses the final response. Return the complete response in `values`. Verifier fallback callbacks carry the provider's reported `cost_micros` and include `not_catch_all: true` when the fallback confirmed that the domain accepts only valid addresses.

Interfaces include the ones they embed. A package that declares `HookRegistrar` implements `Hooked` and must include fixtures for those methods.

CRM meeting and reply methods work on the connected account. In a workspace with multiple brands, assign the connection to a brand or explicitly share it with the brands it serves.

An `AdCreator` draft includes the selected platform parent as `ad_group_id` for an ad or `campaign_id` for an ad group. Use those IDs in both `CheckDraft` and `CreateAds`.

A media request with references includes a `files` array. Each entry has `as`, `name`, `content_type`, and `size` in bytes. During `MediaGenerator.StartMedia` and `MediaGenerator.FetchMedia`, use `connectorplugin.ReadMediaFile(index, offset, length)` to read a chunk of up to 4 MiB. For other languages, call the `media_file` host callback with those three integers and decode its Base64 result. Stream files in chunks to stay within guest memory limits.

Return `{"values":[...]}` with every non-error return value in order. Return `{"error":"auth"}`, `quota`, `unavailable` or `invalid` for failures. The host maps these codes to its own messages. Return typed provider data as documented for the connector interface, and strip credentials from all display fields.

Every plugin implements `Connector.Test`, which receives the connection's own credential map and returns an account. The test performs a read without spending credits. A custom operation uses `Operation.<id>` with arguments `[credentials,input]` and returns one object matching the declared output schema. Custom operations run on brand and shared connections. A split connection assigns individual provider accounts to brands, so the host disables custom operations on it.

The guest can import these functions from `outflare_v1`:

- `exchange(ptr, len) -> i32` accepts a JSON host request and returns the byte length of the response. Zero indicates a failed exchange.
- `read(ptr, capacity) -> i32` copies that response into a guest buffer and returns bytes written. The next call to `exchange` replaces the previous response.

Use `connectorplugin.Host` for either exchange:

- HTTP requests specify `method`, `url`, optional `headers` and optional Base64 `body`. Responses contain `status`, `headers` and Base64 `body`. Account tests and custom operations use GET or HEAD. Other methods can use the approved provider APIs when called from the corresponding Outflare feature.
- Callbacks specify `callback` as the original argument index and `args` with the callback's data arguments. The host supplies the context and returns values or an error. Use callbacks to yield records a page at a time or stream model text.
- Return the provider's campaign resource name as `resource_name` in an `AdTargetingManager.CampaignTargeting` result.

The runtime limits each invocation to 30 seconds, 64 MiB of guest memory, 16 MiB per ABI message and 100 host exchanges. It provides a bounded queue for concurrent calls. The guest receives neither the server's environment nor filesystem mounts. The host validates the dialed address, refuses nonpublic addresses and does not follow redirects. Keep portable results smaller than these limits and paginate larger datasets.

## Credentials, writes and lifecycle

- API keys and OAuth app credentials come from the workspace's own account. The engine seals the connection and gives only that connection's credential values to the invocation. Send them to the declared provider they belong to.
- For OAuth, implement `AccountSignIn` or `AccountSignInOAuth1`. The workspace adds its app's fields and uses **Sign in** on the connected account. Use `AccountSignInPKCE` and `CredsRefresher` where the provider supports them. The consent URL must be on a declared HTTPS host.
- A provider can implement the webhook, import, send or write interfaces for its category. Outflare invokes them from its existing features and tasks. Honor their retry and idempotency contracts and verify webhook signatures before parsing deliveries. Make `HookRegistrar.DeleteHooks` idempotent. On uninstall, the old address stops accepting events immediately. The engine retains the subscription IDs and retries cleanup with the package that was uninstalled, even if another version has since been enabled. The connection can register a new address after cleanup succeeds.
- A disabled or removed plugin keeps its connections and historical data. New calls stop and jobs that need the plugin wait. Enabling a compatible package resumes work. An operation already queued against a specific version waits for that version.
- Preserve existing credential fields, connector capabilities and brand kind across version switches. Review the destination hosts when upgrading or rolling back. Active calls finish within their invocation deadlines.

## Fixtures and publication

Write tests with fake credential values, accounts and domains. A case contains an `input` invocation and an `expect` result. Provide `http` steps for provider requests in order. Each step has `method`, `url`, numeric `status` and the literal response `body`. Fixtures run with a fake transport during validation and never call the live provider.

Use `outflare plugin check PACKAGE` to verify the format, ABI and fixtures. To distribute your plugin, share the ZIP and its SHA-256 digest, or serve the ZIP from a public HTTPS address. To propose a package for the store, submit its source, license, reproducible build instructions, fixtures, credential scope and outbound host list in a PR. A custom package displays as Community. Outflare marks the exact reviewed packages in its store.

## Optional signed catalog for self-hosted servers

Set `OUTFLARE_PLUGIN_CATALOG_URL` to the catalog's public HTTPS endpoint and `OUTFLARE_PLUGIN_CATALOG_SIGNER` to the Base64 encoding of its Ed25519 public key. The server keeps the last list verified with that source and key. A workspace administrator refreshes the list in the store.

Serve a JSON envelope with `payload` and `signature`. Both are standard Base64 strings. The payload is the UTF-8 JSON release array. The signature covers the decoded payload bytes. Each release contains the package metadata from the author manifest, its exact ZIP SHA-256 in lowercase hex as `digest`, and a public HTTPS ZIP link as `url`. The download is allowed to stage the release only when its SHA-256 matches the signed digest.

### Workspace selection and upgrades

The AI model picker lists native providers first, then enabled chat-model
plugins in this workspace; connections to the same plugin are grouped.
Choose an account and supply prices for models without an engine price.
Company-reveal settings only offer connected, enabled company lookup
providers. An explicit selection never falls back to another provider:
choose a replacement or clear the selection to use automatic selection. A temporarily
disabled plugin keeps its selection. Disconnecting the selected account pauses company
lookups for each affected brand; an administrator must deliberately turn them on again.
Visitor-person webhooks are ignored until the feature and its notice are
accepted. Plugin visitor enrichment (company lookup or person webhook) is limited to
a workspace with exactly one brand, active, with a connected, non-split account
assigned to that brand. Another brand, including an archived one, makes these
plugins unavailable: neither settings nor old webhook/queued jobs can authorize
them. This does not disable other interfaces of the plugin. Company lookup jobs
and cached plugin results are bound to the site key's brand and provider account.
Switching upstream accounts revokes queued lookups and cache reuse, including in-flight
results. Key rotation for the same verified account preserves its binding. With no verified
account ID, replacing credentials starts a new binding instead.

Social metrics use the connection's owning brand or a previously assigned social account
within its allowed brands. New accounts with no single eligible owner are skipped; one
connection cannot take over another brand's historical posts. Automated webhook teardown
keeps the registration credentials encrypted with the registering package and account.
A key rotated for that same account can be used; switching accounts cannot redirect cleanup.
Historical subscriptions with no registration proof require manual removal at the original provider.
Parsing a person webhook is local only, even if the plugin has approved outbound hosts. Bot-log status lists enabled plugins able to run an analytics
sync and read bot logs.

A forward migration also covers databases that ran prerelease store builds.
Previously staged billing packages are not executable: enabled installations
are disabled without deleting packages, connections or historical payment
records. The upgrade makes no provider or payment requests.

Paid media starts are submitted at most once after guest code begins. An uncertain
response ends the request with instructions to check the original provider's history;
Outflare does not submit another paid job. A host-side admission pause is safe to
resume. Polls of a known run ID may retry. Media requests (including reference files)
and custom read operations are bound to the upstream account generation at request
time, not just the integration ID. Jobs without that proof need a new explicit request.
Social metrics connections with disconnected accounts and no active accounts are
rediscovered at most once per 12-hour scheduling bucket. An empty snapshot does not
undo a person's explicit account pause.
