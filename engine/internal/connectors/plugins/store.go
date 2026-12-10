package plugins

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/secrets"
)

type Store struct {
	Remote  *RemoteCatalog
	Pool    *pgxpool.Pool
	Runtime *Runtime
}

// HookCleanupJob deletes remote subscriptions with the package that owns
// them, even when that package no longer serves live calls.
const HookCleanupJob = "connector_plugin.cleanup_hooks"

type HookCleanup struct {
	Connector       string
	Digest          string
	Integration     string
	RemoteIDs       []string
	OwnerGeneration int64  `json:"owner_generation,omitempty"`
	Retained        bool   `json:",omitempty"`
	Credentials     []byte `json:"credentials,omitempty"`
	Completed       bool   `json:"completed,omitempty"`
}

func (p *HookCleanup) SealCredentials(box *secrets.Box, workspace string, creds connectors.Creds) error {
	b, err := json.Marshal(creds)
	if err != nil {
		return err
	}
	p.Credentials = box.Seal(b, p.credentialBinding(workspace))
	return nil
}

func (p HookCleanup) OpenCredentials(box *secrets.Box, workspace string) (connectors.Creds, error) {
	b, err := box.Open(p.Credentials, p.credentialBinding(workspace))
	if err != nil {
		return nil, err
	}
	var creds connectors.Creds
	err = json.Unmarshal(b, &creds)
	return creds, err
}

func (p HookCleanup) credentialBinding(workspace string) []byte {
	return []byte(fmt.Sprintf("%s:%s:%s:%s:%s:%d", HookCleanupJob, workspace, p.Integration, p.Connector, p.Digest, p.OwnerGeneration))
}

// OwnerCredentials permits refreshed credentials only while the connection
// still belongs to the registration's verified upstream account. Old jobs
// without registration evidence must not attempt provider-side deletion.
var ErrHookOwnerUnknown = errors.New("original webhook account cannot be verified; remove the subscription at the original provider")

func (p HookCleanup) OwnerCredentials(ctx context.Context, s *connectors.Store, q connectors.Querier, ws string) (connectors.Creds, error) {
	if p.OwnerGeneration < 1 || len(p.Credentials) == 0 {
		return nil, ErrHookOwnerUnknown
	}
	snapshot, err := p.OpenCredentials(s.Box, ws)
	if err != nil {
		return nil, err
	}
	i, current, err := s.Load(ctx, q, ws, p.Integration)
	if errors.Is(err, connectors.ErrNotFound) {
		return snapshot, nil
	}
	if err != nil {
		return nil, err
	}
	if i.Connector == p.Connector && i.ProviderGeneration == p.OwnerGeneration {
		return current, nil
	}
	return snapshot, nil
}

type PackageInfo struct {
	Metadata
	Digest  string `json:"digest"`
	Trusted bool   `json:"trusted"`
}

type Installation struct {
	PackageInfo
	Connector  string    `json:"connector"`
	Status     string    `json:"status"`
	Generation int64     `json:"generation"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func (s *Store) Fetch(ctx context.Context, raw string) ([]byte, error) {
	u, err := publicURL(raw)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	res, err := s.Runtime.http.Do(req)
	if err != nil {
		return nil, errors.New("could not download plugin package")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("package server returned HTTP %d", res.StatusCode)
	}
	if res.ContentLength > MaxPackage {
		return nil, invalid("downloaded package exceeds the size limit")
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, MaxPackage+1))
	if err != nil || len(b) > MaxPackage {
		return nil, invalid("downloaded package exceeds the size limit or is incomplete")
	}
	return b, nil
}

func (s *Store) Prepare(ctx context.Context, artifact []byte) (*Package, error) {
	p, err := Validate(artifact)
	if err != nil {
		return nil, err
	}
	return p, s.Runtime.Check(ctx, p)
}

func Put(ctx context.Context, tx pgx.Tx, ws string, p *Package, artifact []byte, trusted bool) (PackageInfo, error) {
	info := PackageInfo{Metadata: p.Metadata, Digest: p.Digest, Trusted: trusted}
	metadata, err := json.Marshal(p.Metadata)
	if err != nil {
		return info, err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO connector_plugin_packages(workspace_id, digest, connector, version, metadata, artifact, trusted)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (workspace_id, digest) DO UPDATE
		SET trusted = connector_plugin_packages.trusted OR EXCLUDED.trusted`,
		ws, p.Digest, p.ConnectorID(), p.Version, metadata, artifact, trusted)
	var conflict interface{ SQLState() string }
	if errors.As(err, &conflict) && conflict.SQLState() == "23505" {
		return info, ErrConflict
	}
	if err != nil {
		return info, err
	}
	err = tx.QueryRow(ctx, `SELECT trusted FROM connector_plugin_packages WHERE workspace_id=$1 AND digest=$2`, ws, p.Digest).Scan(&info.Trusted)
	return info, err
}

func GetPackage(ctx context.Context, q connectors.Querier, ws, digest string) (PackageInfo, error) {
	var p PackageInfo
	var b []byte
	err := q.QueryRow(ctx, `SELECT metadata, digest, trusted FROM connector_plugin_packages WHERE workspace_id=$1 AND digest=$2`, ws, digest).
		Scan(&b, &p.Digest, &p.Trusted)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ErrNotFound
	}
	if err == nil {
		err = json.Unmarshal(b, &p.Metadata)
	}
	return p, err
}

const installationSelect = `
	SELECT i.connector, i.status, i.generation, i.updated_at, p.metadata, p.digest, p.trusted
	FROM connector_plugins i JOIN connector_plugin_packages p ON p.workspace_id=i.workspace_id AND p.digest=i.digest
	WHERE i.workspace_id=$1`

func scanInstallation(row pgx.Row) (Installation, error) {
	var out Installation
	var b []byte
	err := row.Scan(&out.Connector, &out.Status, &out.Generation, &out.UpdatedAt, &b, &out.Digest, &out.Trusted)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ErrNotFound
	}
	if err == nil {
		err = json.Unmarshal(b, &out.Metadata)
	}
	return out, err
}

func Get(ctx context.Context, q connectors.Querier, ws, id string) (Installation, error) {
	return scanInstallation(q.QueryRow(ctx, installationSelect+` AND i.connector=$2`, ws, id))
}

func List(ctx context.Context, q connectors.Querier, ws string) ([]Installation, error) {
	rows, err := q.Query(ctx, installationSelect+` ORDER BY i.connector`, ws)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Installation{}
	for rows.Next() {
		i, err := scanInstallation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, rows.Err()
}

// EnabledWithInterface discovers installed packages without loading their WASM
// or any integration credentials. Match inherited interfaces just as Resolve does.
func EnabledWithInterface(ctx context.Context, q connectors.Querier, ws, name string) ([]Installation, error) {
	rows, err := q.Query(ctx, installationSelect+` AND i.status='enabled' AND p.metadata->'interfaces' ?| $2::text[] ORDER BY i.connector`, ws, connectors.PluginImplementers(name))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Installation, error) { return scanInstallation(row) })
}

func Versions(ctx context.Context, q connectors.Querier, ws, connector string) ([]PackageInfo, error) {
	rows, err := q.Query(ctx, `SELECT metadata,digest,trusted FROM connector_plugin_packages WHERE workspace_id=$1 AND connector=$2 ORDER BY created_at DESC,digest`, ws, connector)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PackageInfo{}
	for rows.Next() {
		var p PackageInfo
		var b []byte
		if err := rows.Scan(&b, &p.Digest, &p.Trusted); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(b, &p.Metadata); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// Change uses a generation check so permission review applies to the exact
// version seen by the caller. A new installation starts at generation 1.
func Change(ctx context.Context, tx pgx.Tx, ws, id, digest, status string, generation int64) (Installation, error) {
	var out Installation
	p, err := GetPackage(ctx, tx, ws, digest)
	if err != nil {
		return out, err
	}
	// A previous build could already have stored this digest. Retain the
	// artifact and its history, but never (re)enable inaccessible interfaces.
	if status == "enabled" && p.hasBilling() {
		return out, invalid("billing capabilities are unavailable for connector plugins")
	}
	if p.ConnectorID() != id {
		return out, ErrConflict
	}
	if generation == 0 {
		if status != "enabled" {
			return out, ErrConflict
		}
		tag, err := tx.Exec(ctx, `INSERT INTO connector_plugins(workspace_id,connector,digest,status) VALUES($1,$2,$3,'enabled') ON CONFLICT DO NOTHING`, ws, id, digest)
		if err != nil {
			return out, err
		}
		if tag.RowsAffected() != 1 {
			return out, ErrConflict
		}
	} else {
		old, err := Get(ctx, tx, ws, id)
		if err != nil {
			return out, err
		}
		if old.Digest != digest && (status != "enabled" || !compatible(old.Metadata, p.Metadata)) {
			return out, fmt.Errorf("%w: version changes must keep the brand kind, credentials and existing capabilities", ErrConflict)
		}
		tag, err := tx.Exec(ctx, `UPDATE connector_plugins SET digest=$3,status=$4,generation=generation+1,updated_at=now()
			WHERE workspace_id=$1 AND connector=$2 AND generation=$5`, ws, id, digest, status, generation)
		if err != nil {
			return out, err
		}
		if tag.RowsAffected() != 1 {
			return out, ErrConflict
		}
	}
	return Get(ctx, tx, ws, id)
}

func compatible(old, next Metadata) bool {
	if old.Category != next.Category || old.BrandKind != next.BrandKind {
		return false
	}
	for _, c := range old.Capabilities {
		if !slices.Contains(next.Capabilities, c) {
			return false
		}
	}
	for _, i := range old.Interfaces {
		implementers := connectors.PluginImplementers(i)
		if !slices.ContainsFunc(next.Interfaces, func(name string) bool { return slices.Contains(implementers, name) }) {
			return false
		}
	}
	for _, f := range next.Fields {
		if !f.Optional && !slices.ContainsFunc(old.Fields, func(o connectors.Field) bool { return o.Name == f.Name && !o.Optional }) {
			return false
		}
	}
	return true
}

func (s *Store) Definitions(ctx context.Context, q connectors.Querier, ws string) ([]connectors.Definition, error) {
	list, err := List(ctx, q, ws)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Definition, 0, len(list))
	for _, i := range list {
		p := Package{Metadata: i.Metadata}
		d := p.Definition()
		if i.Status != "enabled" {
			d.Status = connectors.Planned
		}
		out = append(out, d)
	}
	return out, nil
}

func (s *Store) Resolve(ctx context.Context, q connectors.Querier, ws, id string) (connectors.Connector, error) {
	var data []byte
	var digest, status string
	err := q.QueryRow(ctx, `SELECT p.artifact,p.digest,i.status FROM connector_plugins i JOIN connector_plugin_packages p
		ON p.workspace_id=i.workspace_id AND p.digest=i.digest WHERE i.workspace_id=$1 AND i.connector=$2`, ws, id).Scan(&data, &digest, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if status != "enabled" {
		return nil, connectors.PluginPaused(id)
	}
	p, err := Validate(data)
	if err != nil || p.Digest != digest {
		return nil, errors.New("stored plugin package did not pass validation")
	}
	return s.Runtime.connector(p, func(ctx context.Context) error {
		var enabled bool
		err := s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM connector_plugins WHERE workspace_id=$1 AND connector=$2 AND status='enabled' AND digest=$3)`, ws, id, digest).Scan(&enabled)
		if err != nil {
			return err
		}
		if !enabled {
			return connectors.PluginPaused(id)
		}
		return nil
	})
}

func IsID(id string) bool { return strings.HasPrefix(id, "plugin_") }

// ResolveVersion opens an approved version of an enabled connector for a
// queued operation. The operation's contract cannot change while it waits.
func (s *Store) ResolveVersion(ctx context.Context, ws, id, digest string) (connectors.Connector, error) {
	admit := func(ctx context.Context) error {
		var active bool
		err := s.Pool.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM connector_plugins
			WHERE workspace_id=$1 AND connector=$2 AND status='enabled' AND digest=$3)`, ws, id, digest).Scan(&active)
		if err != nil {
			return err
		}
		if !active {
			return connectors.PluginVersionPaused(id, digest)
		}
		return nil
	}
	if err := admit(ctx); err != nil {
		return nil, err
	}
	return s.loadVersion(ctx, ws, id, digest, admit)
}

func (s *Store) loadVersion(ctx context.Context, ws, id, digest string, admit func(context.Context) error) (connectors.Connector, error) {
	var data []byte
	err := s.Pool.QueryRow(ctx, `SELECT artifact FROM connector_plugin_packages WHERE workspace_id=$1 AND connector=$2 AND digest=$3`, ws, id, digest).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	p, err := Validate(data)
	if err != nil || p.Digest != digest {
		return nil, invalid("stored plugin package did not pass validation")
	}
	return s.Runtime.connector(p, admit)
}

// DeleteUninstalledHooks runs only the teardown method of the version that
// owned the subscriptions. Re-enabling a plugin does not cancel its teardown.
func (s *Store) DeleteUninstalledHooks(ctx context.Context, ws, id, digest string, client *connectors.Client, creds connectors.Creds, ids []string) error {
	c, err := s.loadVersion(ctx, ws, id, digest, nil)
	if err != nil {
		return err
	}
	h, ok := connectors.As[connectors.HookRegistrar](c)
	if !ok {
		return invalid("the plugin does not implement webhook cleanup")
	}
	return h.DeleteHooks(ctx, client, creds, ids)
}
