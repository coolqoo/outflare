package api

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/audit"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/metrics"
	"github.com/outflareai/outflare/engine/internal/retry"
	"github.com/outflareai/outflare/engine/internal/sociallinks"
	"github.com/outflareai/outflare/engine/internal/track"
)

// Reading social accounts: each connection that reaches pages or profiles
// (X, LinkedIn, or a page reader for the public profiles in brand links)
// is read on a schedule. A sync finds the accounts it
// reaches, then reads each one's followers and its own recent posts, and
// keeps a row per account per day and a snapshot per post per read.

const (
	jobSocialSync = "social.sync"

	// How far back a sync reads an account's own posts, and how many.
	// X bills each post read to the workspace's own developer account, so
	// this stays small: a week of posts, read once a day.
	socialPostsWindow = 7 * 24 * time.Hour
	socialPostsLimit  = 50
)

// socialSyncEvery is how often an account is read, by channel. X is read
// once a day to keep the workspace's X bill small; LinkedIn is free.
var socialSyncEvery = map[string]time.Duration{"x": 24 * time.Hour, "linkedin": 12 * time.Hour}

func socialSyncInterval(channel string) time.Duration {
	if d, ok := socialSyncEvery[channel]; ok {
		return d
	}
	return 24 * time.Hour
}

func (s *Server) registerSocialAccountJobs(q *jobs.Queue) {
	q.Handle(jobSocialSync, s.socialSyncJob)
}

// watchSocialConnections reads a new connection that reaches accounts
// straight away.
func (s *Server) watchSocialConnections() {
	if s.integrations == nil {
		return
	}
	s.integrations.OnConnect = append(s.integrations.OnConnect, func(ctx context.Context, tx pgx.Tx, i connectors.Integration) error {
		c, err := s.integrations.Resolve(ctx, tx, i.WorkspaceID, i.Connector)
		if err != nil {
			return err
		}
		if c == nil {
			return nil
		}
		d := c.Definition()
		_, metrics := connectors.As[connectors.SocialMetrics](c)
		_, pages := connectors.As[connectors.PageFetcher](c)
		if (metrics && d.Has(connectors.CapSocialMetrics)) || (pages && d.Has(connectors.CapCrawlFetch)) {
			return enqueueSocialSync(ctx, tx, i.WorkspaceID, i.ID, "connected")
		}
		return nil
	})
}

// enqueueSocialSync queues a sync of one connection; key keeps it to one
// per moment.
func enqueueSocialSync(ctx context.Context, tx pgx.Tx, ws, integrationID, key string) error {
	_, err := jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: jobSocialSync, WorkspaceID: &ws, Payload: map[string]string{"integration_id": integrationID},
		IdempotencyKey: "social.sync:" + integrationID + ":" + key, MaxAttempts: 3})
	return err
}

// socialMetricsConnectors are the connector ids that reach accounts, and
// of those the page readers, which read the public profiles in brand links.
func (s *Server) socialMetricsConnectors() (all, readers []string) {
	if s.integrations == nil || s.integrations.Registry == nil {
		return nil, nil
	}
	for _, d := range s.integrations.Registry.All() {
		if d.Has(connectors.CapSocialMetrics) || d.Has(connectors.CapCrawlFetch) {
			all = append(all, d.ID)
		}
		if d.Has(connectors.CapCrawlFetch) && !d.Has(connectors.CapSocialMetrics) {
			readers = append(readers, d.ID)
		}
	}
	return all, readers
}

// Both the recurring and manual syncs use the installation in the
// connection's workspace to select the social readers.
const socialSyncConnections = `WITH social_connections AS (
	SELECT i.id, i.workspace_id, COALESCE(p.social_metrics,false) AS plugin_metrics,(i.connector = ANY($2)
		OR (COALESCE(p.social_pages, false) AND NOT COALESCE(p.social_metrics, false))) AS page_reader
	FROM integrations i
	LEFT JOIN LATERAL (
		SELECT pp.metadata->'interfaces' ?| $3 AND pp.metadata->'capabilities' ? 'social.metrics' AS social_metrics,
		       pp.metadata->'interfaces' ?| $4 AND pp.metadata->'capabilities' ? 'crawl.fetch' AS social_pages
		FROM connector_plugins pi
		JOIN connector_plugin_packages pp ON pp.workspace_id = pi.workspace_id AND pp.digest = pi.digest
		WHERE pi.workspace_id = i.workspace_id AND pi.connector = i.connector AND pi.status = 'enabled'
	) p ON true
	WHERE i.status = 'connected' AND (i.connector = ANY($1) OR p.social_metrics OR p.social_pages)
)`

func (s *Server) socialSyncArgs() []any {
	ids, readers := s.socialMetricsConnectors()
	return []any{ids, readers, connectors.PluginImplementers("SocialMetrics"), connectors.PluginImplementers("PageFetcher")}
}

// QueueDueSocialSyncs queues a sync for each connection with an account
// that is due (every hour, so a failed read is tried again the same day),
// for each connection with no accounts yet (twice a day), and
// for each page reader in a workspace whose brands link to a profile (every
// hour, so a profile no read has started for yet, such as one linked
// before its channel could be read, starts within the hour; a sync reads
// only the accounts that are due, so this costs no reads), and reports how
// many it queued.
func (s *Server) QueueDueSocialSyncs(ctx context.Context) (int, error) {
	if s.integrations == nil {
		return 0, nil
	}
	bucket := strconv.FormatInt(time.Now().Unix()/(12*3600), 10)
	hour := "h" + strconv.FormatInt(time.Now().Unix()/3600, 10)
	n := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, socialSyncConnections+`
			SELECT DISTINCT a.workspace_id::text, a.integration_id::text, true FROM social_accounts a
			JOIN social_connections i ON i.id = a.integration_id AND i.workspace_id = a.workspace_id
			WHERE a.status = 'active' AND a.next_sync_at <= now()
			UNION
			SELECT i.workspace_id::text, i.id::text, false FROM social_connections i
			WHERE NOT EXISTS (SELECT 1 FROM social_accounts a WHERE a.workspace_id = i.workspace_id AND a.integration_id = i.id)
             OR (i.plugin_metrics AND EXISTS (SELECT 1 FROM social_accounts a WHERE a.workspace_id=i.workspace_id AND a.integration_id=i.id AND a.status='disconnected')
                 AND NOT EXISTS (SELECT 1 FROM social_accounts a WHERE a.workspace_id=i.workspace_id AND a.integration_id=i.id AND a.status='active'))
            UNION
			SELECT i.workspace_id::text, i.id::text, true FROM social_connections i
			WHERE i.page_reader
			  AND EXISTS (SELECT 1 FROM brands b, jsonb_array_elements(b.links) l
				WHERE b.workspace_id = i.workspace_id AND b.status = 'active' AND l->>'kind' = ANY($5))
			LIMIT 500`, append(s.socialSyncArgs(), sociallinks.PublicKinds)...)
		if err != nil {
			return err
		}
		type due struct {
			ws, id string
			hourly bool
		}
		var list []due
		var d due
		if _, err := pgx.ForEachRow(rows, []any{&d.ws, &d.id, &d.hourly}, func() error { list = append(list, d); return nil }); err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, d := range list {
			key := bucket
			if d.hourly {
				key = hour
			}
			if seen[d.id+key] {
				continue
			}
			seen[d.id+key] = true
			if err := enqueueSocialSync(ctx, tx, d.ws, d.id, key); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, err
}

func (s *Server) socialSyncJob(ctx context.Context, job jobs.Job) error {
	ws, id, err := socialPayload(job, "integration_id")
	if err != nil {
		return err
	}
	return s.SyncSocialAccounts(ctx, ws, id)
}

// SyncSocialAccounts finds the accounts a connection reaches and reads the
// ones that are due. A failure is kept on the accounts and in the events;
// an outage is tried again by the accounts' own back-off, and the job
// itself fails only for what Outflare must fix (a read it couldn't save).
func (s *Server) SyncSocialAccounts(ctx context.Context, ws, integrationID string) error {
	if s.integrations == nil {
		return nil
	}
	start := time.Now()
	ev := track.Event{Name: "social_account.synced", WorkspaceID: ws, ActorType: "system", Surface: "job",
		Props: map[string]any{"integration_id": integrationID}}
	retryable := func(err error) bool {
		k := connectors.KindOf(err)
		return k == connectors.ErrUnavailable || k == connectors.ErrQuota
	}
	// failAll keeps a failure of the whole connection on its accounts; the
	// ones that were due are tried again the same day (retry.After), when
	// the hourly QueueDueSocialSyncs queues the connection again. So an
	// outage isn't handed back to the job queue as well, which would read
	// and record the same outage up to three times more: only a connection
	// with no accounts yet, which nothing else brings back within the
	// hour, is retried by the queue.
	failAll := func(err error) error {
		ev.Name = "social_account.sync_failed"
		code := readCode(err)
		tag, uerr := s.pool.Exec(ctx, `UPDATE social_accounts SET last_error = $3, last_error_code = $4, updated_at = now(),
			last_failed_at = CASE WHEN status = 'active' AND next_sync_at <= now() + interval '1 minute' THEN now() ELSE last_failed_at END,
			failures = CASE WHEN status = 'active' AND next_sync_at <= now() + interval '1 minute' THEN failures + 1 ELSE failures END,
			next_sync_at = CASE WHEN status = 'active' AND next_sync_at <= now() + interval '1 minute' THEN now() + `+retry.SQL("failures + 1")+` ELSE next_sync_at END
			WHERE workspace_id = $1 AND integration_id = $2`,
			ws, integrationID, truncate(err.Error(), 500), code)
		requeue := uerr == nil && retryable(err) && tag.RowsAffected() == 0
		ev.Props["will_retry"] = retryable(err)
		ev.Outcome = readEventOutcome(code)
		track.Fail(ctx, s.log, ev, code, err)
		if uerr != nil {
			return uerr
		}
		if requeue {
			return err
		}
		return nil
	}
	o, err := s.integrations.Open(ctx, s.pool, ws, integrationID)
	if errors.Is(err, connectors.ErrNotFound) {
		return nil
	}
	if errors.Is(err, connectors.ErrPluginPaused) {
		return err
	}
	if err != nil {
		return failAll(err)
	}
	d := o.Connector.Definition()
	ev.Props["connector"] = d.ID
	if m, ok := connectors.As[connectors.SocialMetrics](o.Connector); ok && d.Has(connectors.CapSocialMetrics) {
		found, err := m.SocialAccounts(ctx, o.Client, o.Creds)
		if errors.Is(err, connectors.ErrPluginPaused) {
			return err
		}
		if err != nil {
			_ = s.integrations.Checked(ctx, s.pool, ws, o.ID, nil, err)
			return failAll(err)
		}
		byChannel := map[string][]connectors.SocialAccount{}
		if plugins.IsID(d.ID) {
			for _, account := range found {
				if !slices.Contains(sociallinks.PublicKinds, account.Channel) {
					return failAll(connectors.Errf(connectors.ErrInvalid, "social metrics plugin returned an unsupported account channel"))
				}
				byChannel[account.Channel] = append(byChannel[account.Channel], account)
			}
			// Discoveries are a full snapshot. Disconnect accounts even
			// when an entire channel disappears from the next snapshot.
			rows, err := s.pool.Query(ctx, `SELECT DISTINCT channel FROM social_accounts WHERE workspace_id = $1 AND integration_id = $2`, ws, o.ID)
			if err != nil {
				return err
			}
			channels, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return err
			}
			for _, channel := range channels {
				if _, seen := byChannel[channel]; !seen {
					byChannel[channel] = nil
				}
			}
		} else {
			byChannel[d.ID] = found
		}
		for _, channel := range slices.Sorted(maps.Keys(byChannel)) {
			channelEvent := ev
			channelEvent.Props = maps.Clone(ev.Props)
			if err := s.syncSocialChannel(ctx, ws, o, channel, m, byChannel[channel], nil, channelEvent, start, failAll, retryable); err != nil {
				return err
			}
		}
		return nil
	}
	// A page reader reads the public profiles in brand links, channel by
	// channel.
	f, isFetcher := connectors.As[connectors.PageFetcher](o.Connector)
	if !isFetcher || !d.Has(connectors.CapCrawlFetch) {
		return nil
	}
	// One channel's outage (a slow page, Geonode busy) doesn't stop the
	// others: they are read, and the job is retried for what's left.
	var outage error
	for _, channel := range sociallinks.PublicKinds {
		accounts, brands, err := s.publicAccounts(ctx, ws, o.ID, channel)
		if err != nil {
			return err
		}
		if len(accounts) == 0 {
			// Nothing on this channel: only mark a removed link's account
			// disconnected, without an event a day per empty channel.
			if err := s.saveSocialAccounts(ctx, ws, o.ID, channel, nil, nil, false); err != nil {
				return err
			}
			continue
		}
		ev := track.Event{Name: ev.Name, WorkspaceID: ws, ActorType: "system", Surface: "job",
			Props: map[string]any{"integration_id": integrationID, "connector": ev.Props["connector"], "source": "public_page"}}
		if err := s.syncSocialChannel(ctx, ws, o, channel, publicProfiles{channel: channel, fetch: f, accounts: accounts}, accounts, brands, ev, start, failAll, retryable); err != nil {
			if !retryable(err) {
				return err
			}
			outage = err
		}
	}
	return outage
}

// syncSocialChannel saves the accounts a connection reaches on one channel
// and reads the ones that are due.
func (s *Server) syncSocialChannel(ctx context.Context, ws string, o *connectors.Opened, channel string, m connectors.SocialMetrics, found []connectors.SocialAccount, brands map[string]socialOwner,
	ev track.Event, start time.Time, failAll func(error) error, retryable func(error) bool) error {
	ev.Props["channel"] = channel
	if err := s.saveSocialAccounts(ctx, ws, o.ID, channel, found, brands, plugins.IsID(o.Integration.Connector) && brands == nil); err != nil {
		return err
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text, external_id, kind, handle, url, failures FROM social_accounts
		WHERE workspace_id = $1 AND integration_id = $2 AND channel = $3 AND status = 'active' AND next_sync_at <= now() + interval '1 minute'`, ws, o.ID, channel)
	if err != nil {
		return err
	}
	type acct struct {
		id       string
		a        connectors.SocialAccount
		failures int
	}
	var due []acct
	x := acct{a: connectors.SocialAccount{Channel: channel}}
	if _, err := pgx.ForEachRow(rows, []any{&x.id, &x.a.ExternalID, &x.a.Kind, &x.a.Handle, &x.a.URL, &x.failures}, func() error { due = append(due, x); return nil }); err != nil {
		return err
	}
	posts, synced := 0, 0
	var lastErr, broken error
	for _, d := range due {
		n, err := s.syncSocialAccount(ctx, ws, d.id, channel, m, o, d.a, d.failures)
		if errors.Is(err, connectors.ErrPluginPaused) {
			return err
		}
		if err != nil {
			metrics.SocialAccountRead(channel, readOutcome(readCode(err)))
			lastErr = err
			if errors.As(err, new(*socialSaveError)) {
				broken = err
			}
			if !retryable(err) {
				// One account refused (a page the person no longer
				// administers, a bot check): keep reading the others.
				continue
			}
			return failAll(err)
		}
		metrics.SocialAccountRead(channel, "success")
		posts += n
		synced++
	}
	ev.Props["accounts"], ev.Props["accounts_synced"], ev.Props["posts"] = len(found), synced, posts
	ev.Props["duration_ms"] = time.Since(start).Milliseconds()
	if lastErr != nil {
		ev.Name = "social_account.sync_failed"
		ev.Props["will_retry"] = retryable(lastErr)
		ev.Outcome = readEventOutcome(readCode(lastErr))
		track.Fail(ctx, s.log, ev, readCode(lastErr), lastErr)
		// A read Outflare couldn't save is its own to fix: the job fails
		// too, and shows in job.failed.
		return broken
	}
	track.Emit(ctx, ev)
	return nil
}

// saveSocialAccounts adds the accounts a connection reaches, refreshes
// their names, and marks the ones it no longer reaches disconnected.
// brands gives an account's brand by its external id, where its source
// knows it (a brand's own link); the others get the workspace's only brand.
func (s *Server) saveSocialAccounts(ctx context.Context, ws, integrationID, channel string, found []connectors.SocialAccount, brands map[string]socialOwner, scoped bool) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// A workspace with one brand gets its accounts on that brand.
		var brand *string
		if err := tx.QueryRow(ctx, `SELECT CASE WHEN count(*) = 1 THEN min(id::text) END FROM brands WHERE workspace_id = $1 AND status = 'active'`, ws).Scan(&brand); err != nil {
			return err
		}
		ext := make([]string, 0, len(found))
		for _, a := range found {
			brand := brand
			if scoped {
				// Owner first; otherwise retain an active, eligible per-account
				// assignment. A new split account needs one unambiguous brand.
				err := tx.QueryRow(ctx, `SELECT COALESCE(
                   (SELECT b.id::text FROM brands b WHERE b.id=i.brand_id AND b.workspace_id=i.workspace_id AND b.status='active'),
                   (SELECT b.id::text FROM social_accounts old JOIN brands b ON b.id=old.brand_id
                     WHERE old.workspace_id=i.workspace_id AND old.integration_id=i.id AND old.channel=$3 AND old.external_id=$4
                     AND b.workspace_id=i.workspace_id AND b.status='active' AND integration_serves(i,b.id)),
                   (SELECT min(b.id::text) FROM brands b WHERE b.workspace_id=i.workspace_id AND b.status='active' AND integration_serves(i,b.id)
                     AND ((SELECT count(*) FROM brands w WHERE w.workspace_id=i.workspace_id AND w.status='active')=1
                       OR (i.brand_kind='shared' AND cardinality(i.brand_ids)=1)) HAVING count(*)=1))
                   FROM integrations i WHERE i.workspace_id=$1 AND i.id=$2 FOR SHARE OF i`, ws, integrationID, channel, a.ExternalID).Scan(&brand)
				if err != nil {
					return err
				}
				if brand == nil {
					continue
				}
			}
			// A competitor's profile carries its competitor; the brand's
			// own carry none.
			var competitor *string
			if b, ok := brands[a.ExternalID]; ok {
				brand = &b.brand
				if b.competitor != "" {
					competitor = &b.competitor
				}
			}
			var id string
			var inserted bool
			err := tx.QueryRow(ctx, `
				INSERT INTO social_accounts (workspace_id, brand_id, channel, kind, integration_id, external_id, handle, name, url, avatar_url, competitor_id)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
				ON CONFLICT (workspace_id, channel, external_id) DO UPDATE SET
					integration_id = EXCLUDED.integration_id, kind = EXCLUDED.kind, handle = EXCLUDED.handle, competitor_id = EXCLUDED.competitor_id,
					brand_id = CASE WHEN EXCLUDED.competitor_id IS NOT NULL OR social_accounts.competitor_id IS NOT NULL THEN EXCLUDED.brand_id ELSE social_accounts.brand_id END,
					name = COALESCE(NULLIF(EXCLUDED.name, ''), social_accounts.name), url = EXCLUDED.url,
					avatar_url = COALESCE(NULLIF(EXCLUDED.avatar_url, ''), social_accounts.avatar_url),
					status = CASE WHEN social_accounts.status = 'disconnected' THEN 'active' ELSE social_accounts.status END,
					updated_at = now()
                WHERE NOT $12 OR (social_accounts.integration_id=EXCLUDED.integration_id AND social_accounts.brand_id=EXCLUDED.brand_id)
				RETURNING id::text, xmax = 0`,
				ws, brand, channel, a.Kind, integrationID, a.ExternalID, truncate(a.Handle, 200), truncate(a.Name, 300), truncate(a.URL, 500), truncate(a.AvatarURL, 1000), competitor, scoped).
				Scan(&id, &inserted)
			if scoped && errors.Is(err, pgx.ErrNoRows) {
				continue
			} // same external ID belongs to another account
			if err != nil {
				return err
			}
			ext = append(ext, a.ExternalID)
			if inserted {
				data := map[string]any{"channel": channel, "kind": a.Kind, "integration_id": integrationID}
				if competitor != nil {
					data["competitor_id"] = *competitor
				}
				if err := audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, ActorType: "system", Action: "social_account.added", TargetType: "social_account",
					TargetID: id, Data: data}); err != nil {
					return err
				}
			}
		}
		gone, err := tx.Query(ctx, `UPDATE social_accounts SET status = 'disconnected', updated_at = now()
			WHERE workspace_id = $1 AND integration_id = $2 AND channel = $4 AND status <> 'disconnected' AND (NOT $5 OR status<>'paused') AND NOT (external_id = ANY($3))
			RETURNING id::text`, ws, integrationID, ext, channel, scoped)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(gone, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, ActorType: "system", Action: "social_account.disconnected", TargetType: "social_account",
				TargetID: id, Data: map[string]any{"channel": channel, "integration_id": integrationID}}); err != nil {
				return err
			}
		}
		return nil
	})
}

// syncSocialAccount reads one account's counts and its own recent posts,
// and reports how many posts it read. A failed read is kept on the account
// and tried again the same day (retry.After), so its day has a count,
// unless only a person can fix it (a wrong address).
func (s *Server) syncSocialAccount(ctx context.Context, ws, id, channel string, m connectors.SocialMetrics, o *connectors.Opened, a connectors.SocialAccount, failures int) (int, error) {
	fail := func(err error) (int, error) {
		if errors.Is(err, connectors.ErrPluginPaused) {
			return 0, err
		}
		code := readCode(err)
		wait := retry.After(failures + 1)
		if waitsForPerson(code) {
			wait = socialSyncInterval(channel)
		}
		_, uerr := s.pool.Exec(ctx, `UPDATE social_accounts SET last_error = $3, last_error_code = $4, last_failed_at = now(), failures = failures + 1,
			next_sync_at = now() + make_interval(secs => $5), updated_at = now()
			WHERE workspace_id = $1 AND id = $2`,
			ws, id, truncate(err.Error(), 500), code, wait.Seconds())
		if uerr != nil {
			return 0, &socialSaveError{uerr}
		}
		return 0, err
	}
	st, err := m.SocialStats(ctx, o.Client, o.Creds, a)
	if err != nil {
		return fail(err)
	}
	posts, err := m.SocialPosts(ctx, o.Client, o.Creds, a, time.Now().Add(-socialPostsWindow), socialPostsLimit)
	if err != nil {
		return fail(err)
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE social_accounts SET followers = COALESCE($3, followers), following = COALESCE($4, following),
			posts = COALESCE($5, posts), last_synced_at = now(), last_error = NULL, last_error_code = NULL, failures = 0,
			next_sync_at = now() + make_interval(secs => $6),
			name = COALESCE(NULLIF($7, ''), name), avatar_url = COALESCE(NULLIF($8, ''), avatar_url), updated_at = now()
			WHERE workspace_id = $1 AND id = $2`, ws, id, st.Followers, st.Following, st.Posts, socialSyncInterval(channel).Seconds(),
			truncate(st.Name, 300), truncate(st.AvatarURL, 1000)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO social_account_days (workspace_id, account_id, day, followers, following, posts)
			VALUES ($1, $2, (now() AT TIME ZONE 'UTC')::date, $3, $4, $5)
			ON CONFLICT (account_id, day) DO UPDATE SET followers = COALESCE(EXCLUDED.followers, social_account_days.followers),
				following = COALESCE(EXCLUDED.following, social_account_days.following), posts = COALESCE(EXCLUDED.posts, social_account_days.posts),
				updated_at = now()`, ws, id, st.Followers, st.Following, st.Posts); err != nil {
			return err
		}
		for _, p := range posts {
			pm := p.Metrics
			var postID string
			if err := tx.QueryRow(ctx, `
				INSERT INTO social_posts (workspace_id, brand_id, account_id, channel, external_id, url, body, posted_at,
					impressions, likes, replies, reposts, quotes, bookmarks, clicks, metrics_at)
				SELECT $1, a.brand_id, a.id, a.channel, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, now()
				FROM social_accounts a WHERE a.workspace_id = $1 AND a.id = $2
				ON CONFLICT (account_id, external_id) DO UPDATE SET url = EXCLUDED.url, body = EXCLUDED.body,
					impressions = EXCLUDED.impressions, likes = EXCLUDED.likes, replies = EXCLUDED.replies, reposts = EXCLUDED.reposts,
					quotes = EXCLUDED.quotes, bookmarks = EXCLUDED.bookmarks, clicks = EXCLUDED.clicks, metrics_at = now(), updated_at = now()
				RETURNING id::text`,
				ws, id, p.ExternalID, truncate(p.URL, 1000), truncate(p.Body, 10000), p.PostedAt,
				pm.Impressions, pm.Likes, pm.Replies, pm.Reposts, pm.Quotes, pm.Bookmarks, pm.Clicks).Scan(&postID); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO social_post_snapshots (workspace_id, post_id, impressions, likes, replies, reposts, quotes, bookmarks, clicks)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING`,
				ws, postID, pm.Impressions, pm.Likes, pm.Replies, pm.Reposts, pm.Quotes, pm.Bookmarks, pm.Clicks); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fail(&socialSaveError{err})
	}
	return len(posts), nil
}

// socialSaveError is an account read that couldn't be saved: Outflare's
// side, not the channel's.
type socialSaveError struct{ err error }

func (e *socialSaveError) Error() string {
	return "saving a social account's read failed: " + e.err.Error()
}

// Unwrap gives an invalid connector error, so one account's failure
// doesn't stop the others or mark the connection down.
func (e *socialSaveError) Unwrap() []error {
	return []error{e.err, &readFailure{readSaveFailed, connectors.Errf(connectors.ErrInvalid, "%s", e.Error())}}
}
