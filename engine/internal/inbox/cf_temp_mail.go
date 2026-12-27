package inbox

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"github.com/outflareai/outflare/engine/internal/support"
	"github.com/outflareai/outflare/engine/internal/track"
)

// Modern Workers expose stable keyset pagination for the bound To address.
// Bound every sweep to two pages.
const cfPageSize = 20
const cfBound = ` FROM cf_temp_mail_sync b JOIN mailboxes m ON m.id=b.mailbox_id
 JOIN integrations i ON i.id=b.integration_id AND i.workspace_id=m.workspace_id
 WHERE m.id=$1 AND m.workspace_id=$2 AND m.source='cf_temp_mail' AND m.status='active' AND NOT m.has_login
 AND m.integration_id=b.integration_id AND m.brand_id=b.brand_id AND m.email=b.recipient
 AND EXISTS (SELECT FROM cf_temp_mail_active_bindings v WHERE v.mailbox_id=m.id)`

func cfText(s string, n int) string {
	s = strings.ReplaceAll(s, "\x00", "")
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
func cfUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
		} else if !((c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || (c >= '0' && c <= '9')) {
			return false
		}
	}
	return true
}

// A current Worker records the DB's reception time, not the sender's Date.
// Do not advance from the maximum timestamp of any message (old mail could
// be future-dated). The completed scan's first request bounds its watermark;
// overlap covers clock granularity and short delays in visibility.
const cfOverlap = 5 * time.Minute

type cfScan struct {
	since    *time.Time
	cursor   string
	anchor   *time.Time
	revision int64
}

func cfAnchor(start time.Time, server time.Time) *time.Time {
	if server.IsZero() {
		return nil
	}
	// Date resolution is seconds; subtract the full elapsed time so this
	// anchor cannot be later than the start of the Worker request.
	earliest := server.Add(-time.Since(start))
	if start.Before(earliest) {
		earliest = start
	}
	return &earliest
}

func (st *cfScan) advance(page cftempmail.Page, anchor *time.Time) {
	if page.HasMore {
		st.cursor, st.anchor = page.NextCursor, anchor
		return
	}
	if anchor != nil {
		lower := anchor.Add(-cfOverlap).UTC().Truncate(time.Millisecond)
		if st.since == nil || lower.After(*st.since) {
			st.since = &lower
		}
	}
	st.cursor, st.anchor = "", nil
}

func (s *Syncer) syncCF(ctx context.Context, ws, id string) (int, error) {
	var integration, brand, recipient, origin string
	var st cfScan
	var version time.Time
	err := s.Pool.QueryRow(ctx, `SELECT i.id,b.brand_id,b.recipient,b.origin,b.scan_since,b.scan_cursor,b.scan_started_at,b.sync_revision,i.updated_at`+cfBound, id, ws).Scan(&integration, &brand, &recipient, &origin, &st.since, &st.cursor, &st.anchor, &st.revision, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		// Paused or deleted mailboxes need no further work. An otherwise active
		// binding whose connection moved should be visible in Mailboxes and back off.
		_, err = s.Pool.Exec(ctx, `UPDATE mailboxes SET last_synced_at=now(),sync_error='The Worker is no longer connected to this brand; review the recipient binding.',sync_failures=sync_failures+1 WHERE id=$1 AND workspace_id=$2 AND source='cf_temp_mail' AND status='active'`, id, ws)
		return 0, err
	}
	if err != nil {
		return 0, err
	}
	if s.Connectors == nil {
		return 0, errors.New("CF Temp Mail connector store unavailable")
	}
	op, err := s.Connectors.Open(ctx, s.Pool, ws, integration)
	if err == nil && (!op.Integration.UpdatedAt.Equal(version) || op.Creds["origin"] != origin) {
		err = errors.New("connection no longer matches the recipient binding")
	}
	worker := cftempmail.Connector{}
	imported := 0

	// Save a page's imported messages, dedupe records and progress together.
	// A concurrent sweep can never overwrite its successor's cursor.
	save := func(page cftempmail.Page, next cfScan, last bool) error {
		details, err := s.cfDetails(ctx, op.Client, op.Creds, integration, recipient, page)
		if err != nil {
			return err
		}
		added, err := s.cfSavePage(ctx, ws, id, integration, brand, recipient, version, st.revision, next, details, last)
		if err != nil {
			return err
		}
		imported += added
		next.revision = st.revision + 1
		st = next
		return nil
	}
	syncPages := func() error {
		start := time.Now()
		head, e := worker.ListIncremental(ctx, op.Client, op.Creds, recipient, st.since, "", cfPageSize)
		if e != nil {
			return e
		}

		// Always revisit the newest page before resuming an unfinished scan.
		// Only a new scan may adopt the head cursor: replacing an unfinished
		// one would strand older rows under a constant arrival stream.
		next := st
		if st.cursor == "" {
			next.advance(head, cfAnchor(start, head.ServerTime))
		}
		if e = save(head, next, next.cursor == ""); e != nil || st.cursor == "" {
			return e
		}

		page, e := worker.ListIncremental(ctx, op.Client, op.Creds, recipient, st.since, st.cursor, cfPageSize)
		if e != nil {
			return e
		}
		if page.HasMore && page.NextCursor == st.cursor {
			return errors.New("Worker inbox cursor did not advance")
		}
		next = st
		next.advance(page, st.anchor)
		return save(page, next, true)
	}
	if err == nil {
		err = syncPages()
	}
	if errors.Is(err, pgx.ErrNoRows) {
		// Connection or scan changed while fetching; a newer sweep owns progress.
		return imported, nil
	}
	if err != nil {
		reason := "Could not sync CF Temp Mail. Check the Worker and its brand/recipient binding."
		if errors.Is(err, cftempmail.ErrIncompatibleList) {
			reason = "This Worker needs the current CF Temp Mail receiving API. Upgrade it and try again."
		}
		// Don't write stale failure state over a successful concurrent sweep.
		_, e := s.Pool.Exec(ctx, `UPDATE mailboxes SET last_synced_at=now(),sync_failures=sync_failures+1,sync_error=$3 WHERE id=$1 AND workspace_id=$2 AND status='active' AND source='cf_temp_mail' AND EXISTS (SELECT FROM cf_temp_mail_sync b JOIN integrations i ON i.id=b.integration_id WHERE b.mailbox_id=$1 AND b.sync_revision=$4 AND i.updated_at=$5)`, id, ws, reason, st.revision, version)
		if e != nil {
			return imported, e
		}
		return imported, fmt.Errorf("%s: %w", reason, err)
	}
	if imported > 0 {
		track.Emit(ctx, track.Event{Name: "inbox.cf_temp_mail_synced", WorkspaceID: ws, ActorType: "system", Surface: "job", Outcome: track.Success, Props: map[string]any{"mailbox_id": id, "count": imported}})
	}
	return imported, nil
}

func (s *Syncer) cfDetails(ctx context.Context, cl *connectors.Client, creds connectors.Creds, integration, recipient string, page cftempmail.Page) ([]cftempmail.Detail, error) {
	worker := cftempmail.Connector{}
	var details []cftempmail.Detail
	for _, it := range page.Items {
		if it.To != recipient || !cfUUID(it.ID) {
			continue
		}
		var seen bool
		if err := s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM inbound_messages WHERE integration_id=$1 AND external_id=$2 UNION ALL SELECT FROM cf_temp_mail_support_seen WHERE integration_id=$1 AND external_id=$2)`, integration, it.ID).Scan(&seen); err != nil {
			return nil, err
		}
		if seen {
			continue
		}
		d, err := worker.Read(ctx, cl, creds, it.ID)
		if errors.Is(err, cftempmail.ErrMissing) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if d.ID != it.ID || d.To != recipient || d.ReceivedAt.IsZero() {
			continue
		}
		if d.Text != nil {
			body := cfText(*d.Text, maxBody)
			d.Text = &body
		}
		details = append(details, d)
	}
	return details, nil
}

func (s *Syncer) cfSavePage(ctx context.Context, ws, id, integration, brand, recipient string, version time.Time, revision int64, next cfScan, details []cftempmail.Detail, last bool) (int, error) {
	added := 0
	e := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// Serialize with connection/brand edits and mailbox pause/delete.
		var purpose string
		var canSend bool
		err := tx.QueryRow(ctx, `SELECT m.purpose,b.send_enabled`+cfBound+` AND i.updated_at=$3 AND b.sync_revision=$4 FOR UPDATE OF b,m,i`, id, ws, version, revision).Scan(&purpose, &canSend)
		if err != nil {
			return err
		}
		for _, d := range details {
			sender, name := d.Sender, ""
			if a, e := mail.ParseAddress(d.Sender); e == nil {
				sender, name = a.Address, a.Name
			}
			body := ""
			if d.Text != nil {
				body = *d.Text
			}
			if purpose == support.PurposeSupport {
				// The mailbox lock serializes this with concurrent syncs and switches.
				tag, err := tx.Exec(ctx, `INSERT INTO cf_temp_mail_support_seen(integration_id,external_id)
                            SELECT $1,$2 WHERE NOT EXISTS (SELECT FROM inbound_messages WHERE integration_id=$1 AND external_id=$2)
                            ON CONFLICT DO NOTHING`, integration, d.ID)
				if err != nil {
					return err
				}
				if tag.RowsAffected() == 0 {
					continue
				}
				_, err = support.Intake(ctx, tx, support.Email{WorkspaceID: ws, BrandID: &brand, MailboxID: id, From: cfText(sender, 1024),
					FromName: cfText(name, 1024), To: recipient, Subject: cfText(d.Subject, 4096), Body: body, Received: d.ReceivedAt,
					MessageID: d.MessageID, InReplyTo: d.InReplyTo, References: d.References, ReplyTo: d.ReplyTo,
					RequireThreadHeaders: canSend || d.InReplyTo != "" || len(d.References) > 0})
				if err != nil {
					return err
				}
				added++
				continue
			}
			tag, e := tx.Exec(ctx, `INSERT INTO inbound_messages(workspace_id,brand_id,mailbox_id,uidvalidity,uid,from_email,from_name,to_email,subject,body,kind,read,received_at,source,integration_id,external_id)
      VALUES($1,$2,$3,0,nextval('inbound_external_uid_seq'),$4,$5,$6,$7,$8,'other',$9,$10,'cf_temp_mail',$11,$12)
      ON CONFLICT(integration_id,external_id) WHERE external_id IS NOT NULL DO NOTHING`,
				ws, brand, id, cfText(sender, 1024), cfText(name, 1024), recipient, cfText(d.Subject, 4096), cfText(body, maxBody), d.IsRead, d.ReceivedAt, integration, d.ID)
			if e != nil {
				return e
			}
			added += int(tag.RowsAffected())
		}
		if _, err = tx.Exec(ctx, `UPDATE cf_temp_mail_sync SET scan_since=$2,scan_cursor=$3,scan_started_at=$4,sync_revision=sync_revision+1 WHERE mailbox_id=$1`, id, next.since, next.cursor, next.anchor); err != nil {
			return err
		}
		if last {
			if _, err = tx.Exec(ctx, `UPDATE mailboxes SET last_synced_at=now(),sync_error=NULL,sync_failures=0 WHERE id=$1`, id); err != nil {
				return err
			}
		}
		return nil
	})
	if e != nil {
		return 0, e
	}
	return added, nil
}
