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
	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"github.com/outflareai/outflare/engine/internal/support"
	"github.com/outflareai/outflare/engine/internal/track"
)

// A Worker exposes offset pages ordered by sender-supplied Date (not arrival)
// and has no envelope filter. Revisit the head and rotate through the tail;
// an old-dated or Bcc message is not discarded by a fabricated timestamp cursor.
const cfPageSize = 20
const cfBound = ` FROM cf_temp_mail_sync b JOIN mailboxes m ON m.id=b.mailbox_id
 JOIN integrations i ON i.id=b.integration_id AND i.workspace_id=m.workspace_id
 WHERE m.id=$1 AND m.workspace_id=$2 AND m.source='cf_temp_mail' AND m.status='active' AND NOT m.has_login
 AND m.integration_id=b.integration_id AND m.brand_id=b.brand_id AND m.email=b.recipient
 AND EXISTS (SELECT FROM cf_temp_mail_active_bindings v WHERE v.mailbox_id=m.id)`

// Domain names are case-insensitive. Do not case-fold local parts, strip tags,
// parse the display To header, or silently merge aliases.
func sameCFEnvelope(a, b string) bool {
	al, ad, ok := strings.Cut(a, "@")
	bl, bd, yes := strings.Cut(b, "@")
	return ok && yes && al != "" && ad != "" && al == bl && strings.EqualFold(ad, bd)
}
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
func (s *Syncer) syncCF(ctx context.Context, ws, id string) (int, error) {
	var integration, brand, recipient, origin string
	var tail int
	var version time.Time
	err := s.Pool.QueryRow(ctx, `SELECT i.id,b.brand_id,b.recipient,b.origin,b.next_page,i.updated_at`+cfBound, id, ws).Scan(&integration, &brand, &recipient, &origin, &tail, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		// Paused or deleted mailboxes need no further work. An otherwise active
		// binding whose connection moved should be visible in Mailboxes and
		// back off rather than quietly queuing on every scheduler sweep.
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
	if err == nil {
		next := 2
		for j, p := range []int{1, tail} {
			page, e := worker.List(ctx, op.Client, op.Creds, p, cfPageSize)
			if e != nil {
				err = e
				break
			}
			var details []cftempmail.Detail
			for _, it := range page.Items {
				if !sameCFEnvelope(it.Address, recipient) || !cfUUID(it.ID) {
					continue
				}
				var seen bool
				e = s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM inbound_messages WHERE integration_id=$1 AND external_id=$2 UNION ALL SELECT FROM cf_temp_mail_support_seen WHERE integration_id=$1 AND external_id=$2)`, integration, it.ID).Scan(&seen)
				if e != nil {
					break
				}
				if seen {
					continue
				}
				d, readErr := worker.Read(ctx, op.Client, op.Creds, it.ID)
				if errors.Is(readErr, cftempmail.ErrMissing) {
					continue
				}
				if readErr != nil {
					e = readErr
					break
				}
				if d.ID == it.ID && sameCFEnvelope(d.Address, recipient) && !d.ReceivedAt.IsZero() {
					if d.Text != nil {
						body := cfText(*d.Text, maxBody)
						d.Text = &body
					}
					details = append(details, d)
				}
			}
			if e != nil {
				err = e
				break
			}
			if j == 1 && p < page.TotalPages {
				next = p + 1
			}
			last := j == 1 || page.TotalPages < 2
			added := 0
			e = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
				// Serialize with connection/brand edits and mailbox pause/delete. Do not
				// store a fetched body after its credential, owner or mapping changed.
				var purpose string
				err := tx.QueryRow(ctx, `SELECT m.purpose`+cfBound+` AND i.updated_at=$3 AND b.next_page=$4 FOR UPDATE OF b,m,i`, id, ws, version, tail).Scan(&purpose)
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
							FromName: cfText(name, 1024), To: recipient, Subject: cfText(d.Subject, 4096), Body: body, Received: d.ReceivedAt})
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
				if last {
					if _, e := tx.Exec(ctx, `UPDATE cf_temp_mail_sync SET next_page=$2 WHERE mailbox_id=$1`, id, next); e != nil {
						return e
					}
					if _, e := tx.Exec(ctx, `UPDATE mailboxes SET last_synced_at=now(), sync_error=NULL,sync_failures=0 WHERE id=$1`, id); e != nil {
						return e
					}
				}
				return nil
			})
			if errors.Is(e, pgx.ErrNoRows) {
				return imported, nil
			}
			if e != nil {
				return imported, e
			}
			imported += added
			if last {
				break
			}
		}
	}
	if err != nil {
		reason := "Could not sync CF Temp Mail. Check the Worker and its brand/recipient binding."
		_, e := s.Pool.Exec(ctx, `UPDATE mailboxes SET last_synced_at=now(),sync_failures=sync_failures+1,sync_error=$3 WHERE id=$1 AND workspace_id=$2 AND status='active' AND source='cf_temp_mail'`, id, ws, reason)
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
