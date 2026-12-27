// CF Temp Mail is a transactional Support transport, not an SMTP account and
// never a cold-email capability. The mailbox binding is explicit and revocable.
package support

import (
	"context"
	"errors"
	"strings"
	"unicode"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"github.com/outflareai/outflare/engine/internal/jobs"
)

type sendJob struct {
	MessageID       string `json:"message_id"`
	CFIntegrationID string `json:"cf_integration_id,omitempty"`
	CFOrigin        string `json:"cf_origin,omitempty"`
	CFGrantID       string `json:"cf_grant_id,omitempty"`
}

const cfDraftOnly = "CF Temp Mail Support email requires an approved reply. Review and send this draft."

const cfBlocked = "CF Temp Mail sending is not enabled for this Support address. Check its Worker connection and sender grant."

// EnqueueMailboxSend pins the authorized transport for a stored Support email.
// The row already contains the exact From, To, body, subject and thread that the
// user approved. Neither these nor the target Worker is chosen again on retry.
func EnqueueMailboxSend(ctx context.Context, tx pgx.Tx, ws, id string) error {
	p := sendJob{MessageID: id}
	var source string
	err := tx.QueryRow(ctx, `SELECT mb.source, COALESCE(v.integration_id::text,''), COALESCE(v.origin,''), COALESCE(v.grant_id::text,'')
		FROM support_messages sm JOIN support_conversations c ON c.id=sm.conversation_id AND c.workspace_id=sm.workspace_id
		JOIN mailboxes mb ON mb.id=sm.mailbox_id AND mb.workspace_id=sm.workspace_id
		LEFT JOIN cf_temp_mail_active_senders v ON v.mailbox_id=mb.id AND v.workspace_id=sm.workspace_id
		  AND v.brand_id=c.brand_id AND v.recipient=sm.from_email
		WHERE sm.id=$1 AND sm.workspace_id=$2 AND sm.kind='out' AND sm.status='sending'`, id, ws).
		Scan(&source, &p.CFIntegrationID, &p.CFOrigin, &p.CFGrantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrBlocked{BlockedNoMailbox}
	}
	if err != nil {
		return err
	}
	if source == cftempmail.ID && (p.CFIntegrationID == "" || p.CFGrantID == "") {
		return ErrBlocked{cfBlocked}
	}
	_, err = jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: JobSend, WorkspaceID: &ws, Payload: p,
		IdempotencyKey: "support-send:" + id, MaxAttempts: 5})
	return err
}

// beginCFAttempt returns whether a previous execution may have submitted this
// message. The one autocommitted statement both records a first attempt and
// serializes that observation with another worker recovering the same job.
func (s *Sender) beginCFAttempt(ctx context.Context, ws, id string) (bool, error) {
	var previouslyStarted bool
	err := s.Pool.QueryRow(ctx, `WITH target AS (
		SELECT id, cf_send_attempted FROM support_messages
		WHERE id=$1 AND workspace_id=$2 AND kind='out' AND status='sending' FOR UPDATE
	)
	UPDATE support_messages m SET cf_send_attempted=true FROM target WHERE m.id=target.id
	RETURNING target.cf_send_attempted`, id, ws).Scan(&previouslyStarted)
	return previouslyStarted, err
}

// Recheck the grant immediately before the external side effect. A short
// shared lock on its binding, integration and mailbox serializes dispatch
// against edits/revocation; an obsolete job cannot reuse a different Worker.
func (s *Sender) sendCF(ctx context.Context, ws, conv, box string, p sendJob, msg cftempmail.SendRequest) (cftempmail.Receipt, error) {
	var receipt cftempmail.Receipt
	// Existing inbox subjects (and display names) can be longer than the
	// Worker's limits. Prefixing "Re: " must not make a valid reply unsendable.
	msg.Subject = cfHeader(msg.Subject, 255)
	msg.FromName = cfHeader(msg.FromName, 128)
	if s.Connectors == nil || p.CFGrantID == "" {
		return receipt, ErrBlocked{cfBlocked}
	}
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		var origin string
		err := tx.QueryRow(ctx, `SELECT v.origin FROM cf_temp_mail_active_senders v
			JOIN support_conversations c ON c.id=$2 AND c.workspace_id=v.workspace_id AND c.brand_id=v.brand_id
			WHERE v.workspace_id=$1 AND v.mailbox_id=$3 AND v.integration_id=$4 AND v.origin=$5 AND v.recipient=$6 AND v.grant_id::text=$7
			FOR SHARE OF v,c`, ws, conv, box, p.CFIntegrationID, p.CFOrigin, msg.From, p.CFGrantID).Scan(&origin)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrBlocked{cfBlocked}
		}
		if err != nil {
			return err
		}
		i, creds, err := s.Connectors.Load(ctx, tx, ws, p.CFIntegrationID)
		if err != nil {
			return err
		}
		if i.Connector != cftempmail.ID || creds["origin"] != origin || creds["send_key"] == "" {
			return ErrBlocked{cfBlocked}
		}
		receipt, err = (cftempmail.Connector{}).Send(ctx, s.Connectors.Client, creds, "outflare-support:"+p.MessageID, msg)
		return err
	})
	return receipt, err
}

// The Worker measures header field lengths as JavaScript UTF-16 code units.
// Strip control characters and keep whole Unicode characters at the boundary.
func cfHeader(s string, limit int) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			r = ' '
		}
		cost := 1
		if r > 0xffff {
			cost = 2
		}
		if cost > limit {
			break
		}
		b.WriteRune(r)
		limit -= cost
	}
	return strings.TrimSpace(b.String())
}
