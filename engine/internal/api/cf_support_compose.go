package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode/utf16"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"github.com/outflareai/outflare/engine/internal/customers"
	"github.com/outflareai/outflare/engine/internal/policy"
	"github.com/outflareai/outflare/engine/internal/support"
)

// startSupportEmail opens a one-to-one service conversation, not a CRM import
// or outreach send. The caller chooses an already-authorized brand mailbox;
// there is no fallback to a different sender. Everything through enqueue is
// atomic and an exact browser/API retry returns the original message.
func (s *Server) startSupportEmail(w http.ResponseWriter, r *http.Request) {
	var req struct {
		MailboxID string `json:"mailbox_id"`
		To        string `json:"to"`
		Subject   string `json:"subject"`
		Body      string `json:"body"`
		RequestID string `json:"request_id"`
	}
	if !decode(w, r, &req) || !supportBody(w, r, req.Body) {
		return
	}
	req.MailboxID, req.RequestID = strings.ToLower(req.MailboxID), strings.ToLower(req.RequestID)
	req.To = strings.ToLower(strings.TrimSpace(req.To))
	if !validUUID(req.MailboxID) || !validUUID(req.RequestID) || !cftempmail.ValidAddress(req.To) {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "provide a mailbox ID, a request UUID and one complete recipient address")
		return
	}
	if strings.TrimSpace(req.Subject) == "" || len(utf16.Encode([]rune(req.Subject))) > 255 || strings.ContainsRune(req.Body, 0) ||
		strings.IndexFunc(req.Subject, func(c rune) bool { return c < 0x20 || c == 0x7f }) != -1 {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "provide a single-line subject of up to 255 characters and a plain-text body")
		return
	}
	req.Subject = strings.TrimSpace(req.Subject)
	payload, _ := json.Marshal([4]string{req.MailboxID, req.To, req.Subject, req.Body})
	sum := sha256.Sum256(payload)
	fingerprint := hex.EncodeToString(sum[:])
	ctx := r.Context()
	a := accessFrom(ctx)
	var conv, mid string
	errMismatch := errors.New("changed request")
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Serialize this one id only, including simultaneous first submissions.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, a.WorkspaceID+":"+a.Brand+":"+req.RequestID); err != nil {
			return err
		}
		var stored string
		err := tx.QueryRow(ctx, `SELECT c.id::text,c.cf_compose_fingerprint,m.id::text FROM support_conversations c
			JOIN LATERAL (SELECT id FROM support_messages WHERE conversation_id=c.id AND kind='out' ORDER BY created_at,id LIMIT 1) m ON true
			WHERE c.workspace_id=$1 AND c.brand_id=$2 AND c.cf_compose_request_id=$3`, a.WorkspaceID, a.Brand, req.RequestID).Scan(&conv, &stored, &mid)
		if err == nil {
			if stored != fingerprint {
				return errMismatch
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var from, fromName string
		err = tx.QueryRow(ctx, `SELECT mb.email,mb.display_name FROM cf_temp_mail_active_senders v JOIN mailboxes mb ON mb.id=v.mailbox_id
			WHERE v.workspace_id=$1 AND v.brand_id=$2 AND v.mailbox_id=$3`, a.WorkspaceID, a.Brand, req.MailboxID).Scan(&from, &fromName)
		if errors.Is(err, pgx.ErrNoRows) {
			return support.ErrBlocked{Reason: "select a CF Temp Mail support mailbox enabled for sending in this brand"}
		}
		if err != nil {
			return err
		}
		// A prospect in the sales database is not a customer. An earlier
		// inbound conversation (including a chat) also establishes contact.
		// Older widget contacts could have been filed under the workspace’s first
		// brand: a support-sourced record alone is not proof for that brand.
		var known bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM records WHERE id=outflare_brand_person_with_email($2,$3)
			AND workspace_id=$1 AND brand_id=$2 AND origin='first_party' AND acquired_via <> 'support')
			OR EXISTS(SELECT FROM support_conversations c WHERE c.workspace_id=$1 AND c.brand_id=$2 AND lower(c.contact_email)=$3
			AND EXISTS(SELECT FROM support_messages m WHERE m.conversation_id=c.id AND m.kind='in'))`, a.WorkspaceID, a.Brand, req.To).Scan(&known); err != nil {
			return err
		}
		if !known {
			return support.ErrBlocked{Reason: "use a first-party customer of this brand or someone who has already contacted its Support; prospect outreach is not supported here"}
		}
		decisions, err := policy.CheckPurposeIn(ctx, tx, a.WorkspaceID, a.Brand, policy.PurposeTransactional, []string{req.To})
		if err != nil {
			return err
		}
		if !decisions[0].Allowed {
			return support.ErrBlocked{Reason: "this address can't be emailed: " + strings.Join(decisions[0].Reasons, ", ")}
		}
		people, err := customers.EnsurePeopleIn(ctx, tx, a.WorkspaceID, a.Brand, "first_party", "support", []customers.Person{{Email: req.To}})
		if err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO support_conversations(workspace_id,brand_id,mailbox_id,record_id,
			subject,contact_email,status,last_from,unread,first_reply_at,cf_compose_request_id,cf_compose_fingerprint,cf_reply_address_known)
			VALUES($1,$2,$3,$4,$5,$6,'pending','team',false,now(),$7,$8,true) RETURNING id::text`,
			a.WorkspaceID, a.Brand, req.MailboxID, people[req.To], req.Subject, req.To, req.RequestID, fingerprint).Scan(&conv); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO support_messages(workspace_id,conversation_id,kind,record_id,author_id,
			from_email,from_name,to_email,subject,body,status,mailbox_id)
			VALUES($1,$2,'out',$3,$4,$5,$6,$7,$8,$9,'sending',$10) RETURNING id::text`,
			a.WorkspaceID, conv, people[req.To], nilIfEmpty(a.UserID), from, fromName, req.To, req.Subject, req.Body, req.MailboxID).Scan(&mid); err != nil {
			return err
		}
		if err := support.Clock(ctx, tx, conv); err != nil {
			return err
		}
		if err := support.EnqueueMailboxSend(ctx, tx, a.WorkspaceID, mid); err != nil {
			return err
		}
		return record(ctx, tx, &a.principal, a.WorkspaceID, "support.email_started", "support_conversation", conv, map[string]any{"mailbox_id": req.MailboxID, "message_id": mid})
	})
	if errors.Is(err, errMismatch) {
		writeError(w, r, http.StatusConflict, "idempotency_conflict", "the request ID was already used for a different email")
		return
	}
	if s.supportError(w, r, err) {
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"conversation_id": conv, "message_id": mid})
}
