package cftempmail

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"

	c "github.com/outflareai/outflare/engine/internal/connectors"
)

// SendRequest is the Worker's text-message contract. ReplyToID is a Worker
// inbox row id; it is an alternative to (not an RFC) InReplyTo/References.
type SendRequest struct {
	From       string   `json:"from"`
	FromName   string   `json:"fromName,omitempty"`
	To         []string `json:"to"`
	Subject    string   `json:"subject"`
	Text       string   `json:"text"`
	InReplyTo  string   `json:"inReplyTo,omitempty"`
	References []string `json:"references,omitempty"`
	ReplyToID  string   `json:"replyToId,omitempty"`
}

// Receipt.ID is the Worker submission id, ProviderID is an opaque provider
// receipt, and only MessageID may be used as an RFC threading header. Some
// providers accept mail without exposing its Message-ID.
type Receipt struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	ProviderID string `json:"providerId"`
	MessageID  string `json:"messageId"`
}

var (
	ErrSendUnknown = errors.New("Worker submission unconfirmed. Check the Worker’s Sent history before resending.")
	ErrSendPending = errors.New("Worker submission is still in progress. Check the Worker’s Sent history.")
)

// These bounds and grammars match the Worker. Never forward arbitrary
// header strings or treat an opaque receipt as a Message-ID.
const atom = "[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+"
const dotAtom = atom + "(?:\\." + atom + ")*"

var msgID = regexp.MustCompile("^<" + dotAtom + "@(?:" + dotAtom + "|\\[[A-Za-z0-9:.%-]+\\])>$")
var localPart = regexp.MustCompile("^" + dotAtom + "$")
var domainLabel = regexp.MustCompile("^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$")

// ValidAddress reports whether the Worker accepts this exact bare mailbox.
// Wildcard sender routes are never valid as From or To addresses.
func ValidAddress(address string) bool {
	local, domain, ok := strings.Cut(address, "@")
	if !ok || len(address) > 254 || len(local) > 64 || strings.Contains(local, "*") || !localPart.MatchString(local) || !strings.Contains(domain, ".") {
		return false
	}
	for _, label := range strings.Split(domain, ".") {
		if !domainLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func checkedID(id string) string {
	if len(id) <= 320 && msgID.MatchString(id) {
		return id
	}
	return ""
}

// Keep the most recent deduplicated IDs within the Worker's single-header
// limit, placing the immediate parent last even if it was already present.
func threadReferences(refs []string, parent string) []string {
	var result []string
	n := 0
	for i := len(refs); i >= 0; i-- {
		id := parent
		if i < len(refs) {
			id = refs[i]
		}
		if checkedID(id) == "" || slices.Contains(result, id) {
			continue
		}
		if len(result) > 0 {
			n++
		}
		n += len(id)
		if len(result) == 32 || n > 900 {
			break
		}
		result = append(result, id)
	}
	slices.Reverse(result)
	return result
}

// CanSend inspects the configured sender routes with the read credential. It
// never probes the send credential by submitting a message. Binding a
// wildcard Worker route still enables only this one exact Outflare address.
func (Connector) CanSend(ctx context.Context, cl *c.Client, creds c.Creds, address string) (bool, error) {
	if !ValidAddress(address) {
		return false, c.Errf(c.ErrInvalid, "Enter a single, complete sender address.")
	}
	if creds["send_key"] == "" {
		return false, nil
	}
	var config struct {
		Senders []string `json:"senders"`
	}
	if err := get(ctx, cl, creds, "/api/mail/config", &config); err != nil {
		if errors.Is(err, ErrMissing) {
			return false, c.Errf(c.ErrInvalid, "This Worker does not provide outbound mail settings.")
		}
		return false, err
	}
	if config.Senders == nil {
		return false, c.Errf(c.ErrUnavailable, "Unexpected Worker configuration format.")
	}
	_, domain, _ := strings.Cut(address, "@")
	for _, sender := range config.Senders {
		if strings.EqualFold(sender, address) || strings.EqualFold(sender, "*@"+domain) {
			return true, nil
		}
	}
	return false, nil
}

// Send performs one logical submission using a caller-persisted operation
// key. Repeating a check/recovery must use the same key and same payload.
// Timeouts, malformed receipts and unknown provider outcomes are never proof
// the message was not sent. No redirect or alternate sender/provider is tried.
func (Connector) Send(ctx context.Context, cl *c.Client, creds c.Creds, key string, msg SendRequest) (Receipt, error) {
	var empty Receipt
	if len(key) < 1 || len(key) > 128 || strings.IndexFunc(key, func(r rune) bool { return r < '!' || r > '~' }) != -1 {
		return empty, c.Errf(c.ErrInvalid, "A valid submission key is required.")
	}
	if !ValidAddress(msg.From) || len(msg.To) == 0 || len(msg.To) > 10 || strings.TrimSpace(msg.Subject) == "" || strings.TrimSpace(msg.Text) == "" {
		return empty, c.Errf(c.ErrInvalid, "A valid sender, recipient, subject and text body are required.")
	}
	for _, to := range msg.To {
		if !ValidAddress(to) {
			return empty, c.Errf(c.ErrInvalid, "Enter a valid recipient address.")
		}
	}
	if msg.ReplyToID != "" && (len(msg.ReplyToID) > 128 || msg.InReplyTo != "" || len(msg.References) > 0) || msg.InReplyTo != "" && checkedID(msg.InReplyTo) == "" {
		return empty, c.Errf(c.ErrInvalid, "Invalid Worker reply or thread identity.")
	}
	msg.References = threadReferences(msg.References, msg.InReplyTo)
	// The Worker limits the serialized JSON request, not the raw text.
	// Do not expand '<', '>' or '&' into JSON's optional HTML escapes.
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(msg); err != nil || body.Len() > 256<<10 {
		return empty, c.Errf(c.ErrInvalid, "The message exceeds the Worker's 256 KiB request limit.")
	}
	h, req, err := request(ctx, cl, creds, http.MethodPost, "/api/send", "send_key", &body)
	if err != nil {
		return empty, err
	}
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", "application/json")
	res, err := h.Do(req)
	if err != nil {
		return empty, ErrSendUnknown
	}
	defer res.Body.Close()
	// Application refusals occur before the Worker contacts a provider.
	switch res.StatusCode {
	case 401, 403:
		return empty, c.Errf(c.ErrAuth, "The Worker refused the send credential or sender route.")
	case 404:
		return empty, c.Errf(c.ErrInvalid, "The Worker send endpoint or original message was not found.")
	case 400, 413, 415, 422:
		return empty, c.Errf(c.ErrInvalid, "The Worker refused the message. Check its addresses, subject, size and thread headers.")
	case 429:
		return empty, c.Errf(c.ErrQuota, "The Worker send rate limit was reached.")
	}
	const limit = 16 << 10
	raw, e := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if e != nil || len(raw) > limit {
		return empty, ErrSendUnknown
	}
	var receipt Receipt
	if json.Unmarshal(raw, &receipt) != nil {
		return empty, ErrSendUnknown
	}
	if res.StatusCode == 409 && receipt.Status == "" {
		return empty, c.Errf(c.ErrInvalid, "The Worker refused this submission because its settings or the payload for this key changed.")
	}
	if receipt.ID == "" || len(receipt.ID) > 128 {
		return empty, ErrSendUnknown
	}
	receipt.MessageID = checkedID(receipt.MessageID)
	switch {
	case res.StatusCode == 202 && receipt.Status == "accepted":
		return receipt, nil
	case res.StatusCode == 409 && receipt.Status == "sending":
		return receipt, ErrSendPending
	case res.StatusCode == 502 && receipt.Status == "failed":
		return receipt, c.Errf(c.ErrUnavailable, "The mail provider rejected the submission. Check the address and provider settings.")
	case res.StatusCode == 502 && receipt.Status == "unknown":
		return receipt, ErrSendUnknown
	default:
		return empty, ErrSendUnknown
	}
}
