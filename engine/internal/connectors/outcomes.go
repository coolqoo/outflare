package connectors

import (
	"context"
	"time"
)

type SourceConfig struct {
	// The company's own domains, so colleagues on an invite are never
	// taken for leads. The connected account's domain is always included.
	OwnDomains []string `json:"own_domains,omitempty"`
	// Calendar to read, for calendar  Default: the primary one.
	CalendarID string `json:"calendar_id,omitempty"`
	// Write meetings booked from outreach into the CRM. Off by default:
	// many CRMs already log meetings from their own calendar sync.
	PushMeetings bool `json:"push_meetings,omitempty"`
	// Pause syncing without disconnecting.
	Paused bool `json:"paused,omitempty"`
	// Reply labels and groups (such as "hot") whose replies are written
	// into the CRM: the contact, a note and, with ReplyTasks, a task to
	// follow up. Empty writes none.
	PushReplies []string `json:"push_replies,omitempty"`
	// ReplyTasks adds a follow-up task with each reply written.
	ReplyTasks bool `json:"reply_tasks,omitempty"`
}

type MeetingPage struct {
	Meetings []SyncedMeeting
	// Cursor to pass next time. Empty keeps the previous one.
	Cursor string
	// More is true when the source has more right now; the sync runs again
	// straight away.
	More bool
	// Reset asks to drop the cursor and start over (an expired sync token).
	Reset bool
}

type MeetingSource interface {
	Connector
	SyncMeetings(ctx context.Context, c *Client, creds Creds, cfg SourceConfig, account Account, cursor string) (MeetingPage, error)
}

type DealPage struct {
	Deals  []SyncedDeal
	Cursor string
	More   bool
}

type DealSource interface {
	Connector
	SyncDeals(ctx context.Context, c *Client, creds Creds, cursor string) (DealPage, error)
}

type PushMeeting struct {
	Meeting
	LeadFirstName, LeadLastName, LeadCompany string
}

type CRMWriter interface {
	Connector
	PushMeeting(ctx context.Context, c *Client, creds Creds, m PushMeeting) (string, error)
}

type PushReply struct {
	Email, FirstName, LastName, Company string
	// Label is the reply's label, such as interested; LabelText says it
	// in words ("Interested").
	Label, LabelText string
	Sequence         string
	// Body is the reply's new text, without the quoted thread.
	Body       string
	ReceivedAt time.Time
	// URL opens the reply in Outflare.
	URL string
	// Task adds a follow-up task, due a day after the reply, for OwnerEmail
	// when the CRM has a user with that address.
	Task       bool
	OwnerEmail string
}

type PushedReply struct {
	ContactID, NoteID, TaskID string
}

type ReplyWriter interface {
	Connector
	PushReply(ctx context.Context, c *Client, creds Creds, r PushReply) (PushedReply, error)
}

type Meeting struct {
	ID                string     `json:"id"`
	SequenceID        *string    `json:"sequence_id"`
	MissionID         *string    `json:"mission_id"`
	LeadID            *string    `json:"lead_id"`
	InboundID         *string    `json:"inbound_id"`
	Source            string     `json:"source"`
	IntegrationID     *string    `json:"integration_id"`
	ExternalID        *string    `json:"external_id"`
	Title             string     `json:"title"`
	StartsAt          time.Time  `json:"starts_at"`
	EndsAt            *time.Time `json:"ends_at"`
	BookedAt          time.Time  `json:"booked_at"`
	Status            string     `json:"status"`
	AttendeeEmail     string     `json:"attendee_email"`
	AttendeeName      string     `json:"attendee_name"`
	OrganizerEmail    string     `json:"organizer_email"`
	Attribution       string     `json:"attribution"`
	AttributionPinned bool       `json:"attribution_pinned"`
	Qualified         *bool      `json:"qualified"`
	Notes             string     `json:"notes"`
	CreatedBy         *string    `json:"created_by"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
	// Joined for display.
	LeadEmail    *string `json:"lead_email"`
	SequenceName *string `json:"sequence_name"`
	// The brand it belongs to.
	BrandID *string `json:"brand_id"`
}

type SyncedMeeting struct {
	ExternalID string
	Title      string
	StartsAt   time.Time
	EndsAt     *time.Time
	BookedAt   *time.Time
	Canceled   bool
	// Status reported by the source when it knows more than booked or
	// canceled, e.g. a CRM meeting outcome: held or no_show.
	Status         string
	OrganizerEmail string
	// Every attendee, including the workspace's own people.
	Attendees []Attendee
	// LeadID when the source already resolved a lead (e.g. a CRM contact).
	LeadID *string
	// Private: the calendar marks the event private or confidential.
	Private bool
}

type Attendee struct {
	Email string
	Name  string
}

type SyncedDeal struct {
	ExternalID  string
	Name        string
	Stage       string
	State       string
	AmountCents *int64
	Currency    string
	OpenedAt    time.Time
	ClosedAt    *time.Time
	// Emails of the deal's contacts, matched to leads.
	ContactEmails []string
}
