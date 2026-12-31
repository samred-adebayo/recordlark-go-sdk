package recordlark

import "time"

// Event is one thing that happened, as an app records it. Action and Actor.ID
// are required, but no ID when the actor is anonymous, and a Tenant with a Name
// needs its ID. An optional field that is unset or empty is not sent.
//
// These types copy the ones of the service. testdata holds example events that
// the service's own check reads, which keeps the two in step.
type Event struct {
	Action     string    `json:"action"`
	OccurredAt time.Time `json:"occurredAt,omitzero"`
	Outcome    Outcome   `json:"outcome,omitempty"`
	Reason     string    `json:"reason,omitempty"`
	Tenant     *Tenant   `json:"tenant,omitempty"`
	Actor      Actor     `json:"actor"`
	Targets    []Target  `json:"targets,omitempty"`
	Changes    Changes   `json:"changes,omitempty"`
	Context    *Context  `json:"context,omitempty"`
	// Metadata is anything else worth keeping.
	Metadata map[string]any `json:"metadata,omitempty"`
}

// Tenant is the app's customer that the event belongs to. ID is required when
// Name is set, and can be at most 255 characters. A Tenant with neither is not
// sent.
type Tenant struct {
	ID   string `json:"id,omitempty"`
	Name string `json:"name,omitempty"`
}

// ActorType says what kind of thing did an action.
type ActorType string

// The kinds of actor. An Actor with no Type is a user.
const (
	ActorUser      ActorType = "user"
	ActorSystem    ActorType = "system"
	ActorAPIKey    ActorType = "api_key"
	ActorAIAgent   ActorType = "ai_agent"
	ActorAnonymous ActorType = "anonymous"
)

// Outcome says how an action ended.
type Outcome string

// The outcomes. An Event with no Outcome is a success.
const (
	OutcomeSuccess Outcome = "success"
	OutcomeFailure Outcome = "failure"
	OutcomeDenied  Outcome = "denied"
)

// Actor is who did the action.
type Actor struct {
	Type       ActorType      `json:"type,omitempty"`
	ID         string         `json:"id,omitempty"`
	Name       string         `json:"name,omitempty"`
	Email      string         `json:"email,omitempty"`
	OnBehalfOf *Party         `json:"onBehalfOf,omitempty"`
	Metadata   map[string]any `json:"metadata,omitempty"`
}

// Party is the one an actor acts on behalf of.
type Party struct {
	Type ActorType `json:"type,omitempty"`
	ID   string    `json:"id,omitempty"`
	Name string    `json:"name,omitempty"`
}

// Target is one thing the action touched.
type Target struct {
	Type     string         `json:"type,omitempty"`
	ID       string         `json:"id,omitempty"`
	Name     string         `json:"name,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// Changes holds what an action changed, by the name of each field.
type Changes map[string]Change

// Change is the value of one field before and after. A nil From or To is not
// sent; any other value is, false and the empty text included.
type Change struct {
	From any `json:"from,omitzero"`
	To   any `json:"to,omitzero"`
}

// Context is where the action came from.
type Context struct {
	IP        string `json:"ip,omitempty"`
	UserAgent string `json:"userAgent,omitempty"`
	Service   string `json:"service,omitempty"`
	SessionID string `json:"sessionId,omitempty"`
	RequestID string `json:"requestId,omitempty"`
	// CausedBy is the dedupe key of the earlier event that led to this one.
	CausedBy string `json:"causedBy,omitempty"`
}
