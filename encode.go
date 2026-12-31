package recordlark

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"
)

// maxEventSize is the most bytes of JSON one event can be, as sent. The service
// has the same limit.
const maxEventSize = 64 * 1024

// The service's rules for a tenant's ID, with its reasons word for word.
// testdata/tenants/table.json keeps the two in step.
const (
	maxTenantID  = 255 // in characters
	noTenantID   = "is required when there is a tenant"
	longTenantID = "must be at most 255 characters"
)

// RefusedError means an event will not be saved as it is. It never holds the
// value of a field.
type RefusedError struct {
	// Fields maps a dotted field name, such as actor.id, to the reason.
	Fields map[string]string
	// Reason is about the whole event, such as its size.
	Reason string
}

// Error lists every field with its reason, sorted by name, and then the reason
// about the whole event.
func (e *RefusedError) Error() string {
	var parts []string
	for _, name := range slices.Sorted(maps.Keys(e.Fields)) {
		parts = append(parts, name+" "+e.Fields[name])
	}
	if e.Reason != "" {
		parts = append(parts, e.Reason)
	}
	return "event refused: " + strings.Join(parts, "; ")
}

var (
	actorTypes = []ActorType{ActorUser, ActorSystem, ActorAPIKey, ActorAIAgent, ActorAnonymous}
	outcomes   = []Outcome{OutcomeSuccess, OutcomeFailure, OutcomeDenied}
)

// oneOf is the reason for a value that is not in allowed, in the words of the
// service.
func oneOf[T ~string](allowed []T) string {
	names := make([]string, len(allowed))
	for i, value := range allowed {
		names[i] = string(value)
	}
	return "must be one of " + strings.Join(names, ", ")
}

// encodeEvent hides the secrets in event, checks it and returns the JSON to
// send. added names what to hide besides the built-in names. Every check sees
// only what is left after hiding. An event that would not be saved gives a
// *RefusedError.
func encodeEvent(event Event, added ...string) ([]byte, error) {
	refused := &RefusedError{Fields: map[string]string{}}
	if event.Action == "" {
		refused.Fields["action"] = "is required"
	}
	if event.Actor.Type != "" && !slices.Contains(actorTypes, event.Actor.Type) {
		refused.Fields["actor.type"] = oneOf(actorTypes)
	}
	if event.Actor.ID == "" && event.Actor.Type != ActorAnonymous {
		refused.Fields["actor.id"] = "is required unless actor.type is anonymous"
	}
	if event.Outcome != "" && !slices.Contains(outcomes, event.Outcome) {
		refused.Fields["outcome"] = oneOf(outcomes)
	}
	// A tenant with nothing set is not sent.
	if tenant := event.Tenant; tenant != nil && *tenant != (Tenant{}) {
		switch {
		case tenant.ID == "":
			refused.Fields["tenant.id"] = noTenantID
		case utf8.RuneCountInString(tenant.ID) > maxTenantID:
			refused.Fields["tenant.id"] = longTenantID
		}
	}

	names := secretNames(added)
	data, err := json.Marshal(event, json.Deterministic(true), json.WithMarshalers(hideWhileEncoding(names)))
	if err == nil {
		// On an error redact returns no data, so nothing unredacted goes on.
		if data, err = redact(data, names); err != nil {
			refused.Reason = "cannot be read back to hide its secrets"
		}
	}
	switch {
	case refused.Reason != "":
	case err != nil:
		// The library's error can repeat the app's data, so only the name of
		// the field is taken from it.
		const reason = "cannot be written as JSON"
		if name := failedField(err); name != "" {
			refused.Fields[name] = reason
		} else {
			refused.Reason = reason
		}
	default:
		// The numbers are judged in the JSON just written, which is the text
		// the service will judge.
		names, err := inexactNumbers(data)
		if err != nil {
			refused.Reason = "cannot be read back to check its numbers"
		}
		for _, name := range names {
			refused.Fields[name] = inexactNumber
		}
		if len(data) > maxEventSize {
			refused.Reason = "is larger than 65,536 bytes of JSON"
		}
	}

	if len(refused.Fields) > 0 || refused.Reason != "" {
		return nil, refused
	}
	return data, nil
}

// encode is encodeEvent with the names of the client's settings. Everything that
// records an event goes through it, whether the client is off or not.
func (c *Client) encode(event Event) ([]byte, error) {
	return encodeEvent(event, c.redact...)
}

// failedField returns the dotted name of the field that could not be encoded, or
// nothing if err does not say.
func failedField(err error) string {
	var pointer jsontext.Pointer
	var semantic *json.SemanticError
	var syntactic *jsontext.SyntacticError
	switch {
	case errors.As(err, &semantic) && semantic.JSONPointer != "":
		pointer = semantic.JSONPointer
	case errors.As(err, &syntactic):
		pointer = syntactic.JSONPointer
	}
	return dottedName(pointer)
}

// dottedName returns the dotted field name for pointer, such as actor.id.
func dottedName(pointer jsontext.Pointer) string {
	return strings.Join(slices.Collect(pointer.Tokens()), ".")
}
