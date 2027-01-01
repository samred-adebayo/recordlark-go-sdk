package recordlark

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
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

// notJSON is the reason for what the encoder cannot write.
const notJSON = "cannot be written as JSON"

// The reasons for U+0000, which the service never saves.
const (
	textWithNUL = "must be text without the character U+0000"
	keyWithNUL  = "must not have a key with the character U+0000"
)

// RefusedError means an event was not saved and is not sent again: it is not
// valid as it is, or the service did not take it, for example because a usage
// limit is reached. It never holds the value of a field.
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
		if name, reason := failedField(err); name != "" {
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
		// This comes last, so that its reason stays over any other.
		withNUL, err := fieldsWithNUL(data)
		if err != nil {
			refused.Reason = "cannot be read back to check its text"
		}
		maps.Copy(refused.Fields, withNUL)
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

// fieldsWithNUL returns the reason for each text and key in data that holds
// U+0000, by dotted name. data is the JSON to send. A key is never returned: the
// object that holds it is named.
func fieldsWithNUL(data []byte) (map[string]string, error) {
	// JSON has no other way to write the character. The same letters after an
	// escaped backslash are harmless, which only reading the text can tell.
	if !bytes.Contains(data, []byte(`\u0000`)) {
		return nil, nil
	}
	fields := map[string]string{}
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.ReadToken()
		if err == io.EOF {
			return fields, nil
		}
		if err != nil {
			return nil, err
		}
		if tok.Kind() != jsontext.KindString || !hasNUL(tok.String()) {
			continue
		}
		// After a key, the pointer ends with that key.
		pointer := dec.StackPointer()
		reason := textWithNUL
		if hasNUL(string(pointer)) {
			reason = keyWithNUL
		}
		fields[dottedName(pointer)] = reason
	}
}

func hasNUL(text string) bool { return strings.ContainsRune(text, 0) }

// failedField returns the dotted name of the field that could not be encoded, or
// no name if err does not say, and the reason.
func failedField(err error) (name, reason string) {
	var pointer jsontext.Pointer
	var semantic *json.SemanticError
	var syntactic *jsontext.SyntacticError
	switch {
	case errors.As(err, &semantic) && semantic.JSONPointer != "":
		pointer = semantic.JSONPointer
	case errors.As(err, &syntactic):
		pointer = syntactic.JSONPointer
	}
	if hasNUL(string(pointer)) {
		return dottedName(pointer), keyWithNUL
	}
	return dottedName(pointer), notJSON
}

// dottedName returns the dotted field name for pointer, such as actor.id. It
// stops before a key that holds U+0000, so no error ever has such a key.
func dottedName(pointer jsontext.Pointer) string {
	tokens := slices.Collect(pointer.Tokens())
	if i := slices.IndexFunc(tokens, hasNUL); i >= 0 {
		tokens = tokens[:i]
	}
	return strings.Join(tokens, ".")
}
