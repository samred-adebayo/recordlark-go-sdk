package recordlark

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// smallEvent is an event that passes every check, for a test to change.
func smallEvent() Event {
	return Event{Action: "a", Actor: Actor{ID: "u"}}
}

func TestEncodeLeavesOutUnset(t *testing.T) {
	const small = `{"action":"a","actor":{"id":"u"}}`

	tests := []struct {
		name   string
		change func(*Event)
		want   string
	}{
		{
			name: "empty but not nil",
			change: func(e *Event) {
				e.Tenant = &Tenant{}
				e.Context = &Context{}
				e.Actor.OnBehalfOf = &Party{}
				e.Actor.Metadata = map[string]any{}
				e.Metadata = map[string]any{}
				e.Changes = Changes{}
				e.Targets = []Target{}
			},
			want: small,
		},
		{
			name:   "zero occurredAt",
			change: func(e *Event) { e.OccurredAt = time.Time{} },
			want:   small,
		},
		{
			name:   "change with only to",
			change: func(e *Event) { e.Changes = Changes{"role": {To: "admin"}} },
			want:   `{"action":"a","actor":{"id":"u"},"changes":{"role":{"to":"admin"}}}`,
		},
		{
			name:   "change from empty text to false",
			change: func(e *Event) { e.Changes = Changes{"on": {From: "", To: false}} },
			want:   `{"action":"a","actor":{"id":"u"},"changes":{"on":{"from":"","to":false}}}`,
		},
		{
			name:   "empty values in metadata are data",
			change: func(e *Event) { e.Metadata = map[string]any{"a": false, "b": 0, "c": ""} },
			want:   `{"action":"a","actor":{"id":"u"},"metadata":{"a":false,"b":0,"c":""}}`,
		},
		{
			name:   "empty target keeps its place",
			change: func(e *Event) { e.Targets = []Target{{}} },
			want:   `{"action":"a","actor":{"id":"u"},"targets":[{}]}`,
		},
		{
			name:   "angle brackets are not escaped",
			change: func(e *Event) { e.Reason = "<a&b>" },
			want:   `{"action":"a","reason":"<a&b>","actor":{"id":"u"}}`,
		},
		{
			name: "offset is kept",
			change: func(e *Event) {
				e.OccurredAt = time.Date(2026, 12, 24, 23, 10, 3, 0, time.FixedZone("", 3600))
			},
			want: `{"action":"a","occurredAt":"2026-12-24T23:10:03+01:00","actor":{"id":"u"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := smallEvent()
			tt.change(&event)

			got, err := encodeEvent(event)
			if err != nil {
				t.Fatalf("encodeEvent() error = %v", err)
			}
			if string(got) != tt.want {
				t.Errorf("encodeEvent() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestEncodeIsRepeatable(t *testing.T) {
	event := smallEvent()
	event.Metadata = map[string]any{}
	for i := range 50 {
		event.Metadata[fmt.Sprintf("key%d", i)] = i
	}

	first, err := encodeEvent(event)
	if err != nil {
		t.Fatalf("encodeEvent() error = %v", err)
	}
	for range 20 {
		got, err := encodeEvent(event)
		if err != nil {
			t.Fatalf("encodeEvent() error = %v", err)
		}
		if !bytes.Equal(got, first) {
			t.Fatalf("encodeEvent() = %s, want the same as before: %s", got, first)
		}
	}
}

// refused fails the test unless event is refused with a *RefusedError, and no
// JSON is returned.
func refused(t *testing.T, event Event) *RefusedError {
	t.Helper()

	got, err := encodeEvent(event)

	var invalid *RefusedError
	if !errors.As(err, &invalid) {
		t.Fatalf("encodeEvent() error = %v, want a *RefusedError", err)
	}
	if got != nil {
		t.Errorf("encodeEvent() = %d bytes, want none", len(got))
	}
	return invalid
}

func TestEncodeRefuses(t *testing.T) {
	// The reasons the service gives, word for word.
	const (
		required = "is required"
		noID     = "is required unless actor.type is anonymous"
		badType  = "must be one of user, system, api_key, ai_agent, anonymous"
		badOut   = "must be one of success, failure, denied"
		notJSON  = "cannot be written as JSON"
	)
	noActorID := map[string]string{"actor.id": noID}
	metadata := func(value any) func(*Event) {
		return func(e *Event) { e.Metadata = map[string]any{"x": value} }
	}

	tests := []struct {
		name   string
		change func(*Event)
		want   map[string]string
	}{
		{"no action", func(e *Event) { e.Action = "" }, map[string]string{"action": required}},
		{"no id, unset type", func(e *Event) { e.Actor = Actor{} }, noActorID},
		{"no id, user", func(e *Event) { e.Actor = Actor{Type: ActorUser} }, noActorID},
		{"no id, system", func(e *Event) { e.Actor = Actor{Type: ActorSystem} }, noActorID},
		{"no id, api key", func(e *Event) { e.Actor = Actor{Type: ActorAPIKey} }, noActorID},
		{"no id, ai agent", func(e *Event) { e.Actor = Actor{Type: ActorAIAgent} }, noActorID},
		{"unknown type", func(e *Event) { e.Actor.Type = "robot" }, map[string]string{"actor.type": badType}},
		{"capitalised type", func(e *Event) { e.Actor.Type = "User" }, map[string]string{"actor.type": badType}},
		{"unknown outcome", func(e *Event) { e.Outcome = "maybe" }, map[string]string{"outcome": badOut}},
		{"capitalised outcome", func(e *Event) { e.Outcome = "Success" }, map[string]string{"outcome": badOut}},
		{
			"several faults",
			func(e *Event) { *e = Event{Outcome: "maybe", Actor: Actor{Type: "robot"}} },
			map[string]string{"action": required, "actor.id": noID, "actor.type": badType, "outcome": badOut},
		},
		{"channel", metadata(make(chan int)), map[string]string{"metadata.x": notJSON}},
		{"NaN", metadata(math.NaN()), map[string]string{"metadata.x": notJSON}},
		{"duration", metadata(time.Second), map[string]string{"metadata.x": notJSON}},
		{"not UTF-8", metadata("\xff"), map[string]string{"metadata.x": notJSON}},
		{
			"year after 9999",
			func(e *Event) { e.OccurredAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) },
			map[string]string{"occurredAt": notJSON},
		},
		{
			"encoding fault and a missing field",
			func(e *Event) {
				e.Action = ""
				e.Targets = []Target{{}, {Metadata: map[string]any{"x": math.Inf(1)}}}
			},
			map[string]string{"action": required, "targets.1.metadata.x": notJSON},
		},
		{
			"no action and a tenant with only a name",
			func(e *Event) {
				e.Action = ""
				e.Tenant = &Tenant{Name: "Acme"}
			},
			map[string]string{"action": required, "tenant.id": "is required when there is a tenant"},
		},
		{
			"long tenant id that is not UTF-8",
			func(e *Event) { e.Tenant = &Tenant{ID: strings.Repeat("\xff", 256)} },
			map[string]string{"tenant.id": notJSON},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := smallEvent()
			tt.change(&event)

			invalid := refused(t, event)

			if !maps.Equal(invalid.Fields, tt.want) {
				t.Errorf("Fields = %q, want %q", invalid.Fields, tt.want)
			}
			for _, name := range slices.Sorted(maps.Keys(tt.want)) {
				if !strings.Contains(invalid.Error(), name+" "+tt.want[name]) {
					t.Errorf("error = %q, want it to name %q", invalid, name)
				}
			}
		})
	}

	t.Run("anonymous without id is accepted", func(t *testing.T) {
		event := smallEvent()
		event.Actor = Actor{Type: ActorAnonymous}
		if _, err := encodeEvent(event); err != nil {
			t.Errorf("encodeEvent() error = %v", err)
		}
	})
}

// TestTenantTable gives every row of the shared table to the local check. The
// service's own tests read the same file.
func TestTenantTable(t *testing.T) {
	data, err := os.ReadFile("testdata/tenants/table.json")
	if err != nil {
		t.Fatalf("read the table: %v", err)
	}
	// The tenant's ID is ID repeated Times times. An empty Reason means the
	// tenant is accepted.
	var rows []struct {
		Case   string `json:"case"`
		ID     string `json:"id"`
		Times  int    `json:"times"`
		Name   string `json:"name"`
		Reason string `json:"reason"`
	}
	if err := jsonv2.Unmarshal(data, &rows, jsonv2.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("decode the table: %v", err)
	}

	answers := map[bool]int{}
	for _, row := range rows {
		answers[row.Reason == ""]++
		t.Run(row.Case, func(t *testing.T) {
			event := smallEvent()
			event.Tenant = &Tenant{ID: strings.Repeat(row.ID, row.Times), Name: row.Name}

			if row.Reason == "" {
				if _, err := encodeEvent(event); err != nil {
					t.Errorf("encodeEvent() error = %v, want it accepted", err)
				}
				return
			}
			want := map[string]string{"tenant.id": row.Reason}
			if got := refused(t, event).Fields; !maps.Equal(got, want) {
				t.Errorf("Fields = %q, want %q", got, want)
			}
		})
	}
	if answers[true] == 0 || answers[false] == 0 {
		t.Errorf("the table has %d accepted and %d refused rows, want some of each", answers[true], answers[false])
	}
}

// sized returns an event whose JSON is size bytes long, the end of it made of
// char.
func sized(t *testing.T, size int, char string) Event {
	t.Helper()

	event := smallEvent()
	event.Reason = "x"
	base, err := encodeEvent(event)
	if err != nil {
		t.Fatalf("encodeEvent() error = %v", err)
	}
	rest := size - (len(base) - len("x"))
	event.Reason = strings.Repeat(char, rest/len(char)) + strings.Repeat("x", rest%len(char))
	return event
}

func TestEncodeSizeLimit(t *testing.T) {
	tests := []struct {
		name string
		size int
		char string
		ok   bool
	}{
		{"at the limit", 65536, "x", true},
		{"one byte over", 65537, "x", false},
		{"two byte characters at the limit", 65536, "é", true},
		{"two byte characters over", 65537, "é", false},
		{"unescaped characters at the limit", 65536, "<", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := sized(t, tt.size, tt.char)

			if tt.ok {
				got, err := encodeEvent(event)
				if err != nil {
					t.Fatalf("encodeEvent() error = %v", err)
				}
				if len(got) != tt.size {
					t.Errorf("len = %d, want %d", len(got), tt.size)
				}
				return
			}
			invalid := refused(t, event)
			if len(invalid.Fields) != 0 || !strings.Contains(invalid.Reason, "65,536 bytes") {
				t.Errorf("Fields = %q, Reason = %q, want only the size", invalid.Fields, invalid.Reason)
			}
			if !strings.Contains(invalid.Error(), invalid.Reason) {
				t.Errorf("error = %q, want it to hold the reason", invalid)
			}
		})
	}

	t.Run("too big and no action", func(t *testing.T) {
		event := sized(t, 70000, "x")
		event.Action = ""

		invalid := refused(t, event)

		if _, ok := invalid.Fields["action"]; !ok || invalid.Reason == "" {
			t.Errorf("Fields = %q, Reason = %q, want both", invalid.Fields, invalid.Reason)
		}
	})
}

// marker stands for personal data that no error may repeat.
const marker = "MARKER-ada@example.com"

type failingValue struct{}

func (failingValue) MarshalJSON() ([]byte, error) {
	return nil, errors.New("cannot write " + marker)
}

func TestEncodeErrorsHideValues(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Event)
	}{
		{"type", func(e *Event) { e.Actor.Type = marker }},
		{"outcome", func(e *Event) { e.Outcome = marker }},
		{"oversized", func(e *Event) { e.Reason = strings.Repeat(marker, 4000) }},
		{"own MarshalJSON", func(e *Event) { e.Metadata = map[string]any{"x": failingValue{}} }},
		{"tenant with no id", func(e *Event) { e.Tenant = &Tenant{Name: marker} }},
		{"long tenant id", func(e *Event) { e.Tenant = &Tenant{ID: strings.Repeat(marker, 20), Name: marker} }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := smallEvent()
			tt.change(&event)

			invalid := refused(t, event)

			for _, verb := range []string{"%v", "%+v", "%#v"} {
				if text := fmt.Sprintf(verb, invalid); strings.Contains(text, "MARKER") {
					t.Errorf("%s of the error repeats the value", verb)
				}
			}
			if inner := errors.Unwrap(invalid); inner != nil {
				t.Errorf("the error wraps %T", inner)
			}
		})
	}
}

// The reasons for U+0000, in a text and in a key.
const (
	nulInText = "must be text without the character U+0000"
	nulInKey  = "must not have a key with the character U+0000"
)

// putNUL puts U+0000 in one text or key inside v, the one after *skip others,
// and returns the dotted name and the reason that its error must have. The name
// is empty if v has no more of them. A skipped one lowers *skip.
func putNUL(t *testing.T, v reflect.Value, path []string, skip *int) (name, reason string) {
	t.Helper()

	const bad = marker + "\x00"
	here := func() bool {
		*skip--
		return *skip < 0
	}
	switch v.Kind() {
	case reflect.String:
		if here() {
			v.SetString(bad)
			return strings.Join(path, "."), nulInText
		}
	case reflect.Interface:
		if here() {
			v.Set(reflect.ValueOf(bad))
			return strings.Join(path, "."), nulInText
		}
	case reflect.Struct:
		if v.Type() == reflect.TypeFor[time.Time]() {
			return "", ""
		}
		for field, value := range v.Fields() {
			part, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if name, reason = putNUL(t, value, append(slices.Clone(path), part), skip); name != "" {
				return name, reason
			}
		}
	case reflect.Pointer:
		return putNUL(t, v.Elem(), path, skip)
	case reflect.Slice:
		return putNUL(t, v.Index(0), append(slices.Clone(path), "0"), skip)
	case reflect.Map:
		key := v.MapKeys()[0]
		value := reflect.New(v.Type().Elem()).Elem()
		value.Set(v.MapIndex(key))
		if here() {
			v.SetMapIndex(reflect.ValueOf(bad), value)
			return strings.Join(path, "."), nulInKey
		}
		name, reason = putNUL(t, value, append(slices.Clone(path), key.String()), skip)
		v.SetMapIndex(key, value)
		return name, reason
	default:
		t.Fatalf("putNUL does not know the kind of %s", v.Type())
	}
	return "", ""
}

// TestEncodeRefusesNULEverywhere takes each text and each key an Event can hold,
// one at a time. A field added to Event later is taken too.
func TestEncodeRefusesNULEverywhere(t *testing.T) {
	var names []string
	for n := 0; ; n++ {
		event, skip := everyField(t), n
		name, reason := putNUL(t, reflect.ValueOf(&event).Elem(), nil, &skip)
		if name == "" {
			break
		}
		names = append(names, name)

		invalid := refused(t, event)

		if want := map[string]string{name: reason}; !maps.Equal(invalid.Fields, want) || invalid.Reason != "" {
			t.Errorf("Fields = %q, Reason = %q, want only %q", invalid.Fields, invalid.Reason, want)
		}
	}
	// This shows that the walk reached each level.
	for _, want := range []string{
		"action", "actor.type", "actor.onBehalfOf.name", "actor.metadata", "actor.metadata.key",
		"targets.0.id", "targets.0.metadata", "changes", "changes.key.from", "changes.key.to",
		"context.causedBy", "metadata", "metadata.key",
	} {
		if !slices.Contains(names, want) {
			t.Errorf("no text or key was tried at %s", want)
		}
	}
}

// writtenOnce gives a text with U+0000 and counts how often it is asked to.
type writtenOnce struct{ calls *int }

func (w writtenOnce) MarshalJSON() ([]byte, error) {
	*w.calls++
	return []byte(`{"k":"a\u0000b"}`), nil
}

func TestEncodeRefusesNUL(t *testing.T) {
	calls := 0
	tests := []struct {
		name     string
		metadata map[string]any
		want     map[string]string
	}{
		{"only the character", map[string]any{"x": "\x00"}, map[string]string{"metadata.x": nulInText}},
		{"a text deep in lists and maps",
			map[string]any{"x": []any{1, map[string]any{"y": []string{"a", "MARKER\x00"}}}},
			map[string]string{"metadata.x.1.y.1": nulInText}},
		{"a key deep in lists and maps",
			map[string]any{"x": []any{map[string]any{"MARKER\x00": 1}}},
			map[string]string{"metadata.x.0": nulInKey}},
		{"a text below a key",
			map[string]any{"x": map[string]any{"MARKER\x00": map[string]any{"y": "MARKER\x00"}}},
			map[string]string{"metadata.x": nulInKey}},
		{"a key and a text beside it",
			map[string]any{"MARKER\x00": 1, "x": "\x00"},
			map[string]string{"metadata": nulInKey, "metadata.x": nulInText}},
		{"a raw value", map[string]any{"x": jsontext.Value(`{"k":"MARKER\u0000"}`)},
			map[string]string{"metadata.x.k": nulInText}},
		{"a key of a raw value", map[string]any{"x": jsontext.Value(`{"MARKER\u0000":1}`)},
			map[string]string{"metadata.x": nulInKey}},
		{"own MarshalJSON", map[string]any{"x": writtenOnce{&calls}}, map[string]string{"metadata.x.k": nulInText}},
		{"a secret key", map[string]any{"password\x00MARKER": "v"}, map[string]string{"metadata": nulInKey}},
		{"NaN below a key", map[string]any{"MARKER\x00": math.NaN()}, map[string]string{"metadata": nulInKey}},
		{"NaN deeper below a key", map[string]any{"x": map[string]any{"MARKER\x00": []any{math.NaN()}}},
			map[string]string{"metadata.x": nulInKey}},
		{"an inexact number below a key", map[string]any{"MARKER\x00": int64(9007199254740993)},
			map[string]string{"metadata": nulInKey}},
		{"an inexact number elsewhere", map[string]any{"MARKER\x00": 1, "n": int64(9007199254740993)},
			map[string]string{"metadata": nulInKey, "metadata.n": inexactNumber}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := smallEvent()
			event.Metadata = tt.metadata

			invalid := refused(t, event)

			if !maps.Equal(invalid.Fields, tt.want) || invalid.Reason != "" {
				t.Errorf("Fields = %q, Reason = %q, want only %q", invalid.Fields, invalid.Reason, tt.want)
			}
			for _, verb := range []string{"%v", "%+v", "%#v", "%q"} {
				text := fmt.Sprintf(verb, invalid)
				if strings.Contains(text, "MARKER") || strings.ContainsRune(text, 0) || strings.Contains(text, `\x00`) {
					t.Errorf("%s of the error = %q, repeats the value or the key", verb, text)
				}
			}
		})
	}
	if calls != 1 {
		t.Errorf("MarshalJSON was called %d times, want 1", calls)
	}

	t.Run("with other faults", func(t *testing.T) {
		event := smallEvent()
		event.Action = ""
		event.Outcome = "\x00"
		event.Tenant = &Tenant{ID: strings.Repeat("\x00", 20_000)}

		invalid := refused(t, event)

		want := map[string]string{"action": "is required", "outcome": nulInText, "tenant.id": nulInText}
		if !maps.Equal(invalid.Fields, want) || !strings.Contains(invalid.Reason, "65,536 bytes") {
			t.Errorf("Fields = %q, Reason = %q, want %q and the size", invalid.Fields, invalid.Reason, want)
		}
	})

	t.Run("a key that is not UTF-8 either", func(t *testing.T) {
		event := smallEvent()
		event.Metadata = map[string]any{"MARKER\x00\xff": 1}

		if text := fmt.Sprintf("%q", refused(t, event)); strings.Contains(text, "MARKER") || strings.Contains(text, `\x00`) {
			t.Errorf("error = %s, repeats the key", text)
		}
	})

	t.Run("the letters of the escape are accepted", func(t *testing.T) {
		event := smallEvent()
		event.Reason = `\u0000`
		event.Metadata = map[string]any{`a\u0000`: `\\u0000`}
		if _, err := encodeEvent(event); err != nil {
			t.Errorf("encodeEvent() error = %v", err)
		}
	})
}
