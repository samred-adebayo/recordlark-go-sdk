package recordlark

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "rewrite the example events in testdata")

// The service's own tests run its check over these files,
// so a field the service does not list cannot reach a release unnoticed.
func TestExampleEvents(t *testing.T) {
	tests := []struct {
		name  string
		event Event
		// want is the exact text, when the row gives it.
		want string
	}{
		{
			name:  "smallest",
			event: Event{Action: "user.signed_in", Actor: Actor{ID: "user_12"}},
			want:  `{"action":"user.signed_in","actor":{"id":"user_12"}}`,
		},
		{name: "full", event: fullEvent()},
		{name: "every-field", event: everyField(t)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := encodeEvent(tt.event)
			if err != nil {
				t.Fatalf("encodeEvent() error = %v", err)
			}
			if tt.want != "" && string(got) != tt.want {
				t.Errorf("encodeEvent() = %s, want %s", got, tt.want)
			}

			path := filepath.Join("testdata", tt.name+".json")
			if *update {
				if err := os.MkdirAll("testdata", 0o755); err != nil {
					t.Fatalf("make testdata: %v", err)
				}
				if err := os.WriteFile(path, got, 0o644); err != nil {
					t.Fatalf("write %s: %v", path, err)
				}
			}
			saved, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			if !bytes.Equal(got, saved) {
				t.Errorf("encodeEvent() = %s\n%s holds %s\nrun with -update if the change is wanted", got, path, saved)
			}
		})
	}
}

// fullEvent is a full example of an event, without redacted, which an app does
// not set.
func fullEvent() Event {
	return Event{
		Action:     "member.role_changed",
		OccurredAt: time.Date(2026, 12, 24, 22, 10, 3, 412_000_000, time.UTC),
		Outcome:    OutcomeSuccess,
		Reason:     "Approved in ticket SUP-4921",
		Tenant:     &Tenant{ID: "org_99", Name: "Acme Ltd"},
		Actor: Actor{
			Type:       ActorUser,
			ID:         "user_12",
			Name:       "Ada Okafor",
			Email:      "ada@example.com",
			OnBehalfOf: &Party{Type: ActorUser, ID: "user_30", Name: "Bola Ade"},
			Metadata:   map[string]any{"role": "owner"},
		},
		Targets: []Target{
			{Type: "member", ID: "member_48", Name: "Tunde Bello"},
			{Type: "team", ID: "team_7", Name: "Support"},
		},
		Changes: Changes{"role": {From: "viewer", To: "admin"}},
		Context: &Context{
			IP:        "198.51.100.42",
			UserAgent: "Chrome/104.0.0.0",
			Service:   "accounts",
			SessionID: "sess_7731",
			RequestID: "req_9f2",
			CausedBy:  "invite-accepted-5530",
		},
		Metadata: map[string]any{"plan": "pro"},
	}
}

// everyField returns an event with every field at every level set, so that a new
// field reaches testdata/every-field.json without anyone remembering it.
func everyField(t *testing.T) Event {
	t.Helper()

	var event Event
	fill(t, reflect.ValueOf(&event).Elem())
	return event
}

// fill sets v, and everything inside it, to a value that is not empty.
func fill(t *testing.T, v reflect.Value) {
	t.Helper()

	switch v.Type() {
	case reflect.TypeFor[time.Time]():
		v.Set(reflect.ValueOf(time.Date(2026, 12, 24, 22, 10, 3, 412_000_000, time.UTC)))
		return
	case reflect.TypeFor[ActorType]():
		v.SetString(string(ActorUser))
		return
	case reflect.TypeFor[Outcome]():
		v.SetString(string(OutcomeSuccess))
		return
	}

	switch v.Kind() {
	case reflect.String:
		v.SetString("text")
	case reflect.Struct:
		for field, value := range v.Fields() {
			if !field.IsExported() {
				t.Fatalf("%s.%s is not exported; fill cannot set it", v.Type(), field.Name)
			}
			fill(t, value)
		}
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(t, v.Elem())
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(t, v.Index(0))
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		value := reflect.New(v.Type().Elem()).Elem()
		fill(t, value)
		v.SetMapIndex(reflect.ValueOf("key").Convert(v.Type().Key()), value)
	case reflect.Interface:
		if v.NumMethod() != 0 {
			t.Fatalf("fill does not know the interface %s", v.Type())
		}
		v.Set(reflect.ValueOf("value"))
	default:
		t.Fatalf("fill does not know the kind of %s", v.Type())
	}
}
