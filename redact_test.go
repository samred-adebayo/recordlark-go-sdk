package recordlark

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// No failure message in this file prints an event, its JSON or a hidden value.

// hidden stands for a secret that must not be sent or repeated.
const hidden = "HIDDEN-MARKER"

func TestSecretKey(t *testing.T) {
	tests := []struct {
		key   string
		added []string
		want  bool
	}{
		{key: "password", want: true},
		{key: "accessToken", want: true},
		{key: "user_password", want: true},
		{key: "reset-token", want: true},
		{key: "PIN", want: true},
		{key: "Bvn", want: true},
		{key: "nin", want: true},
		{key: "PASSWORD", want: true},
		{key: "clientSecret", want: true},
		{key: "pin_code", want: true},
		{key: "userPIN", want: true},
		{key: "APIToken", want: true},
		{key: "PINCode", want: true},
		{key: "pin2", want: true},
		{key: "token1", want: true},
		{key: "passWord", want: true},
		{key: "user.pin", want: true},
		{key: "new secret", want: true},
		{key: "tokenCount", want: true},
		{key: "shipping"},
		{key: "running"},
		{key: "opinion"},
		{key: "spinner"},
		{key: "isPinned"},
		{key: "tokens"},
		{key: "PINcode"},
		{key: ""},
		{key: "apiKey"},
		{key: "apiKey", added: []string{"apiKey"}, want: true},
		{key: "APIKEY", added: []string{"apiKey"}, want: true},
		{key: "api_key", added: []string{"apiKey"}},
		{key: "userApiKey", added: []string{"apiKey"}},
		{key: "x_api_key", added: []string{"api_key"}},
		{key: "api_key", added: []string{"api_key"}, want: true},
		{key: "", added: []string{"", "  "}},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%q with %q", tt.key, tt.added), func(t *testing.T) {
			if got := isSecretKey(tt.key, secretNames(tt.added)); got != tt.want {
				t.Errorf("isSecretKey(%q) = %t, want %t", tt.key, got, tt.want)
			}
		})
	}
}

type login struct {
	User     string `json:"user"`
	Password string `json:"password"`
}

type optionalLogin struct {
	User     string `json:"user"`
	Password string `json:"password,omitempty"`
	Token    any    `json:"token,omitempty"`
	Secret   string `json:"secret,omitzero"`
}

type ownJSON struct{}

func (ownJSON) MarshalJSON() ([]byte, error) {
	return []byte(`{"token":"` + hidden + `","keep":1}`), nil
}

func TestRedact(t *testing.T) {
	const start = `{"action":"a","actor":{"id":"u"}`
	metadata := func(m map[string]any) func(*Event) {
		return func(e *Event) { e.Metadata = m }
	}
	value := func(v any) func(*Event) {
		return metadata(map[string]any{"password": v})
	}
	const whole = `,"metadata":{"password":"[redacted]"},"redacted":["metadata.password"]}`

	tests := []struct {
		name   string
		change func(*Event)
		// want is what follows the start of the JSON.
		want string
	}{
		{"string", value(hidden), whole},
		{"number", value(12345), whole},
		{"boolean", value(true), whole},
		{"null", value(nil), whole},
		{"empty string", value(""), whole},
		{"object", value(map[string]any{"a": hidden}), whole},
		{"list", value([]any{hidden, 2}), whole},
		{"struct", value(login{Password: hidden}), whole},
		{"raw value", value(jsontext.Value(`{"a":"` + hidden + `"}`)), whole},
		{"own MarshalJSON", value(ownJSON{}), whole},
		{
			"changes",
			func(e *Event) { e.Changes = Changes{"password": {From: hidden, To: hidden}} },
			`,"changes":{"password":"[redacted]"},"redacted":["changes.password"]}`,
		},
		{
			"inside a change",
			func(e *Event) { e.Changes = Changes{"profile": {To: map[string]any{"pin": hidden}}} },
			`,"changes":{"profile":{"to":{"pin":"[redacted]"}}},"redacted":["changes.profile.to.pin"]}`,
		},
		{
			"nested metadata",
			metadata(map[string]any{"auth": map[string]any{"token": hidden, "by": "x"}}),
			`,"metadata":{"auth":{"by":"x","token":"[redacted]"}},"redacted":["metadata.auth.token"]}`,
		},
		{
			"actor metadata",
			func(e *Event) { e.Actor.Metadata = map[string]any{"pin": hidden} },
			"",
		},
		{
			"first target",
			func(e *Event) { e.Targets = []Target{{Metadata: map[string]any{"token": hidden}}} },
			`,"targets":[{"metadata":{"token":"[redacted]"}}],"redacted":["targets.0.metadata.token"]}`,
		},
		{
			"second target only",
			func(e *Event) {
				e.Targets = []Target{{ID: "1"}, {Metadata: map[string]any{"token": hidden}}}
			},
			`,"targets":[{"id":"1"},{"metadata":{"token":"[redacted]"}}],"redacted":["targets.1.metadata.token"]}`,
		},
		{
			"hidden inside hidden",
			metadata(map[string]any{"secret": map[string]any{"token": hidden}}),
			`,"metadata":{"secret":"[redacted]"},"redacted":["metadata.secret"]}`,
		},
		{
			"three levels deep in a list",
			metadata(map[string]any{"a": []any{map[string]any{"b": []any{map[string]any{"secret": hidden}}}}}),
			`,"metadata":{"a":[{"b":[{"secret":"[redacted]"}]}]},"redacted":["metadata.a.0.b.0.secret"]}`,
		},
		{
			"struct with tags",
			metadata(map[string]any{"login": &login{User: "x", Password: hidden}}),
			`,"metadata":{"login":{"user":"x","password":"[redacted]"}},"redacted":["metadata.login.password"]}`,
		},
		{
			"fields left out when empty",
			metadata(map[string]any{"login": optionalLogin{User: "x", Token: ""}}),
			`,"metadata":{"login":{"user":"x"}}}`,
		},
		{
			"typed map",
			metadata(map[string]any{"m": map[string]string{"nin": hidden}}),
			`,"metadata":{"m":{"nin":"[redacted]"}},"redacted":["metadata.m.nin"]}`,
		},
		{
			"inside a raw value",
			metadata(map[string]any{"r": jsontext.Value(`{"z":"<a&b>","bvn":["` + hidden + `"],"n":1.50}`)}),
			`,"metadata":{"r":{"z":"<a&b>","bvn":"[redacted]","n":1.50}},"redacted":["metadata.r.bvn"]}`,
		},
		{
			"inside own MarshalJSON",
			metadata(map[string]any{"o": ownJSON{}}),
			`,"metadata":{"o":{"token":"[redacted]","keep":1}},"redacted":["metadata.o.token"]}`,
		},
		{
			"one dotted path twice",
			metadata(map[string]any{
				"a.b": map[string]any{"token": hidden},
				"a":   map[string]any{"b": map[string]any{"token": hidden}},
			}),
			`,"metadata":{"a":{"b":{"token":"[redacted]"}},"a.b":{"token":"[redacted]"}},"redacted":["metadata.a.b.token"]}`,
		},
		{
			"every part, sorted",
			func(e *Event) {
				e.Metadata = map[string]any{"token": hidden}
				e.Targets = []Target{{Metadata: map[string]any{"token": hidden}}}
				e.Changes = Changes{"pin": {To: hidden}, "bvn": {To: hidden}}
			},
			`,"targets":[{"metadata":{"token":"[redacted]"}}],"changes":{"bvn":"[redacted]","pin":"[redacted]"},` +
				`"metadata":{"token":"[redacted]"},"redacted":["changes.bvn","changes.pin","metadata.token","targets.0.metadata.token"]}`,
		},
		{"nothing hidden", metadata(map[string]any{"shipping": "x"}), `,"metadata":{"shipping":"x"}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := smallEvent()
			tt.change(&event)

			got, err := encodeEvent(event)
			if err != nil {
				t.Fatalf("%s: the event was refused", tt.name)
			}
			want := start + tt.want
			// The actor comes before the end of start, so it has its own text.
			if tt.name == "actor metadata" {
				want = `{"action":"a","actor":{"id":"u","metadata":{"pin":"[redacted]"}},"redacted":["actor.metadata.pin"]}`
			}
			if string(got) != want {
				t.Errorf("%s: the JSON is not the one wanted", tt.name)
			}
		})
	}
}

// encodedMetadata returns the metadata and the redacted list that are sent for
// metadata, when names are added to the built-in ones.
func encodedMetadata(t *testing.T, metadata map[string]any, names ...string) (map[string]any, []string) {
	t.Helper()

	event := smallEvent()
	event.Metadata = metadata
	data, err := encodeEvent(event, names...)
	if err != nil {
		t.Fatal("the event was refused")
	}
	var sent struct {
		Metadata map[string]any `json:"metadata"`
		Redacted []string       `json:"redacted"`
	}
	if err := json.Unmarshal(data, &sent); err != nil {
		t.Fatal("the JSON cannot be read")
	}
	return sent.Metadata, sent.Redacted
}

func TestRedactNames(t *testing.T) {
	builtIn := []string{"metadata.bvn", "metadata.nin", "metadata.password", "metadata.pin", "metadata.secret", "metadata.token"}
	withKey := append([]string{"metadata.apiKey"}, builtIn...)

	tests := []struct {
		name  string
		added []string
		want  []string
	}{
		{"no names added", nil, builtIn},
		{"apiKey added", []string{"apiKey"}, withKey},
		{"spaces around a name", []string{" \tapiKey "}, withKey},
		{"blank name", []string{"", "  "}, builtIn},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := New(Config{Off: true, Redact: tt.added})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			event := smallEvent()
			event.Metadata = map[string]any{}
			for _, key := range []string{"password", "token", "secret", "pin", "bvn", "nin", "apiKey", "", "other"} {
				event.Metadata[key] = "x"
			}

			data, err := client.encode(event)
			if err != nil {
				t.Fatal("the event was refused")
			}
			var sent struct {
				Redacted []string `json:"redacted"`
			}
			if err := json.Unmarshal(data, &sent); err != nil {
				t.Fatal("the JSON cannot be read")
			}
			if !slices.Equal(sent.Redacted, tt.want) {
				t.Errorf("redacted = %q, want %q", sent.Redacted, tt.want)
			}
		})
	}

	t.Run("the app's list changes later", func(t *testing.T) {
		names := []string{"apiKey"}
		client, err := New(Config{Off: true, Redact: names})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		names[0] = "other"
		event := smallEvent()
		event.Changes = Changes{"apiKey": {To: hidden}, "other": {To: "x"}}

		data, err := client.encode(event)
		if err != nil {
			t.Fatal("the event was refused")
		}
		const want = `{"action":"a","actor":{"id":"u"},"changes":{"apiKey":"[redacted]","other":{"to":"x"}},"redacted":["changes.apiKey"]}`
		if string(data) != want {
			t.Error("the list given to New was not the one used")
		}
	})
}

func TestRedactFixedFields(t *testing.T) {
	event := smallEvent()
	event.Reason = "reset the password"
	event.Tenant = &Tenant{ID: "t", Name: "Acme"}
	event.Actor.Name = "Ada"
	event.Actor.Email = "ada@example.com"
	event.Actor.Metadata = map[string]any{"email": hidden}
	event.Targets = []Target{{Name: "Tunde", Metadata: map[string]any{"name": hidden}}}
	event.Metadata = map[string]any{"note": "the token"}

	got, err := encodeEvent(event, "name", "email", "metadata", "actor", "targets", "changes", "reason")
	if err != nil {
		t.Fatal("the event was refused")
	}
	const want = `{"action":"a","reason":"reset the password","tenant":{"id":"t","name":"Acme"},` +
		`"actor":{"id":"u","name":"Ada","email":"ada@example.com","metadata":{"email":"[redacted]"}},` +
		`"targets":[{"name":"Tunde","metadata":{"name":"[redacted]"}}],"metadata":{"note":"the token"},` +
		`"redacted":["actor.metadata.email","targets.0.metadata.name"]}`
	if string(got) != want {
		t.Error("a fixed field was changed, or a listed key was not hidden")
	}
}

func TestRedactBeforeChecks(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{"inexact number", int64(9007199254740993)},
		{"NaN", math.NaN()},
		{"infinity", math.Inf(1)},
		{"channel", make(chan int)},
		{"duration", time.Second},
		{"not UTF-8", "\xff"},
		{"U+0000", "a\x00"},
		{"U+0000 in a key", map[string]any{"a\x00": 1}},
		{"failing MarshalJSON", failingValue{}},
		{"broken raw value", jsontext.Value(`{`)},
		{"oversized", strings.Repeat("x", 70_000)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, redacted := encodedMetadata(t, map[string]any{"password": tt.value})
			if got["password"] != "[redacted]" || !slices.Equal(redacted, []string{"metadata.password"}) {
				t.Errorf("%s under a hidden key was not hidden", tt.name)
			}

			event := smallEvent()
			event.Metadata = map[string]any{"x": tt.value}
			refused(t, event)
		})
	}

	t.Run("inexact number in a raw value", func(t *testing.T) {
		_, redacted := encodedMetadata(t, map[string]any{"r": jsontext.Value(`{"pin":9007199254740993}`)})
		if !slices.Equal(redacted, []string{"metadata.r.pin"}) {
			t.Error("the number was not hidden")
		}
	})

	t.Run("U+0000 in a raw value", func(t *testing.T) {
		_, redacted := encodedMetadata(t, map[string]any{"r": jsontext.Value(`{"pin":"a\u0000"}`)})
		if !slices.Equal(redacted, []string{"metadata.r.pin"}) {
			t.Error("the text was not hidden")
		}
	})

	t.Run("the list counts in the size", func(t *testing.T) {
		event := sized(t, maxEventSize, "x")
		event.Metadata = map[string]any{"pin": 1}

		invalid := refused(t, event)

		if invalid.Reason == "" {
			t.Error("the event was not refused for its size")
		}

		// Without the list the hidden event would fit.
		event.Reason = event.Reason[len(`,"metadata":{"pin":"[redacted]"}`):]
		if invalid := refused(t, event); invalid.Reason == "" {
			t.Error("the list was not counted")
		}
		event.Reason = event.Reason[len(`,"redacted":["metadata.pin"]`):]
		data, err := encodeEvent(event)
		if err != nil || len(data) != maxEventSize {
			t.Errorf("len = %d, want %d and no error", len(data), maxEventSize)
		}
	})
}

func TestRedactKeepsAppEvent(t *testing.T) {
	build := func() Event {
		event := smallEvent()
		event.Changes = Changes{"password": {From: hidden, To: hidden}, "p": {To: map[string]any{"pin": hidden}}}
		event.Actor.Metadata = map[string]any{"token": hidden}
		event.Targets = []Target{{Metadata: map[string]any{"secret": []any{hidden}}}}
		event.Metadata = map[string]any{
			"a":     []any{map[string]any{"nin": hidden}},
			"typed": map[string]string{"bvn": hidden},
			"login": &login{Password: hidden},
			"raw":   jsontext.Value(`{"pin":"` + hidden + `"}`),
		}
		return event
	}
	event := build()

	data, err := encodeEvent(event)
	if err != nil {
		t.Fatal("the event was refused")
	}
	if bytes.Contains(data, []byte(hidden)) {
		t.Error("the JSON holds a hidden value")
	}
	if !reflect.DeepEqual(event, build()) {
		t.Error("the app's event was changed")
	}
}

func TestRedactSwitchedOff(t *testing.T) {
	event := smallEvent()
	event.Changes = Changes{"apiKey": {To: hidden}}
	event.Metadata = map[string]any{"password": hidden}
	const want = `{"action":"a","actor":{"id":"u"},"changes":{"apiKey":"[redacted]"},"metadata":{"password":"[redacted]"},` +
		`"redacted":["changes.apiKey","metadata.password"]}`

	for name, config := range map[string]Config{
		"off": {Off: true, Redact: []string{"apiKey"}},
		"on":  {URL: testURL, APIKey: testKey, Redact: []string{"apiKey"}},
	} {
		t.Run(name, func(t *testing.T) {
			client, err := New(config)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			got, err := client.encode(event)
			if err != nil {
				t.Fatal("the event was refused")
			}
			if string(got) != want {
				t.Error("the event was not redacted as wanted")
			}
		})
	}
}

func TestRedactErrorsHideValues(t *testing.T) {
	secret := func(e *Event) {
		e.Metadata = map[string]any{"password": hidden}
		e.Changes = Changes{"token": {From: hidden, To: hidden}}
	}

	tests := []struct {
		name   string
		change func(*Event)
	}{
		{"no action", func(e *Event) { e.Action = "" }},
		{"inexact number", func(e *Event) { e.Metadata["n"] = int64(9007199254740993) }},
		{"oversized", func(e *Event) { e.Reason = strings.Repeat("x", 70_000) }},
		{"channel", func(e *Event) { e.Metadata["x"] = make(chan int) }},
		{"own MarshalJSON", func(e *Event) { e.Metadata["x"] = failingValue{} }},
		{"own error holds the value", func(e *Event) { e.Metadata["x"] = leakingValue{} }},
		{"broken raw value", func(e *Event) { e.Metadata["x"] = jsontext.Value(`{"pin":"` + hidden + `"`) }},
		{"raw value with a name twice", func(e *Event) {
			e.Metadata["x"] = jsontext.Value(`{"pin":"` + hidden + `","pin":"` + hidden + `"}`)
		}},
		{"own MarshalJSON under a hidden key", func(e *Event) {
			e.Action = ""
			e.Metadata["pin"] = leakingValue{}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := smallEvent()
			secret(&event)
			tt.change(&event)

			got, err := encodeEvent(event)

			var invalid *RefusedError
			if !errors.As(err, &invalid) || got != nil {
				t.Fatalf("%s: want a *RefusedError and no JSON", tt.name)
			}
			for _, verb := range []string{"%v", "%+v", "%#v"} {
				if strings.Contains(fmt.Sprintf(verb, invalid), "MARKER") {
					t.Errorf("%s: %s of the error repeats a value", tt.name, verb)
				}
			}
			if inner := errors.Unwrap(invalid); inner != nil {
				t.Errorf("%s: the error wraps %T", tt.name, inner)
			}
		})
	}
}

type leakingValue struct{}

func (leakingValue) MarshalJSON() ([]byte, error) {
	return nil, errors.New("cannot write " + hidden)
}

// The service's own tests run its check over this file too.
func TestRedactedExample(t *testing.T) {
	client, err := New(Config{Off: true, Redact: []string{"apiKey"}})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	event := Event{
		Action:  "account.credentials_reset",
		Actor:   Actor{ID: "user_12", Metadata: map[string]any{"pin": hidden}},
		Targets: []Target{{Type: "member", ID: "member_48", Metadata: map[string]any{"token": hidden}}},
		Changes: Changes{"apiKey": {From: hidden, To: hidden}, "role": {From: "viewer", To: "admin"}},
		Metadata: map[string]any{
			"attempts": []any{map[string]any{"password": hidden}},
		},
	}

	got, err := client.encode(event)
	if err != nil {
		t.Fatal("the event was refused")
	}
	if bytes.Contains(got, []byte(hidden)) {
		t.Fatal("the JSON holds a hidden value")
	}
	path := filepath.Join("testdata", "redacted.json")
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if !bytes.Equal(got, saved) {
		t.Errorf("%s is not what is encoded; run with -update if the change is wanted", path)
	}
}
