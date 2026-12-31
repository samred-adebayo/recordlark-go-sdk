package recordlark

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"maps"
	"math"
	"os"
	"strings"
	"testing"
)

// The reasons for a number, the first in the words of the service.
const (
	inexact   = "is a number that cannot be kept exactly; send it as a string"
	unwritten = "cannot be written as JSON"
)

// withMetadata is smallEvent with value in its metadata, under n.
func withMetadata(value any) Event {
	event := smallEvent()
	event.Metadata = map[string]any{"n": value}
	return event
}

// TestNumberTable gives every row of the shared table to the local check. The
// service's own tests read the same file.
func TestNumberTable(t *testing.T) {
	data, err := os.ReadFile("testdata/numbers/table.json")
	if err != nil {
		t.Fatalf("read the table: %v", err)
	}
	var rows []struct {
		Number   string `json:"number"`
		Accepted bool   `json:"accepted"`
	}
	if err := jsonv2.Unmarshal(data, &rows, jsonv2.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("decode the table: %v", err)
	}

	answers := map[bool]int{}
	for _, row := range rows {
		answers[row.Accepted]++
		t.Run(row.Number, func(t *testing.T) {
			event := withMetadata(json.Number(row.Number))

			if row.Accepted {
				if _, err := encodeEvent(event); err != nil {
					t.Errorf("encodeEvent() error = %v, want it accepted", err)
				}
				return
			}
			want := map[string]string{"metadata.n": inexact}
			if got := refused(t, event).Fields; !maps.Equal(got, want) {
				t.Errorf("Fields = %q, want %q", got, want)
			}
		})
	}
	if answers[true] == 0 || answers[false] == 0 {
		t.Errorf("the table has %d accepted and %d refused rows, want some of each", answers[true], answers[false])
	}
}

func TestEncodeGoNumbers(t *testing.T) {
	tests := []struct {
		name  string
		value any
		// sent is the value as it is in the JSON, or empty if it is refused.
		sent   string
		reason string
	}{
		{name: "int64 beyond a double", value: int64(9007199254740993), reason: inexact},
		{name: "negative int64 beyond a double", value: int64(-9007199254740993), reason: inexact},
		{name: "largest uint64", value: uint64(math.MaxUint64), reason: inexact},
		{name: "NaN", value: math.NaN(), reason: unwritten},
		{name: "infinity", value: math.Inf(1), reason: unwritten},
		{name: "negative infinity", value: math.Inf(-1), reason: unwritten},
		{name: "json.Number too big", value: json.Number("1e400"), reason: inexact},
		{name: "json.Number with too many digits", value: json.Number("0.10000000000000001"), reason: inexact},
		{name: "json.Number that is no number", value: json.Number("abc"), reason: unwritten},
		{name: "exact int64", value: int64(9007199254740992), sent: "9007199254740992"},
		{name: "exact uint64", value: uint64(9007199254740992), sent: "9007199254740992"},
		{name: "float64", value: float64(0.1), sent: "0.1"},
		{name: "float32", value: float32(0.1), sent: "0.1"},
		{name: "json.Number keeps its spelling", value: json.Number("1.0"), sent: "1.0"},
		{name: "large ID as a string", value: "9007199254740993", sent: `"9007199254740993"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := withMetadata(tt.value)

			if tt.sent == "" {
				want := map[string]string{"metadata.n": tt.reason}
				if got := refused(t, event).Fields; !maps.Equal(got, want) {
					t.Errorf("Fields = %q, want %q", got, want)
				}
				return
			}
			got, err := encodeEvent(event)
			if err != nil {
				t.Fatalf("encodeEvent() error = %v", err)
			}
			want := `{"action":"a","actor":{"id":"u"},"metadata":{"n":` + tt.sent + `}}`
			if string(got) != want {
				t.Errorf("encodeEvent() = %s, want %s", got, want)
			}
		})
	}
}

func TestEncodeNamesInexactNumbers(t *testing.T) {
	const big = int64(9007199254740993)
	type account struct {
		Balance int64 `json:"balance"`
	}

	tests := []struct {
		name   string
		change func(*Event)
		want   map[string]string
	}{
		{
			"metadata",
			func(e *Event) { e.Metadata = map[string]any{"big": big} },
			map[string]string{"metadata.big": inexact},
		},
		{
			"change from",
			func(e *Event) { e.Changes = Changes{"amount": {From: big, To: 1}} },
			map[string]string{"changes.amount.from": inexact},
		},
		{
			"change to",
			func(e *Event) { e.Changes = Changes{"amount": {From: 1, To: big}} },
			map[string]string{"changes.amount.to": inexact},
		},
		{
			"actor metadata",
			func(e *Event) { e.Actor.Metadata = map[string]any{"n": big} },
			map[string]string{"actor.metadata.n": inexact},
		},
		{
			"target metadata",
			func(e *Event) { e.Targets = []Target{{Metadata: map[string]any{"count": big}}} },
			map[string]string{"targets.0.metadata.count": inexact},
		},
		{
			"inside a list",
			func(e *Event) { e.Metadata = map[string]any{"list": []any{1, "two", big}} },
			map[string]string{"metadata.list.2": inexact},
		},
		{
			"inside the app's own struct",
			func(e *Event) { e.Metadata = map[string]any{"account": account{Balance: big}} },
			map[string]string{"metadata.account.balance": inexact},
		},
		{
			"key with a slash and a tilde",
			func(e *Event) { e.Metadata = map[string]any{"a/b~c": big} },
			map[string]string{"metadata.a/b~c": inexact},
		},
		{
			"two at once",
			func(e *Event) {
				e.Metadata = map[string]any{"big": big}
				e.Changes = Changes{"amount": {To: big}}
			},
			map[string]string{"metadata.big": inexact, "changes.amount.to": inexact},
		},
		{
			"with a missing action",
			func(e *Event) {
				e.Action = ""
				e.Metadata = map[string]any{"big": big}
			},
			map[string]string{"action": "is required", "metadata.big": inexact},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := smallEvent()
			tt.change(&event)

			if got := refused(t, event).Fields; !maps.Equal(got, tt.want) {
				t.Errorf("Fields = %q, want %q", got, tt.want)
			}
		})
	}

	t.Run("with a size over the limit", func(t *testing.T) {
		event := withMetadata(big)
		event.Reason = strings.Repeat("x", maxEventSize)

		invalid := refused(t, event)

		want := map[string]string{"metadata.n": inexact}
		if !maps.Equal(invalid.Fields, want) || !strings.Contains(invalid.Reason, "65,536 bytes") {
			t.Errorf("Fields = %q, Reason = %q, want the number and the size", invalid.Fields, invalid.Reason)
		}
	})
}

func TestEncodeErrorsHideNumbers(t *testing.T) {
	tests := []struct {
		name  string
		value any
		text  string
	}{
		{"int64", int64(9007199254740993), "900719925474099"},
		{"json.Number too big", json.Number("1e400"), "1e400"},
		{"json.Number with text", json.Number(marker), "MARKER"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			invalid := refused(t, withMetadata(tt.value))

			for _, verb := range []string{"%v", "%+v", "%#v"} {
				if text := fmt.Sprintf(verb, invalid); strings.Contains(text, tt.text) {
					t.Errorf("%s of the error repeats the number", verb)
				}
			}
		})
	}
}
