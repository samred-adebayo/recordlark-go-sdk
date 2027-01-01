package recordlark

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

// Tests with an httptest server never wait for time. Tests that do use a
// roundTrip inside synctest.Test, so they reach no network.

// oneSaved is the answer of the service that saved one event, and wantSaved is
// what it gives.
const oneSaved = `{"data":{"id":"evt_1","sequence":7,"receivedAt":"2026-01-01T00:00:00Z",` +
	`"integrity":{"algorithm":"sha256","previousHash":"h0","hash":"h1"}}}`

var wantSaved = Saved{ID: "evt_1", Sequence: 7, Hash: "h1"}

// triedRequest is one request a roundTrip was given.
type triedRequest struct {
	at        time.Duration
	key, body string
}

type tries struct {
	start time.Time

	mu   sync.Mutex
	list []triedRequest
}

// transport notes each request and answers it with respond. call counts from 0.
// It is made inside the bubble, so that its times count from the start.
func (tr *tries) transport(respond func(call int, r *http.Request) (*http.Response, error)) roundTrip {
	tr.start = time.Now()
	return func(r *http.Request) (*http.Response, error) {
		var body []byte
		if r.Body != nil {
			body, _ = io.ReadAll(r.Body)
		}
		tr.mu.Lock()
		call := len(tr.list)
		tr.list = append(tr.list, triedRequest{time.Since(tr.start), r.Header.Get("Idempotency-Key"), string(body)})
		tr.mu.Unlock()
		return respond(call, r)
	}
}

func (tr *tries) all() []triedRequest {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.list)
}

// always gives the same status and body to every request.
func always(status int, body string) func(int, *http.Request) (*http.Response, error) {
	return func(int, *http.Request) (*http.Response, error) { return answer(status, body), nil }
}

// waitClient is a client that is on and reaches only transport.
func waitClient(t *testing.T, transport roundTrip, config Config) *Client {
	t.Helper()
	config.URL, config.APIKey = testURL, testKey
	if config.HTTPClient == nil {
		config.HTTPClient = &http.Client{}
	}
	config.HTTPClient.Transport = transport
	client, err := New(config)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return client
}

func TestRecordAndWaitRequest(t *testing.T) {
	event := smallEvent()
	event.Actor.Name = "Zoë 東京"
	event.Metadata = map[string]any{"password": "hunter2", "apiKey": "own-secret", "note": "<a&b>"}
	data, err := encodeEvent(event, "apiKey")
	if err != nil {
		t.Fatalf("encodeEvent() error = %v", err)
	}
	for _, hidden := range []string{"hunter2", "own-secret"} {
		if strings.Contains(string(data), hidden) {
			t.Fatalf("data = %s, holds %q", data, hidden)
		}
	}

	tests := []struct {
		name, suffix, path, key string
	}{
		{"no base path", "", "/v1/events", "k1"},
		{"a base path and a slash", "/base/", "/base/v1/events", "Zoë 東京"},
		{"no key given", "", "/v1/events", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var requests []*http.Request
			var bodies []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("reading the request: %v", err)
				}
				mu.Lock()
				requests = append(requests, r.Clone(context.Background()))
				bodies = append(bodies, string(body))
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				io.WriteString(w, oneSaved)
			}))
			defer server.Close()
			client, err := New(Config{URL: server.URL + tt.suffix, APIKey: testKey, Redact: []string{"apiKey"}})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}

			saved, err := client.RecordAndWait(t.Context(), event, WithDedupeKey(tt.key))

			if err != nil || saved != wantSaved {
				t.Fatalf("RecordAndWait() = %+v, %v, want %+v", saved, err, wantSaved)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(requests) != 1 {
				t.Fatalf("%d requests, want 1", len(requests))
			}
			got := requests[0]
			if got.Method != http.MethodPost || got.URL.Path != tt.path {
				t.Errorf("request = %s %s, want POST %s", got.Method, got.URL.Path, tt.path)
			}
			for name, want := range map[string]string{
				"Authorization":  "Bearer " + testKey,
				"Content-Type":   "application/json",
				"Recordlark-SDK": "go/0.1.1",
			} {
				if values := got.Header.Values(name); len(values) != 1 || values[0] != want {
					t.Errorf("header %s = %q, want %q", name, values, want)
				}
			}
			keys := got.Header.Values("Idempotency-Key")
			switch {
			case len(keys) != 1:
				t.Errorf("Idempotency-Key = %q, want it once", keys)
			case tt.key == "" && len(keys[0]) != 26:
				t.Errorf("Idempotency-Key = %q, want 26 characters", keys[0])
			case tt.key != "" && keys[0] != tt.key:
				t.Errorf("Idempotency-Key = %q, want %q", keys[0], tt.key)
			}
			if bodies[0] != string(data) {
				t.Errorf("body = %s, want %s", bodies[0], data)
			}
		})
	}
}

func TestRecordAndWaitSaved(t *testing.T) {
	for name, status := range map[string]int{"201": http.StatusCreated, "200": http.StatusOK} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				queued := newFakeSender(nil)
				sent := &tries{}
				client := testClient(t, Config{HTTPClient: &http.Client{
					Transport: sent.transport(always(status, oneSaved)),
				}}, queued.send)
				recordMany(t, client, "e", 3)
				start := time.Now()

				saved, err := client.RecordAndWait(t.Context(), smallEvent())

				if err != nil || saved != wantSaved {
					t.Errorf("RecordAndWait() = %+v, %v, want %+v", saved, err, wantSaved)
				}
				if waited := time.Since(start); waited != 0 {
					t.Errorf("waited %v, want no time", waited)
				}
				if n := len(sent.all()); n != 1 {
					t.Errorf("%d requests, want 1", n)
				}
				if n := len(queued.sent()); n != 0 {
					t.Errorf("%d batches were sent before Close, want 0", n)
				}
				if err := closeWithin(t, client, time.Second); err != nil {
					t.Errorf("Close() error = %v", err)
				}
			})
		})
	}
}

func TestRecordAndWaitRetries(t *testing.T) {
	respond := func(status int, body string) func(*http.Request) (*http.Response, error) {
		return func(*http.Request) (*http.Response, error) { return answer(status, body), nil }
	}
	tests := []struct {
		name    string
		timeout time.Duration
		first   func(*http.Request) (*http.Response, error)
	}{
		{name: "408", first: respond(408, "")},
		{name: "429", first: respond(429, "")},
		{name: "500", first: respond(500, "")},
		{name: "503", first: respond(503, "")},
		{name: "599", first: respond(599, "")},
		{name: "a transport error", first: func(*http.Request) (*http.Response, error) {
			return nil, errors.New("no route")
		}},
		{name: "the app's own client timeout", timeout: time.Second, first: neverAnswers},
		{name: "a cut-off body", first: func(*http.Request) (*http.Response, error) {
			response := answer(201, "")
			response.Body = io.NopCloser(io.MultiReader(strings.NewReader(oneSaved), iotest.ErrReader(io.ErrUnexpectedEOF)))
			return response, nil
		}},
		{name: "HTML with 200", first: respond(200, "<html><body>OK</body></html>")},
		{name: "no id", first: respond(201, strings.Replace(oneSaved, `"id":"evt_1",`, "", 1))},
		{name: "no sequence", first: respond(201, strings.Replace(oneSaved, `"sequence":7,`, "", 1))},
		{name: "a sequence below 1", first: respond(201, strings.Replace(oneSaved, `"sequence":7,`, `"sequence":-1,`, 1))},
		{name: "no hash", first: respond(200, strings.Replace(oneSaved, `,"hash":"h1"`, "", 1))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sent := &tries{}
				client := waitClient(t, sent.transport(func(call int, r *http.Request) (*http.Response, error) {
					if call == 0 {
						return tt.first(r)
					}
					return answer(http.StatusCreated, oneSaved), nil
				}), Config{HTTPClient: &http.Client{Timeout: tt.timeout}})

				saved, err := client.RecordAndWait(t.Context(), smallEvent())

				if err != nil || saved != wantSaved {
					t.Fatalf("RecordAndWait() = %+v, %v, want %+v", saved, err, wantSaved)
				}
				got := sent.all()
				if len(got) != 2 || got[0].key == "" || got[0].key != got[1].key || got[0].body != got[1].body {
					t.Errorf("requests = %+v, want two with the same key and bytes", got)
				}
				if n := client.NotSaved(); n != 0 {
					t.Errorf("NotSaved() = %d, want 0", n)
				}
			})
		})
	}
}

func TestRecordAndWaitStops(t *testing.T) {
	ms := func(values ...int) []time.Duration {
		times := make([]time.Duration, len(values))
		for i, v := range values {
			times[i] = time.Duration(v) * time.Millisecond
		}
		return times
	}
	unavailable := always(503, "")
	silent := func(_ int, r *http.Request) (*http.Response, error) { return neverAnswers(r) }
	fiveSeconds := ms(0, 100, 300, 700, 1500, 2500, 3500, 4500)

	tests := []struct {
		name        string
		waitTimeout time.Duration
		deadline    time.Duration // of the context; 0 for none
		cancelAt    time.Duration // when the context is cancelled; 0 for never
		respond     func(int, *http.Request) (*http.Response, error)
		tries       []time.Duration
		after       time.Duration
		ends        error
		met         string
	}{
		{name: "always 503", respond: unavailable, tries: fiveSeconds,
			after: 5 * time.Second, ends: context.DeadlineExceeded, met: "status 503"},
		{name: "a service that never answers", respond: silent, tries: ms(0),
			after: 5 * time.Second, ends: context.DeadlineExceeded, met: "no answer"},
		{name: "WaitTimeout of 2 seconds", waitTimeout: 2 * time.Second, respond: unavailable,
			tries: ms(0, 100, 300, 700, 1500), after: 2 * time.Second, ends: context.DeadlineExceeded, met: "status 503"},
		{name: "a deadline shorter than WaitTimeout", deadline: time.Second, respond: unavailable,
			tries: ms(0, 100, 300, 700), after: time.Second, ends: context.DeadlineExceeded, met: "status 503"},
		{name: "a deadline longer than WaitTimeout", waitTimeout: time.Second, deadline: 5 * time.Second,
			respond: unavailable, tries: fiveSeconds,
			after: 5 * time.Second, ends: context.DeadlineExceeded, met: "status 503"},
		{name: "a cancel during a wait", cancelAt: 250 * time.Millisecond, respond: unavailable,
			tries: ms(0, 100), after: 250 * time.Millisecond, ends: context.Canceled, met: "status 503"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sent := &tries{}
				client := waitClient(t, sent.transport(tt.respond), Config{WaitTimeout: tt.waitTimeout})
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				if tt.deadline > 0 {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, tt.deadline)
					defer stop()
				}
				if tt.cancelAt > 0 {
					time.AfterFunc(tt.cancelAt, func() { cancel(errors.New("MARKER-cause")) })
				}
				start := time.Now()

				saved, err := client.RecordAndWait(ctx, smallEvent())

				var refused *RefusedError
				if saved != (Saved{}) || !errors.Is(err, ErrNotConfirmed) || !errors.Is(err, tt.ends) || errors.As(err, &refused) {
					t.Fatalf("RecordAndWait() = %+v, %v, want not confirmed and %v", saved, err, tt.ends)
				}
				if !strings.Contains(err.Error(), tt.met) || strings.Contains(err.Error(), "MARKER") {
					t.Errorf("error = %q, want %q and no cause", err, tt.met)
				}
				if waited := time.Since(start); waited != tt.after {
					t.Errorf("waited %v, want %v", waited, tt.after)
				}
				var at []time.Duration
				for _, try := range sent.all() {
					at = append(at, try.at)
				}
				if !slices.Equal(at, tt.tries) {
					t.Errorf("tries at %v, want %v", at, tt.tries)
				}
				if n := client.NotSaved(); n != 1 {
					t.Errorf("NotSaved() = %d, want 1", n)
				}
			})
		})
	}

	t.Run("a context that ended before the call", func(t *testing.T) {
		sent := &tries{}
		client := waitClient(t, sent.transport(always(201, oneSaved)), Config{})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := client.RecordAndWait(ctx, smallEvent())

		if !errors.Is(err, ErrNotConfirmed) || !errors.Is(err, context.Canceled) {
			t.Errorf("error = %v, want not confirmed and canceled", err)
		}
		if n := len(sent.all()); n != 0 {
			t.Errorf("%d requests, want 0", n)
		}

		// The checks come first.
		var refused *RefusedError
		if _, err := client.RecordAndWait(ctx, Event{}); !errors.As(err, &refused) {
			t.Errorf("error for a bad event = %v, want a *RefusedError", err)
		}
	})

	t.Run("an answer that arrives as the context ends", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sent := &tries{}
		client := waitClient(t, sent.transport(func(int, *http.Request) (*http.Response, error) {
			cancel()
			return answer(http.StatusCreated, oneSaved), nil
		}), Config{})

		saved, err := client.RecordAndWait(ctx, smallEvent())

		if err != nil || saved != wantSaved {
			t.Errorf("RecordAndWait() = %+v, %v, want %+v", saved, err, wantSaved)
		}
	})
}

func TestRecordAndWaitRefused(t *testing.T) {
	const invalid = "the service says the event is not valid"
	refusals := []struct {
		name   string
		status int
		body   string
		fields map[string]string
		reason string
	}{
		{name: "422 with fields", status: 422,
			body:   `{"message":"no","errors":{"actor.id":"is required","action":"is wrong"}}`,
			fields: map[string]string{"actor.id": "is required", "action": "is wrong"}},
		{name: "422 with the header's name", status: 422,
			body:   `{"message":"no","errors":{"Idempotency-Key":"is too long"}}`,
			fields: map[string]string{"dedupeKey": "is too long"}},
		{name: "422 with no errors", status: 422, body: `{"message":"no"}`, reason: invalid},
		{name: "422 that cannot be read", status: 422, body: `{"errors":{"a":"b"},`, reason: invalid},
		{name: "409", status: 409, body: `{"message":"no"}`,
			reason: "the dedupe key was used for an event with other content"},
		{name: "401", status: 401, body: `{"message":"no"}`, reason: "the service refused the API key"},
		{name: "400", status: 400, body: `{"message":"no"}`, reason: "the service could not read the event"},
		{name: "402 for a usage limit", status: 402, body: `{"message":"MARKER","reason":"limit"}`,
			reason: "a usage limit is reached"},
	}
	for _, tt := range refusals {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer server.Close()
			client, err := New(Config{URL: server.URL, APIKey: testKey})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}

			saved, err := client.RecordAndWait(t.Context(), smallEvent())

			var refused *RefusedError
			if saved != (Saved{}) || !errors.As(err, &refused) || errors.Is(err, ErrNotConfirmed) {
				t.Fatalf("RecordAndWait() = %+v, %v, want a *RefusedError", saved, err)
			}
			if strings.Contains(err.Error(), "MARKER") {
				t.Errorf("error = %q, repeats the service's message", err)
			}
			if !maps.Equal(refused.Fields, tt.fields) || refused.Reason != tt.reason {
				t.Errorf("refused = %v, %q, want %v, %q", refused.Fields, refused.Reason, tt.fields, tt.reason)
			}
			if requests.Load() != 1 || client.NotSaved() != 1 {
				t.Errorf("%d requests and NotSaved() = %d, want 1 and 1", requests.Load(), client.NotSaved())
			}
		})
	}

	others := []struct {
		status int
		body   string
		names  string
	}{
		{301, "", "redirect"},
		{307, "", "redirect"},
		{404, "", "status 404"},
		{204, "", "status 204"},
		// Only a 402 with this reason at the top of its body is a usage limit.
		{402, "", "status 402"},
		{402, `{"message":"elsewhere"}`, "status 402"},
		{402, `{"message":"limit","reason":"elsewhere"}`, "status 402"},
		{402, `{"reason":"Limit"}`, "status 402"},
		{402, `{"reason":["limit"]}`, "status 402"},
		{402, `{"data":{"reason":"limit"}}`, "status 402"},
		{402, `{"reason":"limit"`, "status 402"},
		{402, `<p>limit</p>`, "status 402"},
		{403, `{"reason":"limit"}`, "status 403"},
	}
	for _, tt := range others {
		t.Run(fmt.Sprint(tt.status, " ", tt.body), func(t *testing.T) {
			var requests, followed atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/events" {
					followed.Add(1)
					return
				}
				requests.Add(1)
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer server.Close()
			client, err := New(Config{URL: server.URL, APIKey: testKey})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}

			_, err = client.RecordAndWait(t.Context(), smallEvent())

			var refused *RefusedError
			if !errors.Is(err, ErrNotConfirmed) || errors.As(err, &refused) {
				t.Fatalf("error = %v, want not confirmed", err)
			}
			if !strings.Contains(err.Error(), tt.names) || strings.Contains(err.Error(), "elsewhere") {
				t.Errorf("error = %q, want it to name %q and no address", err, tt.names)
			}
			if requests.Load() != 1 || followed.Load() != 0 || client.NotSaved() != 1 {
				t.Errorf("%d requests, %d followed, NotSaved() = %d, want 1, 0 and 1",
					requests.Load(), followed.Load(), client.NotSaved())
			}
		})
	}
}

func TestRecordAndWaitKeepsNothing(t *testing.T) {
	for name, status := range map[string]int{"after a refusal": 422, "after a timeout": 503} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sent := &tries{}
				lost := &reports{}
				client := waitClient(t, sent.transport(always(status, "")), Config{OnError: lost.add})
				for range 2 {
					if _, err := client.RecordAndWait(t.Context(), smallEvent()); err == nil {
						t.Fatal("RecordAndWait() error = nil, want one")
					}
				}
				made := len(sent.all())

				<-time.After(time.Minute)
				closeErr := closeWithin(t, client, time.Second)

				if closeErr != nil {
					t.Errorf("Close() error = %v, want nil", closeErr)
				}
				if n := len(sent.all()); n != made {
					t.Errorf("%d more requests, want none", n-made)
				}
				if got := lost.all(); len(got) != 0 {
					t.Errorf("OnError was called with %v", got)
				}
				if n := client.NotSaved(); n != 2 {
					t.Errorf("NotSaved() = %d, want 2", n)
				}
			})
		})
	}

	tests := []struct {
		name     string
		off      bool
		closed   bool
		event    Event
		refused  bool
		want     error
		notSaved int64
	}{
		{name: "a bad event", event: Event{}, refused: true, notSaved: 1},
		{name: "a closed client", closed: true, event: smallEvent(), want: ErrClosed, notSaved: 1},
		{name: "an off client", off: true, event: smallEvent()},
		{name: "a bad event on an off client", off: true, event: Event{}, refused: true, notSaved: 1},
		{name: "a closed off client", off: true, closed: true, event: smallEvent(), want: ErrClosed, notSaved: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sent := &tries{}
			client := waitClient(t, sent.transport(always(201, oneSaved)), Config{Off: tt.off})
			if tt.closed {
				if err := client.Close(t.Context()); err != nil {
					t.Fatalf("Close() error = %v", err)
				}
			}

			saved, err := client.RecordAndWait(t.Context(), tt.event)

			var refused *RefusedError
			switch {
			case tt.refused:
				if !errors.As(err, &refused) {
					t.Errorf("error = %v, want a *RefusedError", err)
				}
			case !errors.Is(err, tt.want):
				t.Errorf("error = %v, want %v", err, tt.want)
			}
			if saved != (Saved{}) {
				t.Errorf("saved = %+v, want none", saved)
			}
			if n := len(sent.all()); n != 0 {
				t.Errorf("%d requests, want 0", n)
			}
			if n := client.NotSaved(); n != tt.notSaved {
				t.Errorf("NotSaved() = %d, want %d", n, tt.notSaved)
			}
		})
	}
}

func TestRecordAndWaitDedupeKey(t *testing.T) {
	refusedKeys := map[string]string{
		"a leading space":  " MARKER",
		"a trailing space": "MARKER ",
		"a tab":            "MARKER\tkey",
		"a newline":        "MARKER\nkey",
		"a return":         "MARKER\rkey",
		"the byte 0x7F":    "MARKER\x7fkey",
		"U+0000":           "MARKER\x00key",
		"not UTF-8":        "MARKER\xffkey",
	}
	for name, key := range refusedKeys {
		for _, off := range []bool{false, true} {
			t.Run(name+map[bool]string{false: ", on", true: ", off"}[off], func(t *testing.T) {
				sent := &tries{}
				client := waitClient(t, sent.transport(always(201, oneSaved)), Config{Off: off})

				_, err := client.RecordAndWait(t.Context(), smallEvent(), WithDedupeKey(key))

				var refused *RefusedError
				if !errors.As(err, &refused) || refused.Fields["dedupeKey"] == "" || errors.Is(err, ErrNotConfirmed) {
					t.Fatalf("error = %v, want a *RefusedError on dedupeKey", err)
				}
				if strings.Contains(err.Error(), "MARKER") {
					t.Errorf("error = %q, repeats the key", err)
				}
				if len(sent.all()) != 0 || client.NotSaved() != 1 {
					t.Errorf("%d requests and NotSaved() = %d, want 0 and 1", len(sent.all()), client.NotSaved())
				}
			})
		}
	}

	t.Run("an inner space", func(t *testing.T) {
		sent := &tries{}
		client := waitClient(t, sent.transport(always(201, oneSaved)), Config{})

		if _, err := client.RecordAndWait(t.Context(), smallEvent(), WithDedupeKey("loan 7 東京")); err != nil {
			t.Fatalf("RecordAndWait() error = %v", err)
		}
		if got := sent.all(); len(got) != 1 || got[0].key != "loan 7 東京" {
			t.Errorf("requests = %+v, want one with the key", got)
		}
	})
}

func TestRecordAndWaitHidesAPIKey(t *testing.T) {
	const marker = "MARKER-text"
	text := testKey + " " + marker
	// The names and reasons of the fields are the point of a 422, so only the
	// key is hidden in them.
	fields := `{"message":"` + text + `","errors":{"` + testKey + `":"bad ` + testKey + `"}}`
	body := `{"message":"` + text + `","errors":{"` + text + `":"` + text + `"}}`

	respond := func(status int, body string) roundTrip {
		return func(*http.Request) (*http.Response, error) {
			response := answer(status, body)
			response.Header.Set("Location", "https://elsewhere.example.com/"+testKey+"/"+marker)
			return response, nil
		}
	}
	tests := []struct {
		name      string
		transport roundTrip
	}{
		{"422", respond(422, fields)},
		{"a 201 that cannot be read", respond(201, text)},
		{"a redirect", respond(307, body)},
		{"400", respond(400, body)},
		{"401", respond(401, body)},
		{"404", respond(404, body)},
		{"409", respond(409, body)},
		{"500", respond(500, body)},
		{"a transport error", func(*http.Request) (*http.Response, error) { return nil, errors.New(text) }},
		{"a Location that cannot be read", func(*http.Request) (*http.Response, error) {
			response := answer(307, body)
			response.Header.Set("Location", "http://[::1/"+testKey+marker)
			return response, nil
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := waitClient(t, tt.transport, Config{})

				_, err := client.RecordAndWait(t.Context(), smallEvent())

				if err == nil {
					t.Fatal("RecordAndWait() error = nil, want one")
				}
				for _, secret := range []string{testKey, marker} {
					if strings.Contains(err.Error(), secret) {
						t.Errorf("error = %q, holds %q", err, secret)
					}
				}
			})
		})
	}
}
