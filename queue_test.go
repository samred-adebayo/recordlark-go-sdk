package recordlark

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Every test here that starts the goroutine or looks at the time runs under
// synctest.Test, and closes its client before the bubble ends.

// answerFunc scripts one answer of a fakeSender. call counts from 0.
type answerFunc func(ctx context.Context, call int, batch []item) ([]error, bool)

// sentBatch is one call of the sender: when it was made and with what.
type sentBatch struct {
	at    time.Duration
	batch []item
}

func (s sentBatch) keys() []string {
	keys := make([]string, len(s.batch))
	for i, item := range s.batch {
		keys[i] = item.key
	}
	return keys
}

// fakeSender notes every call. With no script, every event is saved. It is made
// inside the bubble, so that its times count from the start of the test.
type fakeSender struct {
	start  time.Time
	answer answerFunc

	mu    sync.Mutex
	calls []sentBatch
}

func newFakeSender(answer answerFunc) *fakeSender {
	return &fakeSender{start: time.Now(), answer: answer}
}

func (f *fakeSender) send(ctx context.Context, batch []item) ([]error, bool) {
	f.mu.Lock()
	call := len(f.calls)
	f.calls = append(f.calls, sentBatch{time.Since(f.start), slices.Clone(batch)})
	f.mu.Unlock()
	if f.answer != nil {
		return f.answer(ctx, call, batch)
	}
	return allSaved(batch)
}

func (f *fakeSender) sent() []sentBatch {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// keys are the keys of every call, in the order they were handed over.
func (f *fakeSender) keys() []string {
	var keys []string
	for _, call := range f.sent() {
		keys = append(keys, call.keys()...)
	}
	return keys
}

func allSaved(batch []item) ([]error, bool) {
	return make([]error, len(batch)), false
}

// blocked answers only when its context ends.
func blocked(ctx context.Context, _ int, _ []item) ([]error, bool) {
	<-ctx.Done()
	return nil, true
}

func tryAgain(context.Context, int, []item) ([]error, bool) {
	return nil, true
}

// reports collects what OnError is given.
type reports struct {
	mu   sync.Mutex
	list []Failure
}

func (r *reports) add(failure Failure) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.list = append(r.list, failure)
}

func (r *reports) all() []Failure {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.list)
}

func testClient(t *testing.T, config Config, send sendFunc) *Client {
	t.Helper()
	config.URL, config.APIKey = testURL, testKey
	client, err := newClient(config, send, defaultBatchSize)
	if err != nil {
		t.Fatalf("newClient() error = %v", err)
	}
	return client
}

func mustRecord(t *testing.T, client *Client, key string) {
	t.Helper()
	if err := client.Record(t.Context(), smallEvent(), WithDedupeKey(key)); err != nil {
		t.Fatalf("Record(%q) error = %v", key, err)
	}
}

// recordMany records the events named prefix-0 up to prefix-(n-1) and returns
// their keys.
func recordMany(t *testing.T, client *Client, prefix string, n int) []string {
	t.Helper()
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%d", prefix, i)
		mustRecord(t, client, keys[i])
	}
	return keys
}

// closeWithin closes the client, giving it at most limit.
func closeWithin(t *testing.T, client *Client, limit time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	return client.Close(ctx)
}

// endedContext is a context that has already ended.
func endedContext(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func sizes(calls []sentBatch) []int {
	var sizes []int
	for _, call := range calls {
		sizes = append(sizes, len(call.batch))
	}
	return sizes
}

func times(calls []sentBatch) []time.Duration {
	var times []time.Duration
	for _, call := range calls {
		times = append(times, call.at)
	}
	return times
}

// checkCalls compares when each batch went out and how many events it held.
func checkCalls(t *testing.T, sender *fakeSender, wantTimes []time.Duration, wantSizes []int) {
	t.Helper()
	synctest.Wait()
	calls := sender.sent()
	if got := times(calls); !slices.Equal(got, wantTimes) {
		t.Errorf("sent at %v, want %v", got, wantTimes)
	}
	if got := sizes(calls); !slices.Equal(got, wantSizes) {
		t.Errorf("batch sizes = %v, want %v", got, wantSizes)
	}
}

func TestBatches(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T, client *Client, sender *fakeSender)
	}{
		{"99 wait the full second", func(t *testing.T, client *Client, sender *fakeSender) {
			keys := recordMany(t, client, "e", 99)
			synctest.Sleep(time.Second - 1)
			checkCalls(t, sender, nil, nil)
			synctest.Sleep(1)
			checkCalls(t, sender, []time.Duration{time.Second}, []int{99})
			if !slices.Equal(sender.keys(), keys) {
				t.Error("events did not go in the order they were recorded")
			}
		}},
		{"the 100th sends at once", func(t *testing.T, client *Client, sender *fakeSender) {
			recordMany(t, client, "e", 99)
			checkCalls(t, sender, nil, nil)
			mustRecord(t, client, "last")
			checkCalls(t, sender, []time.Duration{0}, []int{100})
		}},
		{"250 go as 100, 100 and 50", func(t *testing.T, client *Client, sender *fakeSender) {
			keys := recordMany(t, client, "e", 250)
			synctest.Sleep(time.Second)
			checkCalls(t, sender, []time.Duration{0, 0, time.Second}, []int{100, 100, 50})
			if !slices.Equal(sender.keys(), keys) {
				t.Error("events did not go in the order they were recorded")
			}
		}},
		{"one event goes after exactly one second", func(t *testing.T, client *Client, sender *fakeSender) {
			synctest.Sleep(10 * time.Second)
			mustRecord(t, client, "only")
			synctest.Sleep(time.Minute)
			checkCalls(t, sender, []time.Duration{11 * time.Second}, []int{1})
		}},
		{"the second is counted from the oldest", func(t *testing.T, client *Client, sender *fakeSender) {
			mustRecord(t, client, "first")
			synctest.Sleep(900 * time.Millisecond)
			mustRecord(t, client, "second")
			synctest.Sleep(time.Minute)
			checkCalls(t, sender, []time.Duration{time.Second}, []int{2})
		}},
		{"an event during a slow send is timed from its own arrival", func(t *testing.T, client *Client, sender *fakeSender) {
			sender.answer = func(_ context.Context, call int, batch []item) ([]error, bool) {
				if call == 0 {
					time.Sleep(5 * time.Second)
				}
				return allSaved(batch)
			}
			mustRecord(t, client, "first")
			synctest.Sleep(5500 * time.Millisecond)
			mustRecord(t, client, "second")
			synctest.Sleep(time.Minute)
			checkCalls(t, sender, []time.Duration{time.Second, 6500 * time.Millisecond}, []int{1, 1})
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sender := newFakeSender(nil)
				client := testClient(t, Config{}, sender.send)

				tt.run(t, client, sender)

				if err := closeWithin(t, client, time.Second); err != nil {
					t.Errorf("Close() error = %v", err)
				}
			})
		})
	}
}

func TestTryAgain(t *testing.T) {
	t.Run("the waits double up to 30 seconds and reset after a success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(func(_ context.Context, call int, batch []item) ([]error, bool) {
				if call < 7 || call == 8 {
					return nil, true
				}
				return allSaved(batch)
			})
			client := testClient(t, Config{}, sender.send)

			mustRecord(t, client, "first")
			synctest.Sleep(5 * time.Minute)
			mustRecord(t, client, "second")
			synctest.Sleep(5 * time.Minute)

			calls := sender.sent()
			if len(calls) != 10 {
				t.Fatalf("%d calls, want 10", len(calls))
			}
			var waits []time.Duration
			for i := range 7 {
				waits = append(waits, (calls[i+1].at-calls[i].at)/time.Second)
			}
			if want := []time.Duration{1, 2, 4, 8, 16, 30, 30}; !slices.Equal(waits, want) {
				t.Errorf("waits in seconds = %d, want %d", waits, want)
			}
			if got := calls[9].at - calls[8].at; got != time.Second {
				t.Errorf("wait after a success = %v, want 1s", got)
			}
			if err := closeWithin(t, client, time.Second); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		})
	})

	t.Run("the same events in the same order with the same keys", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(func(_ context.Context, call int, batch []item) ([]error, bool) {
				if call < 2 {
					return nil, true
				}
				return allSaved(batch)
			})
			client := testClient(t, Config{}, sender.send)
			for _, key := range []string{"", "own", ""} {
				mustRecord(t, client, key)
			}
			synctest.Sleep(time.Minute)

			calls := sender.sent()
			if len(calls) != 3 {
				t.Fatalf("%d calls, want 3", len(calls))
			}
			for _, call := range calls[1:] {
				same := slices.EqualFunc(call.batch, calls[0].batch, func(a, b item) bool {
					return a.key == b.key && a.action == b.action && bytes.Equal(a.data, b.data)
				})
				if !same {
					t.Errorf("batch with keys %q differs from the first, %q", call.keys(), calls[0].keys())
				}
			}
			if err := closeWithin(t, client, time.Second); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		})
	})

	t.Run("new events do not cut a wait short", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(func(_ context.Context, call int, batch []item) ([]error, bool) {
				if call < 4 {
					return nil, true
				}
				return allSaved(batch)
			})
			client := testClient(t, Config{}, sender.send)
			mustRecord(t, client, "first")
			// Calls at 1, 2, 4 and 8 seconds, and the next at 16.
			synctest.Sleep(9 * time.Second)
			recordMany(t, client, "new", 150)
			synctest.Sleep(7*time.Second - 1)
			if got := len(sender.sent()); got != 4 {
				t.Errorf("%d calls during the wait, want 4", got)
			}
			synctest.Sleep(1)

			s := time.Second
			checkCalls(t, sender,
				[]time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 16 * s, 16 * s},
				[]int{1, 1, 1, 1, 1, 100, 50})
			if err := closeWithin(t, client, time.Second); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		})
	})

	t.Run("an hour of failures loses nothing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var up time.Time
			sender := newFakeSender(func(_ context.Context, _ int, batch []item) ([]error, bool) {
				if time.Now().Before(up) {
					return nil, true
				}
				return allSaved(batch)
			})
			up = time.Now().Add(time.Hour)
			lost := &reports{}
			client := testClient(t, Config{OnError: lost.add}, sender.send)
			keys := recordMany(t, client, "e", 3)
			synctest.Sleep(time.Hour + time.Minute)

			calls := sender.sent()
			if last := calls[len(calls)-1]; !slices.Equal(last.keys(), keys) {
				t.Errorf("last batch = %q, want %q", last.keys(), keys)
			}
			if got := lost.all(); len(got) != 0 || client.NotSaved() != 0 {
				t.Errorf("reports = %d, NotSaved() = %d, want 0 and 0", len(got), client.NotSaved())
			}
			if err := closeWithin(t, client, time.Second); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		})
	})
}

// A service that takes no more for now says 503 or 429. What is recorded then
// is sent again as it was, and nothing is reported as lost.
func TestLimitedThenSaved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refusals := []int{503, 429, 503, 429}
		var (
			mu     sync.Mutex
			bodies []string
		)
		transport := roundTrip(func(r *http.Request) (*http.Response, error) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			defer mu.Unlock()
			bodies = append(bodies, string(body))
			if call := len(bodies) - 1; call < len(refusals) {
				response := answer(refusals[call], `{"message":"send the request again"}`)
				response.Header.Set("Retry-After", "1")
				return response, nil
			}
			return answer(http.StatusOK, savedAnswer(3)), nil
		})
		lost := &reports{}
		client, err := New(Config{
			URL: testURL, APIKey: testKey, OnError: lost.add, HTTPClient: &http.Client{Transport: transport},
		})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		recordMany(t, client, "limited", 3)

		time.Sleep(time.Minute)

		if err := closeWithin(t, client, time.Second); err != nil {
			t.Errorf("Close() error = %v", err)
		}
		if len(bodies) != len(refusals)+1 {
			t.Fatalf("%d requests, want %d", len(bodies), len(refusals)+1)
		}
		// The same bytes, so the same dedupe keys in the same order.
		for i, body := range bodies {
			if body != bodies[0] {
				t.Errorf("request %d = %s, want %s", i, body, bodies[0])
			}
		}
		first := strings.Index(bodies[0], "limited-0")
		second := strings.Index(bodies[0], "limited-1")
		third := strings.Index(bodies[0], "limited-2")
		if first < 0 || second < first || third < second {
			t.Errorf("request = %s, want the three keys in order", bodies[0])
		}
		if got := lost.all(); len(got) != 0 || client.NotSaved() != 0 {
			t.Errorf("reports = %d, NotSaved() = %d, want 0 and 0", len(got), client.NotSaved())
		}
	})
}

func TestReports(t *testing.T) {
	t.Run("each refused or dropped event once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			refusal := &RefusedError{Reason: "not taken"}
			drop := errors.New("no room")
			sender := newFakeSender(func(context.Context, int, []item) ([]error, bool) {
				return []error{nil, refusal, drop}, false
			})
			lost := &reports{}
			client := testClient(t, Config{OnError: lost.add}, sender.send)
			recordMany(t, client, "e", 3)
			synctest.Sleep(time.Hour)

			want := []Failure{{"e-1", "a", refusal}, {"e-2", "a", drop}}
			if got := lost.all(); !slices.Equal(got, want) {
				t.Errorf("reports = %v, want %v", got, want)
			}
			if got := len(sender.sent()); got != 1 {
				t.Errorf("%d calls, want 1", got)
			}
			if got := client.NotSaved(); got != 2 {
				t.Errorf("NotSaved() = %d, want 2", got)
			}
			if err := closeWithin(t, client, time.Second); err == nil {
				t.Error("Close() error = nil, want one for the lost events")
			}
		})
	})

	t.Run("OnError can record", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(func(_ context.Context, call int, batch []item) ([]error, bool) {
				if call == 0 {
					return []error{errors.New("no room")}, false
				}
				return allSaved(batch)
			})
			var client *Client
			client = testClient(t, Config{MaxWaiting: 1, OnError: func(Failure) {
				// The lost event has already left, so there is room for one.
				if err := client.Record(context.Background(), smallEvent(), WithDedupeKey("again")); err != nil {
					t.Errorf("Record() in OnError: %v", err)
				}
				if got := client.NotSaved(); got != 1 {
					t.Errorf("NotSaved() in OnError = %d, want 1", got)
				}
			}}, sender.send)
			mustRecord(t, client, "first")
			synctest.Sleep(time.Hour)

			if got, want := sender.keys(), []string{"first", "again"}; !slices.Equal(got, want) {
				t.Errorf("sent keys = %q, want %q", got, want)
			}
			if err := closeWithin(t, client, time.Second); err == nil {
				t.Error("Close() error = nil, want one for the lost event")
			}
		})
	})
}

func TestWrongResultCount(t *testing.T) {
	for _, results := range []int{0, 1, 3} {
		t.Run(fmt.Sprintf("%d results for 2 events", results), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sender := newFakeSender(func(_ context.Context, call int, batch []item) ([]error, bool) {
					if call == 0 {
						return slices.Repeat([]error{errors.New("no")}, results), false
					}
					return allSaved(batch)
				})
				lost := &reports{}
				client := testClient(t, Config{OnError: lost.add}, sender.send)
				keys := recordMany(t, client, "e", 2)
				synctest.Sleep(time.Minute)

				checkCalls(t, sender, []time.Duration{time.Second, 2 * time.Second}, []int{2, 2})
				if got := sender.keys(); !slices.Equal(got, append(keys, keys...)) {
					t.Errorf("sent keys = %q, want %q twice", got, keys)
				}
				if got := lost.all(); len(got) != 0 {
					t.Errorf("reports = %v, want none", got)
				}
				if err := closeWithin(t, client, time.Second); err != nil {
					t.Errorf("Close() error = %v", err)
				}
			})
		})
	}
}

// TestDefaultLog replaces the default logger, so it is not parallel.
func TestDefaultLog(t *testing.T) {
	const marker = "MARKER"
	// Every field that takes free text holds the marker, except the action. The
	// keys of the maps are the app's text too.
	metadata := func(of string) map[string]any {
		return map[string]any{marker + "-" + of + "-key": marker + "-" + of + "-value"}
	}
	event := Event{
		Action: "member.removed",
		Reason: marker + "-reason",
		Tenant: &Tenant{ID: marker + "-tenant", Name: marker + "-tenant-name"},
		Actor: Actor{
			ID:         marker + "-actor",
			Name:       marker + "-name",
			Email:      marker + "@example.com",
			OnBehalfOf: &Party{ID: marker + "-party", Name: marker + "-party-name"},
			Metadata:   metadata("actor"),
		},
		Targets: []Target{{
			Type:     marker + "-target-type",
			ID:       marker + "-target",
			Name:     marker + "-target-name",
			Metadata: metadata("target"),
		}},
		Changes: Changes{marker + "-field": {From: marker + "-from", To: marker + "-to"}},
		Context: &Context{
			IP:        marker + "-ip",
			UserAgent: marker + "-agent",
			Service:   marker + "-service",
			SessionID: marker + "-session",
			RequestID: marker + "-request",
			CausedBy:  marker + "-cause",
		},
		Metadata: metadata("event"),
	}

	tests := []struct {
		name       string
		answer     answerFunc
		reason     string
		action     string
		fields     []any
		closeLimit time.Duration
	}{
		{
			name: "refused",
			answer: func(context.Context, int, []item) ([]error, bool) {
				return []error{&RefusedError{Fields: map[string]string{
					"reason": "is too long", "actor.name": "is too long",
				}}}, false
			},
			reason: "event refused: actor.name is too long; reason is too long",
			action: "member.removed",
			fields: []any{"actor.name", "reason"},
		},
		{
			name: "dropped",
			answer: func(context.Context, int, []item) ([]error, bool) {
				return []error{errors.New("no room")}, false
			},
			reason: "no room",
			action: "member.removed",
		},
		{
			name:   "lost at Close",
			answer: tryAgain,
			reason: "recordlark: events not confirmed as saved when Close ended: 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var log bytes.Buffer
			previous := slog.Default()
			t.Cleanup(func() { slog.SetDefault(previous) })
			slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))

			synctest.Test(t, func(t *testing.T) {
				sender := newFakeSender(tt.answer)
				client := testClient(t, Config{}, sender.send)
				if err := client.Record(t.Context(), event, WithDedupeKey(marker+"-key")); err != nil {
					t.Fatalf("Record() error = %v", err)
				}
				synctest.Sleep(time.Second)
				if err := closeWithin(t, client, time.Second); err == nil {
					t.Error("Close() error = nil, want one")
				}
			})

			if strings.Contains(log.String(), marker) {
				t.Error("the log holds part of the event or its key")
			}
			if strings.Contains(log.String(), testKey) {
				t.Error("the log holds the API key")
			}
			lines := strings.Split(strings.TrimSpace(log.String()), "\n")
			if len(lines) != 1 {
				t.Fatalf("%d log lines, want 1", len(lines))
			}
			var line map[string]any
			if err := json.Unmarshal([]byte(lines[0]), &line); err != nil {
				t.Fatalf("read the log line: %v", err)
			}
			want := []string{"action", "fields", "level", "msg", "reason", "time"}
			if got := slices.Sorted(maps.Keys(line)); !slices.Equal(got, want) {
				t.Errorf("attributes = %q, want %q", got, want)
			}
			if line["level"] != "ERROR" || line["msg"] != "recordlark: events were not saved" {
				t.Errorf("level = %v, msg = %v", line["level"], line["msg"])
			}
			if line["reason"] != tt.reason || line["action"] != tt.action {
				t.Errorf("reason = %v, action = %v, want %q and %q", line["reason"], line["action"], tt.reason, tt.action)
			}
			if got, _ := line["fields"].([]any); !slices.Equal(got, tt.fields) {
				t.Errorf("fields = %v, want %v", got, tt.fields)
			}
		})
	}
}

func TestClose(t *testing.T) {
	t.Run("nothing recorded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(nil)
			client := testClient(t, Config{}, sender.send)

			if err := client.Close(t.Context()); err != nil {
				t.Errorf("Close() error = %v", err)
			}
			if err := client.Record(t.Context(), smallEvent()); !errors.Is(err, ErrClosed) {
				t.Errorf("Record() error = %v, want ErrClosed", err)
			}
			checkCalls(t, sender, nil, nil)
		})
	})

	t.Run("a part-filled batch is sent at once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(nil)
			client := testClient(t, Config{}, sender.send)
			recordMany(t, client, "e", 3)

			if err := closeWithin(t, client, time.Minute); err != nil {
				t.Errorf("Close() error = %v", err)
			}
			checkCalls(t, sender, []time.Duration{0}, []int{3})
		})
	})

	t.Run("cuts a 30 second wait short and starts the waits again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Calls at 1, 2, 4, 8, 16 and 32 seconds, and the next at 62.
			sender := newFakeSender(func(_ context.Context, call int, batch []item) ([]error, bool) {
				if call < 8 {
					return nil, true
				}
				return allSaved(batch)
			})
			client := testClient(t, Config{}, sender.send)
			mustRecord(t, client, "e")
			synctest.Sleep(40 * time.Second)

			if err := closeWithin(t, client, 10*time.Second); err != nil {
				t.Errorf("Close() error = %v", err)
			}
			s := time.Second
			checkCalls(t, sender,
				[]time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 32 * s, 40 * s, 41 * s, 43 * s},
				[]int{1, 1, 1, 1, 1, 1, 1, 1, 1})
		})
	})

	t.Run("during a send that then asks again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(func(_ context.Context, call int, batch []item) ([]error, bool) {
				if call == 0 {
					time.Sleep(5 * time.Second)
					return nil, true
				}
				return allSaved(batch)
			})
			client := testClient(t, Config{}, sender.send)
			mustRecord(t, client, "e")
			synctest.Sleep(2 * time.Second)

			if err := closeWithin(t, client, time.Minute); err != nil {
				t.Errorf("Close() error = %v", err)
			}
			checkCalls(t, sender, []time.Duration{time.Second, 6 * time.Second}, []int{1, 1})
		})
	})

	t.Run("a second call waits for the first", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(blocked)
			client := testClient(t, Config{OnError: func(Failure) {}}, sender.send)
			mustRecord(t, client, "e")

			var first, second error
			var firstAt, secondAt time.Duration
			var wg sync.WaitGroup
			wg.Go(func() {
				first = closeWithin(t, client, 5*time.Second)
				firstAt = time.Since(sender.start)
			})
			synctest.Wait()
			wg.Go(func() {
				second = closeWithin(t, client, time.Minute)
				secondAt = time.Since(sender.start)
			})
			synctest.Wait()

			if err := client.Close(endedContext(t)); !errors.Is(err, context.Canceled) {
				t.Errorf("Close() with an ended context = %v, want context.Canceled", err)
			}
			if err := closeWithin(t, client, time.Second); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close() with a short context = %v, want context.DeadlineExceeded", err)
			}
			wg.Wait()

			if first == nil || first != second {
				t.Errorf("first = %v, second = %v, want the same error", first, second)
			}
			if firstAt != 5*time.Second || secondAt != 5*time.Second {
				t.Errorf("returned at %v and %v, want 5s", firstAt, secondAt)
			}
			if third := client.Close(endedContext(t)); third != first {
				t.Errorf("Close() after the end = %v, want %v", third, first)
			}
		})
	})

	t.Run("switched off", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := newFakeSender(nil)
			client := testClient(t, Config{Off: true}, sender.send)
			mustRecord(t, client, "e")

			for range 2 {
				if err := client.Close(t.Context()); err != nil {
					t.Errorf("Close() error = %v", err)
				}
			}
			if err := client.Record(t.Context(), smallEvent()); !errors.Is(err, ErrClosed) {
				t.Errorf("Record() error = %v, want ErrClosed", err)
			}
			checkCalls(t, sender, nil, nil)
		})
	})
}

func TestCloseReportsLost(t *testing.T) {
	tests := []struct {
		name   string
		answer answerFunc
		ended  bool
		calls  int
	}{
		{name: "a blocked sender", answer: blocked, calls: 1},
		// At 0, 1 and 3 seconds: once at once, then after 1 and 2 seconds.
		{name: "a sender that always says try again", answer: tryAgain, calls: 3},
		{name: "a context that has already ended", ended: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sender := newFakeSender(tt.answer)
				lost := &reports{}
				client := testClient(t, Config{OnError: lost.add}, sender.send)
				recordMany(t, client, "e", 3)

				var err error
				if tt.ended {
					err = client.Close(endedContext(t))
				} else {
					err = closeWithin(t, client, 5*time.Second)
				}

				if err == nil || !strings.Contains(err.Error(), "not confirmed as saved when Close ended: 3") {
					t.Errorf("Close() error = %v, want the number of lost events", err)
				}
				if got := lost.all(); len(got) != 1 || got[0] != (Failure{Err: err}) {
					t.Errorf("reports = %v, want one with the error of Close and no key or action", got)
				}
				if got := client.NotSaved(); got != 3 {
					t.Errorf("NotSaved() = %d, want 3", got)
				}
				if got := len(sender.sent()); got != tt.calls {
					t.Errorf("%d calls, want %d", got, tt.calls)
				}
			})
		})
	}
}

func TestBatchSizeLimit(t *testing.T) {
	tests := []struct {
		size int
		ok   bool
	}{{0, false}, {1, true}, {500, true}, {501, false}}

	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.size), func(t *testing.T) {
			client, err := newClient(Config{Off: true}, nil, tt.size)

			if ok := err == nil && client != nil; ok != tt.ok {
				t.Errorf("newClient() = %v, %v, want accepted = %t", client, err, tt.ok)
			}
		})
	}
}
