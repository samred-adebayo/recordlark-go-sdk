package recordlark

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestRecordRefuses(t *testing.T) {
	tests := []struct {
		name    string
		max     int
		waiting []string
		close   bool
		event   Event
		is      func(error) bool
	}{
		{
			name:    "a refused event",
			waiting: []string{"a", "b"},
			event:   Event{},
			is: func(err error) bool {
				var refused *RefusedError
				return errors.As(err, &refused)
			},
		},
		{
			name:    "a closed client",
			waiting: []string{"a"},
			close:   true,
			event:   smallEvent(),
			is:      func(err error) bool { return errors.Is(err, ErrClosed) },
		},
		{
			name:    "a full memory",
			max:     2,
			waiting: []string{"a", "b"},
			event:   smallEvent(),
			is:      func(err error) bool { return errors.Is(err, ErrFull) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sender := newFakeSender(nil)
				client := testClient(t, Config{MaxWaiting: tt.max}, sender.send)
				for _, key := range tt.waiting {
					mustRecord(t, client, key)
				}
				if tt.close {
					if err := client.Close(t.Context()); err != nil {
						t.Fatalf("Close() error = %v", err)
					}
				}

				err := client.Record(t.Context(), tt.event, WithDedupeKey("refused"))

				if !tt.is(err) {
					t.Errorf("Record() error = %v", err)
				}
				if got := client.NotSaved(); got != 1 {
					t.Errorf("NotSaved() = %d, want 1", got)
				}
				if err := closeWithin(t, client, time.Second); err != nil {
					t.Errorf("Close() error = %v", err)
				}
				if got := sender.keys(); !slices.Equal(got, tt.waiting) {
					t.Errorf("sent keys = %q, want %q", got, tt.waiting)
				}
			})
		})
	}
}

func TestRecordRefusesDedupeKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
		off  bool
	}{
		{"not UTF-8", "\xff", false},
		{"holds U+0000", "a\x00", false},
		{"not UTF-8, off", "\xff", true},
		{"holds U+0000, off", "a\x00", true},
		{"a longer key", "MARKER\x00", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sender := newFakeSender(nil)
				client := testClient(t, Config{Off: tt.off}, sender.send)

				err := client.Record(t.Context(), smallEvent(), WithDedupeKey(tt.key))

				var refused *RefusedError
				if !errors.As(err, &refused) {
					t.Errorf("Record() error = %v, want a *RefusedError", err)
				} else {
					want := map[string]string{"dedupeKey": "must be UTF-8 text without the character U+0000"}
					if !maps.Equal(refused.Fields, want) || refused.Reason != "" {
						t.Errorf("refused = %v, %q, want %v", refused.Fields, refused.Reason, want)
					}
					if strings.Contains(err.Error(), tt.key) || strings.Contains(err.Error(), "MARKER") {
						t.Errorf("error = %q, repeats the dedupe key", err)
					}
				}
				if got := client.NotSaved(); got != 1 {
					t.Errorf("NotSaved() = %d, want 1", got)
				}
				if err := closeWithin(t, client, time.Second); err != nil {
					t.Errorf("Close() error = %v", err)
				}
				checkCalls(t, sender, nil, nil)
			})
		})
	}
}

// Neither way of recording sends an event with U+0000, and a switched-off client
// refuses it too.
func TestRecordRefusesNUL(t *testing.T) {
	for _, off := range []bool{false, true} {
		t.Run(fmt.Sprintf("off %t", off), func(t *testing.T) {
			sent, lost := &tries{}, &reports{}
			client := waitClient(t, sent.transport(always(201, oneSaved)), Config{Off: off, OnError: lost.add})
			event := smallEvent()
			event.Metadata = map[string]any{"note": "MARKER\x00"}

			recordErr := client.Record(t.Context(), event)
			_, waitErr := client.RecordAndWait(t.Context(), event)

			for _, err := range []error{recordErr, waitErr} {
				const want = "event refused: metadata.note must be text without the character U+0000"
				var refused *RefusedError
				if !errors.As(err, &refused) || err.Error() != want {
					t.Errorf("error = %v, want a *RefusedError that says %q", err, want)
				}
			}
			if err := closeWithin(t, client, 30*time.Second); err != nil {
				t.Errorf("Close() error = %v", err)
			}
			if n := len(sent.all()); n != 0 || len(lost.all()) != 0 || client.NotSaved() != 2 {
				t.Errorf("%d requests, %d reports, NotSaved() = %d, want 0, 0 and 2", n, len(lost.all()), client.NotSaved())
			}
		})
	}
}

func TestRecordNeverWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := newFakeSender(blocked)
		lost := &reports{}
		client := testClient(t, Config{OnError: lost.add}, sender.send)

		for i := range 10_000 {
			if err := client.Record(t.Context(), smallEvent()); err != nil {
				t.Fatalf("Record() number %d: %v", i+1, err)
			}
		}
		// The first 100 are with the sender, and still count as waiting.
		synctest.Wait()
		checkCalls(t, sender, []time.Duration{0}, []int{100})
		if err := client.Record(t.Context(), smallEvent()); !errors.Is(err, ErrFull) {
			t.Errorf("Record() number 10001: error = %v, want ErrFull", err)
		}
		if waited := time.Since(sender.start); waited != 0 {
			t.Errorf("Record waited %v", waited)
		}

		if err := client.Close(endedContext(t)); err == nil {
			t.Error("Close() error = nil, want one")
		}
		if got := client.NotSaved(); got != 10_001 {
			t.Errorf("NotSaved() = %d, want 10001", got)
		}
	})
}

// recorded records one event on a new client and returns the JSON the sender is
// given. change runs between the two.
func recorded(t *testing.T, config Config, event Event, change func()) string {
	t.Helper()
	var data string
	synctest.Test(t, func(t *testing.T) {
		sender := newFakeSender(nil)
		client := testClient(t, config, sender.send)
		if err := client.Record(t.Context(), event); err != nil {
			t.Fatalf("Record() error = %v", err)
		}
		change()
		if err := closeWithin(t, client, time.Second); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		calls := sender.sent()
		if len(calls) != 1 || len(calls[0].batch) != 1 || calls[0].batch[0].action != "a" {
			t.Fatalf("sent %d batches, want one with the event and its action", len(calls))
		}
		data = string(calls[0].batch[0].data)
	})
	return data
}

func TestRecordKeepsItsOwnCopy(t *testing.T) {
	event := smallEvent()
	event.Metadata = map[string]any{"plan": "pro"}
	event.Targets = []Target{{ID: "first"}}

	got := recorded(t, Config{}, event, func() {
		event.Metadata["plan"] = "changed"
		event.Targets[0].ID = "changed"
	})

	want := `{"action":"a","actor":{"id":"u"},"targets":[{"id":"first"}],"metadata":{"plan":"pro"}}`
	if got != want {
		t.Errorf("sent %s, want %s", got, want)
	}
}

func TestRecordRedacts(t *testing.T) {
	event := smallEvent()
	event.Metadata = map[string]any{"apiKey": hidden}

	got := recorded(t, Config{Redact: []string{"apiKey"}}, event, func() {})

	if strings.Contains(got, hidden) || !strings.Contains(got, `"apiKey":"[redacted]"`) {
		t.Error("a name of Config.Redact was not hidden in what the sender got")
	}
}

func TestRecordIgnoresCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := newFakeSender(nil)
		client := testClient(t, Config{}, sender.send)

		if err := client.Record(endedContext(t), smallEvent(), WithDedupeKey("before")); err != nil {
			t.Fatalf("Record() error = %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		if err := client.Record(ctx, smallEvent(), WithDedupeKey("after")); err != nil {
			t.Fatalf("Record() error = %v", err)
		}
		cancel()
		synctest.Sleep(time.Second)

		if got, want := sender.keys(), []string{"before", "after"}; !slices.Equal(got, want) {
			t.Errorf("sent keys = %q, want %q", got, want)
		}
		if err := closeWithin(t, client, time.Second); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
}

func TestRecordConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		saved := map[string]int{}
		sender := newFakeSender(func(ctx context.Context, _ int, batch []item) ([]error, bool) {
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
				return nil, true
			}
			mu.Lock()
			defer mu.Unlock()
			for _, item := range batch {
				saved[item.key]++
			}
			return allSaved(batch)
		})
		lost := &reports{}
		client := testClient(t, Config{OnError: lost.add}, sender.send)

		var accepted, refused atomic.Int64
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				for range 200 {
					switch err := client.Record(context.Background(), smallEvent()); {
					case err == nil:
						accepted.Add(1)
					case errors.Is(err, ErrClosed):
						refused.Add(1)
					default:
						t.Errorf("Record() error = %v", err)
					}
					time.Sleep(time.Millisecond)
				}
			})
		}
		synctest.Sleep(100 * time.Millisecond)
		err := closeWithin(t, client, 120*time.Millisecond)
		wg.Wait()

		for key, count := range saved {
			if count != 1 {
				t.Errorf("event %q saved %d times", key, count)
			}
		}
		unsaved := accepted.Load() - int64(len(saved))
		if len(saved) == 0 || unsaved == 0 || refused.Load() == 0 {
			t.Fatalf("saved %d, lost %d, refused %d: want some of each", len(saved), unsaved, refused.Load())
		}
		got := lost.all()
		if err == nil || len(got) != 1 || got[0].Err != err {
			t.Fatalf("Close() = %v, reports = %v, want one report with that error", err, got)
		}
		if want := lostAtClose(int(unsaved)).Error(); err.Error() != want {
			t.Errorf("Close() error = %q, want %q", err, want)
		}
		if got, want := client.NotSaved(), refused.Load()+unsaved; got != want {
			t.Errorf("NotSaved() = %d, want %d", got, want)
		}
	})
}

func TestDedupeKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := newFakeSender(nil)
		client := testClient(t, Config{MaxWaiting: 20_000}, sender.send)

		mustRecord(t, client, "  the app's own key/1 ")
		mustRecord(t, client, "")
		for range 10_000 {
			if err := client.Record(t.Context(), smallEvent()); err != nil {
				t.Fatalf("Record() error = %v", err)
			}
		}
		if err := closeWithin(t, client, time.Second); err != nil {
			t.Fatalf("Close() error = %v", err)
		}

		keys := sender.keys()
		if len(keys) != 10_002 {
			t.Fatalf("%d events sent, want 10002", len(keys))
		}
		if keys[0] != "  the app's own key/1 " {
			t.Errorf("own key = %q, want it unchanged", keys[0])
		}
		made := map[string]bool{}
		for _, key := range keys[1:] {
			if len(key) != 26 {
				t.Fatalf("made key %q, want 26 characters", key)
			}
			made[key] = true
		}
		if len(made) != 10_001 {
			t.Errorf("%d different made keys, want 10001", len(made))
		}
	})
}

func TestNotSaved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := newFakeSender(func(ctx context.Context, call int, batch []item) ([]error, bool) {
			if call == 0 {
				return []error{&RefusedError{Reason: "no"}, errors.New("no room"), nil}, false
			}
			return blocked(ctx, call, batch)
		})
		client := testClient(t, Config{MaxWaiting: 3, OnError: func(Failure) {}}, sender.send)
		check := func(step string, want int64) {
			t.Helper()
			if got := client.NotSaved(); got != want {
				t.Errorf("after %s: NotSaved() = %d, want %d", step, got, want)
			}
		}

		_ = client.Record(t.Context(), Event{})
		check("a refused event", 1)
		recordMany(t, client, "e", 3)
		_ = client.Record(t.Context(), smallEvent())
		check("a full memory", 2)
		synctest.Sleep(time.Second)
		check("one refused and one dropped by the sender", 4)
		mustRecord(t, client, "last")
		_ = client.Close(endedContext(t))
		check("one lost at Close", 5)
		_ = client.Record(t.Context(), smallEvent())
		check("a closed client", 6)
	})
}

func TestSwitchedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := newFakeSender(nil)
		client := testClient(t, Config{Off: true, MaxWaiting: 1, Redact: []string{"apiKey"}}, sender.send)

		for range 3 {
			if err := client.Record(t.Context(), smallEvent()); err != nil {
				t.Errorf("Record() of a good event: %v", err)
			}
		}
		// Each value would get the event refused if it were not hidden.
		secret := smallEvent()
		secret.Metadata = map[string]any{"password": func() {}, "apiKey": strings.Repeat("x", maxEventSize)}
		if err := client.Record(t.Context(), secret); err != nil {
			t.Errorf("Record() of an event with a secret: %v", err)
		}
		if got := client.NotSaved(); got != 0 {
			t.Errorf("NotSaved() = %d, want 0", got)
		}
		var refused *RefusedError
		if err := client.Record(t.Context(), Event{}); !errors.As(err, &refused) {
			t.Errorf("Record() of a bad event: %v, want a *RefusedError", err)
		}
		if err := client.Close(t.Context()); err != nil {
			t.Errorf("Close() error = %v", err)
		}
		if err := client.Record(t.Context(), smallEvent()); !errors.Is(err, ErrClosed) {
			t.Errorf("Record() after Close: %v, want ErrClosed", err)
		}
		if got := client.NotSaved(); got != 2 {
			t.Errorf("NotSaved() = %d, want 2", got)
		}
		checkCalls(t, sender, nil, nil)
	})
}

func BenchmarkRecord(b *testing.B) {
	events := []struct {
		name  string
		event Event
	}{
		{"smallest", Event{Action: "user.signed_in", Actor: Actor{ID: "user_12"}}},
		{"full", fullEvent()},
	}

	for _, tt := range events {
		b.Run(tt.name, func(b *testing.B) {
			save := func(_ context.Context, batch []item) ([]error, bool) { return allSaved(batch) }
			client, err := newClient(Config{URL: testURL, APIKey: testKey, MaxWaiting: math.MaxInt}, save, defaultBatchSize)
			if err != nil {
				b.Fatalf("newClient() error = %v", err)
			}
			ctx := b.Context()

			for b.Loop() {
				if err := client.Record(ctx, tt.event); err != nil {
					b.Fatalf("Record() error = %v", err)
				}
			}

			if err := client.Close(context.Background()); err != nil {
				b.Fatalf("Close() error = %v", err)
			}
		})
	}
}
