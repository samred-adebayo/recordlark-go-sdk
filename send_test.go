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
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Tests with an httptest server never wait for time. Tests that do use a
// roundTrip inside synctest.Test, so they reach no network.

// roundTrip is a transport that is a function.
type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		defer r.Body.Close()
	}
	return f(r)
}

// answer is a response with the status and the body.
func answer(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}

// neverAnswers waits until the request is given up.
func neverAnswers(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func testSender(t *testing.T, address string, client *http.Client) sendFunc {
	t.Helper()
	parsed, err := url.Parse(address)
	if err != nil {
		t.Fatalf("url.Parse() error = %v", err)
	}
	return newSender(parsed, testKey, client).send
}

// batchOf is a batch of small events with these dedupe keys.
func batchOf(t *testing.T, keys ...string) []item {
	t.Helper()
	data, err := encodeEvent(smallEvent())
	if err != nil {
		t.Fatalf("encodeEvent() error = %v", err)
	}
	batch := make([]item, len(keys))
	for i, key := range keys {
		batch[i] = item{key: key, action: "a", data: data}
	}
	return batch
}

// savedAnswer is the answer of the service that saved n events.
func savedAnswer(n int) string {
	results := strings.TrimSuffix(strings.Repeat(`{"status":"saved"},`, n), ",")
	return `{"data":{"results":[` + results + `]}}`
}

func TestSendRequest(t *testing.T) {
	type request struct {
		method, path string
		header       http.Header
		body         string
	}
	event := smallEvent()
	event.Metadata = map[string]any{"text": "<a&b>", "number": 1.5}
	data, err := encodeEvent(event)
	if err != nil {
		t.Fatalf("encodeEvent() error = %v", err)
	}
	if !bytes.Contains(data, []byte("<a&b>")) {
		t.Fatalf("data = %s, want it to hold <a&b>", data)
	}
	// Escapes and spacing that the SDK would not write itself show that the
	// event is not written again.
	const escaped = `{"action":"\u0061","actor":{"id":"u\/1"},"metadata":{"n":1.50}}`

	one := []item{{key: "k1", data: data}}
	oneBody := `{"events":[{"dedupeKey":"k1","event":` + string(data) + `}]}`
	three := []item{
		{key: `say "hi" to Zoë`, data: data},
		{key: "  Ọláwálé 東京 ", data: []byte(escaped)},
		{key: "<k&3>", data: data},
	}
	threeBody := `{"events":[` +
		`{"dedupeKey":"say \"hi\" to Zoë","event":` + string(data) + `},` +
		`{"dedupeKey":"  Ọláwálé 東京 ","event":` + escaped + `},` +
		`{"dedupeKey":"<k&3>","event":` + string(data) + `}]}`

	tests := []struct {
		name   string
		suffix string
		path   string
		batch  []item
		body   string
	}{
		{"no path", "", "/v1/events/batch", one, oneBody},
		{"a slash", "/", "/v1/events/batch", one, oneBody},
		{"a base path", "/base", "/base/v1/events/batch", one, oneBody},
		{"a base path and a slash", "/base/", "/base/v1/events/batch", one, oneBody},
		{"three events", "", "/v1/events/batch", three, threeBody},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var got []request
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("reading the request: %v", err)
				}
				mu.Lock()
				got = append(got, request{r.Method, r.URL.Path, r.Header.Clone(), string(body)})
				mu.Unlock()
				io.WriteString(w, savedAnswer(len(tt.batch)))
			}))
			defer server.Close()

			results, tryAgain := testSender(t, server.URL+tt.suffix, server.Client())(t.Context(), tt.batch)

			if tryAgain || len(results) != len(tt.batch) {
				t.Fatalf("send() = %v, %t, want a result for each event", results, tryAgain)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(got) != 1 {
				t.Fatalf("%d requests, want 1", len(got))
			}
			if got[0].method != http.MethodPost || got[0].path != tt.path {
				t.Errorf("request = %s %s, want POST %s", got[0].method, got[0].path, tt.path)
			}
			for name, want := range map[string]string{
				"Authorization":  "Bearer " + testKey,
				"Content-Type":   "application/json",
				"Recordlark-SDK": "go/0.1.1",
			} {
				if values := got[0].header.Values(name); len(values) != 1 || values[0] != want {
					t.Errorf("header %s = %q, want %q", name, values, want)
				}
			}
			hint := got[0].header.Get("Recordlark-SDK")
			// The service ignores a hint outside these limits.
			if len(hint) < 1 || len(hint) > 64 || strings.ContainsFunc(hint, func(c rune) bool { return c < ' ' || c > '~' }) {
				t.Errorf("Recordlark-SDK = %q, want 1 to 64 printable ASCII characters", hint)
			}
			if got[0].body != tt.body {
				t.Errorf("body = %s, want %s", got[0].body, tt.body)
			}
		})
	}
}

// refusedWant is what a result should be: nil for saved, else these.
type refusedWant struct {
	fields map[string]string
	reason string
}

func checkRefused(t *testing.T, results []error, want []*refusedWant) {
	t.Helper()
	if len(results) != len(want) {
		t.Fatalf("%d results, want %d", len(results), len(want))
	}
	for i, err := range results {
		if want[i] == nil {
			if err != nil {
				t.Errorf("result %d = %v, want saved", i, err)
			}
			continue
		}
		var refused *RefusedError
		if !errors.As(err, &refused) {
			t.Errorf("result %d = %v, want a *RefusedError", i, err)
			continue
		}
		if !maps.Equal(refused.Fields, want[i].fields) || refused.Reason != want[i].reason {
			t.Errorf("result %d = %v, %q, want %v, %q", i, refused.Fields, refused.Reason, want[i].fields, want[i].reason)
		}
	}
}

func TestSendResults(t *testing.T) {
	const (
		conflict = "the dedupe key was used for an event with other content"
		invalid  = "the service says the event is not valid"
		unknown  = "the service refused it for a reason this SDK does not know"
		limit    = "a usage limit is reached"
	)
	// The SDK's own words for a large event.
	large := smallEvent()
	large.Metadata = map[string]any{"text": strings.Repeat("x", maxEventSize)}
	_, err := encodeEvent(large)
	var tooLarge *RefusedError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("encodeEvent() error = %v, want a *RefusedError", err)
	}

	tests := []struct {
		name    string
		results string
		want    []*refusedWant
	}{
		{
			name: "every result in one batch",
			results: `{"status":"saved","event":{"id":"evt_1","sequence":1}},
				{"status":"duplicate","event":{"id":"evt_2","sequence":2}},
				{"status":"refused","reason":"invalid","message":"MARKER","errors":{"actor.id":"is required","dedupeKey":"is too long"}},
				{"status":"refused","reason":"conflict","message":"MARKER"},
				{"status":"refused","reason":"too_large","message":"MARKER"},
				{"status":"saved"}`,
			want: []*refusedWant{
				nil,
				nil,
				{fields: map[string]string{"actor.id": "is required", "dedupeKey": "is too long"}},
				{reason: conflict},
				{reason: tooLarge.Reason},
				nil,
			},
		},
		{
			name: "a message only, and an unknown reason",
			results: `{"status":"refused","reason":"invalid","message":"MARKER"},
				{"status":"refused","reason":"MARKER","message":"MARKER"},
				{"status":"refused"}`,
			want: []*refusedWant{{reason: invalid}, {reason: unknown}, {reason: unknown}},
		},
		{
			name: "a usage limit, between a saved event and an unknown reason",
			results: `{"status":"saved"},
				{"status":"refused","reason":"limit","message":"MARKER","errors":{"MARKER":"MARKER"}},
				{"status":"refused","reason":"limits","message":"MARKER"},
				{"status":"saved"}`,
			want: []*refusedWant{nil, {reason: limit}, {reason: unknown}, nil},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				io.WriteString(w, `{"data":{"results":[`+tt.results+`]}}`)
			}))
			defer server.Close()
			keys := make([]string, len(tt.want))
			for i := range keys {
				keys[i] = fmt.Sprint(i)
			}

			results, tryAgain := testSender(t, server.URL, server.Client())(t.Context(), batchOf(t, keys...))

			if tryAgain {
				t.Fatal("send() says try again")
			}
			checkRefused(t, results, tt.want)
			for i, err := range results {
				if err != nil && strings.Contains(err.Error(), "MARKER") {
					t.Errorf("result %d = %v, repeats the service's text", i, err)
				}
			}
		})
	}

	t.Run("through the queue, refused events are reported once", func(t *testing.T) {
		var requests atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			io.WriteString(w, `{"data":{"results":[{"status":"duplicate"},
				{"status":"refused","reason":"invalid","errors":{"action":"is wrong"}},
				{"status":"refused","reason":"limit"}]}}`)
		}))
		defer server.Close()
		lost := &reports{}
		client, err := New(Config{URL: server.URL, APIKey: testKey, HTTPClient: server.Client(), OnError: lost.add})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		recordMany(t, client, "e", 3)

		// The limit only keeps a broken sender from hanging the test.
		if err := closeWithin(t, client, 30*time.Second); err == nil {
			t.Error("Close() error = nil, want one")
		}

		got := lost.all()
		if len(got) != 2 || got[0].DedupeKey != "e-1" || got[1].DedupeKey != "e-2" {
			t.Fatalf("reports = %v, want one for e-1 and one for e-2", got)
		}
		if want := "event refused: " + limit; got[1].Err.Error() != want {
			t.Errorf("error for e-2 = %q, want %q", got[1].Err, want)
		}
		if requests.Load() != 1 || client.NotSaved() != 2 {
			t.Errorf("%d requests and NotSaved() = %d, want 1 and 2", requests.Load(), client.NotSaved())
		}
	})
}

// unread is the body of an answer that must not be read.
type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) {
	u.t.Error("the body was read")
	return 0, io.EOF
}

func (unread) Close() error { return nil }

func TestSendStatuses(t *testing.T) {
	send := func(t *testing.T, status int) ([]error, bool) {
		client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			response := answer(status, "")
			response.Body = unread{t}
			return response, nil
		})}
		return testSender(t, testURL, client)(t.Context(), batchOf(t, "1", "2"))
	}

	for _, status := range []int{408, 429, 500, 502, 503, 504, 599} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			if results, tryAgain := send(t, status); !tryAgain {
				t.Errorf("send() = %v, %t, want try again", results, tryAgain)
			}
		})
	}

	dropped := []struct {
		status int
		text   string
	}{
		{201, "status 201"},
		{204, "status 204"},
		{400, "could not read the batch"},
		{401, "API key refused"},
		{403, "status 403"},
		{404, "status 404"},
		{405, "status 405"},
		{413, "status 413"},
		{422, "status 422"},
		{600, "status 600"},
	}
	for _, tt := range dropped {
		t.Run(fmt.Sprint(tt.status), func(t *testing.T) {
			results, tryAgain := send(t, tt.status)

			if tryAgain || len(results) != 2 {
				t.Fatalf("send() = %v, %t, want an error for each event", results, tryAgain)
			}
			for _, err := range results {
				var refused *RefusedError
				if err == nil || errors.As(err, &refused) || !strings.Contains(err.Error(), tt.text) {
					t.Errorf("result = %v, want one dropped with %q", err, tt.text)
				}
			}
		})
	}
}

func checkTryAgain(t *testing.T, results []error, tryAgain bool) {
	t.Helper()
	if !tryAgain || results != nil {
		t.Errorf("send() = %v, %t, want try again", results, tryAgain)
	}
}

func TestSendNoAnswer(t *testing.T) {
	t.Run("a transport error", func(t *testing.T) {
		client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("no route")
		})}

		results, tryAgain := testSender(t, testURL, client)(t.Context(), batchOf(t, "1"))

		checkTryAgain(t, results, tryAgain)
	})

	t.Run("a closed server", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		client := server.Client()
		server.Close()

		results, tryAgain := testSender(t, server.URL, client)(t.Context(), batchOf(t, "1"))

		checkTryAgain(t, results, tryAgain)
	})

	t.Run("the SDK's default timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, err := New(Config{URL: testURL, APIKey: testKey})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			client.httpClient.Transport = roundTrip(neverAnswers)
			start := time.Now()

			results, tryAgain := testSender(t, testURL, client.httpClient)(t.Context(), batchOf(t, "1"))

			checkTryAgain(t, results, tryAgain)
			if waited := time.Since(start); waited != 60*time.Second {
				t.Errorf("waited %v, want 60s", waited)
			}
		})
	})

	t.Run("a context that ends during the request", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := &http.Client{Transport: roundTrip(neverAnswers)}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			start := time.Now()

			results, tryAgain := testSender(t, testURL, client)(ctx, batchOf(t, "1"))

			checkTryAgain(t, results, tryAgain)
			if waited := time.Since(start); waited != time.Second {
				t.Errorf("waited %v, want 1s", waited)
			}
		})
	})

	cut := []struct {
		name string
		sent string
	}{
		{"cut off part way", savedAnswer(1)[:20]},
		// The text reads as a whole answer, but more was announced.
		{"cut off after the results", savedAnswer(1)},
	}
	for _, tt := range cut {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Length", "1000")
				io.WriteString(w, tt.sent)
			}))
			defer server.Close()

			results, tryAgain := testSender(t, server.URL, server.Client())(t.Context(), batchOf(t, "1"))

			checkTryAgain(t, results, tryAgain)
		})
	}

	// Each of these is the 200 for two events.
	bodies := []struct {
		name string
		body string
	}{
		{"nothing", ""},
		{"HTML", "<html><body>OK</body></html>"},
		{"an empty object", `{}`},
		{"results without data", `{"results":[{"status":"saved"},{"status":"saved"}]}`},
		{"one result too few", savedAnswer(1)},
		{"one result too many", savedAnswer(3)},
		{"an unknown status", `{"data":{"results":[{"status":"saved"},{"status":"queued"}]}}`},
		{"no status", `{"data":{"results":[{"status":"saved"},{}]}}`},
		{"more after the answer", savedAnswer(2) + "{}"},
	}
	for _, tt := range bodies {
		t.Run(tt.name, func(t *testing.T) {
			client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				return answer(http.StatusOK, tt.body), nil
			})}

			results, tryAgain := testSender(t, testURL, client)(t.Context(), batchOf(t, "1", "2"))

			checkTryAgain(t, results, tryAgain)
		})
	}
}

func TestSendRedirect(t *testing.T) {
	allowAll := func(*http.Request, []*http.Request) error { return nil }
	tests := []struct {
		status int
		same   bool
	}{{301, false}, {302, false}, {303, false}, {307, false}, {308, false}, {307, true}}

	for _, tt := range tests {
		for _, own := range []func(*http.Request, []*http.Request) error{nil, allowAll} {
			name := fmt.Sprintf("%d, same server %t, app allows redirects %t", tt.status, tt.same, own != nil)
			t.Run(name, func(t *testing.T) {
				var followed, sent atomic.Int64
				target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
					followed.Add(1)
				}))
				defer target.Close()
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v1/events/batch" {
						followed.Add(1)
						return
					}
					sent.Add(1)
					location := target.URL + "/elsewhere"
					if tt.same {
						location = "/elsewhere"
					}
					http.Redirect(w, r, location, tt.status)
				}))
				defer server.Close()
				client := server.Client()
				client.CheckRedirect = own

				results, tryAgain := testSender(t, server.URL, client)(t.Context(), batchOf(t, "1", "2"))

				if tryAgain || len(results) != 2 {
					t.Fatalf("send() = %v, %t, want an error for each event", results, tryAgain)
				}
				for _, err := range results {
					if err == nil || !strings.Contains(err.Error(), "redirect") || strings.Contains(err.Error(), "elsewhere") {
						t.Errorf("result = %v, want one that names a redirect and no address", err)
					}
				}
				if sent.Load() != 1 || followed.Load() != 0 {
					t.Errorf("%d requests and %d followed, want 1 and 0", sent.Load(), followed.Load())
				}
				if reflect.ValueOf(client.CheckRedirect).Pointer() != reflect.ValueOf(own).Pointer() {
					t.Error("the app's CheckRedirect was changed")
				}
			})
		}
	}
}

func TestSendHidesAPIKey(t *testing.T) {
	const marker = "MARKER-text"
	text := testKey + " " + marker
	refused := `{"data":{"results":[
		{"status":"refused","reason":"invalid","message":"` + text + `","errors":{"` + testKey + `":"bad ` + testKey + `"}},
		{"status":"refused","reason":"` + testKey + `","message":"` + text + `"}]}}`
	body := `{"message":"` + text + `","errors":{"` + testKey + `":"` + testKey + `"}}`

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
		{"refused events", respond(200, refused)},
		{"a 200 that cannot be read", respond(200, text)},
		{"a redirect", respond(307, body)},
		{"400", respond(400, body)},
		{"401", respond(401, body)},
		{"404", respond(404, body)},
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
			var log bytes.Buffer
			previous := slog.Default()
			t.Cleanup(func() { slog.SetDefault(previous) })
			slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))

			synctest.Test(t, func(t *testing.T) {
				lost := &reports{}
				client, err := New(Config{
					URL: testURL, APIKey: testKey,
					HTTPClient: &http.Client{Transport: tt.transport},
					OnError: func(failure Failure) {
						lost.add(failure)
						logFailure(failure)
					},
				})
				if err != nil {
					t.Fatalf("New() error = %v", err)
				}
				recordMany(t, client, "e", 2)

				closeErr := closeWithin(t, client, 5*time.Second)

				if closeErr == nil || len(lost.all()) == 0 {
					t.Fatalf("Close() = %v with %d reports, want lost events", closeErr, len(lost.all()))
				}
				texts := []string{log.String(), closeErr.Error(),
					fmt.Sprintf("%v %+v %#v %+v", client, client, client, *client)}
				for _, failure := range lost.all() {
					texts = append(texts, failure.Err.Error(), fmt.Sprintf("%+v", failure))
				}
				for _, got := range texts {
					for _, secret := range []string{testKey, marker} {
						if strings.Contains(got, secret) {
							t.Errorf("%q holds %q", got, secret)
						}
					}
				}
			})
		})
	}
}

func TestSendClient(t *testing.T) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar.New() error = %v", err)
	}
	unchanged := func(t *testing.T, client *http.Client, transport *countingTransport) {
		t.Helper()
		if client.Transport != transport || client.Jar != jar || client.Timeout != 3*time.Second || client.CheckRedirect != nil {
			t.Errorf("the app's client was changed: %+v", client)
		}
	}

	t.Run("the app's transport carries the request", func(t *testing.T) {
		transport := &countingTransport{next: func(*http.Request) (*http.Response, error) {
			return answer(http.StatusOK, savedAnswer(1)), nil
		}}
		client := &http.Client{Transport: transport, Jar: jar, Timeout: 3 * time.Second}

		results, tryAgain := testSender(t, testURL, client)(t.Context(), batchOf(t, "1"))

		if tryAgain || len(results) != 1 || results[0] != nil {
			t.Errorf("send() = %v, %t, want saved", results, tryAgain)
		}
		if got := transport.requests.Load(); got != 1 {
			t.Errorf("%d requests through the app's transport, want 1", got)
		}
		unchanged(t, client, transport)
	})

	t.Run("the app's timeout applies", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			transport := &countingTransport{next: neverAnswers}
			client := &http.Client{Transport: transport, Jar: jar, Timeout: 3 * time.Second}
			start := time.Now()

			results, tryAgain := testSender(t, testURL, client)(t.Context(), batchOf(t, "1"))

			checkTryAgain(t, results, tryAgain)
			if waited := time.Since(start); waited != 3*time.Second {
				t.Errorf("waited %v, want 3s", waited)
			}
			unchanged(t, client, transport)
		})
	})
}

// countingTransport counts the requests it carries. A pointer to it can be
// compared, which a roundTrip cannot.
type countingTransport struct {
	next     roundTrip
	requests atomic.Int64
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return c.next.RoundTrip(r)
}

func TestNewSends(t *testing.T) {
	var requests, events atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var batch struct {
			Events []any `json:"events"`
		}
		if err := json.UnmarshalRead(r.Body, &batch); err != nil {
			t.Errorf("the body is not a batch: %v", err)
		}
		requests.Add(1)
		events.Add(int64(len(batch.Events)))
		io.WriteString(w, savedAnswer(2))
	}))
	defer server.Close()
	lost := &reports{}
	client, err := New(Config{URL: server.URL, APIKey: testKey, OnError: lost.add})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	recordMany(t, client, "e", 2)

	// The limit only keeps a broken sender from hanging the test.
	if err := closeWithin(t, client, 30*time.Second); err != nil {
		t.Errorf("Close() error = %v", err)
	}
	if requests.Load() != 1 || events.Load() != 2 {
		t.Errorf("%d requests with %d events, want 1 with 2", requests.Load(), events.Load())
	}
	if got := client.NotSaved(); got != 0 {
		t.Errorf("NotSaved() = %d, want 0", got)
	}
}
