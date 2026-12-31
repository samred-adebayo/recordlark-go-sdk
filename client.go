package recordlark

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// The settings a Config leaves unset.
const (
	defaultMaxWaiting  = 10_000
	defaultWaitTimeout = 5 * time.Second
	// defaultHTTPTimeout is for one whole request. The service may take 30
	// seconds to read it and 25 to save it.
	defaultHTTPTimeout = 60 * time.Second
)

// The errors for an event that was not taken for a reason other than the event
// itself.
var (
	// ErrClosed means Close was called.
	ErrClosed = errors.New("recordlark: the client is closed")
	// ErrFull means MaxWaiting events are already waiting.
	ErrFull = errors.New("recordlark: too many events are waiting")
)

// Config holds the settings of a Client.
type Config struct {
	// URL is the service's address, http or https. Required unless Off.
	URL string
	// APIKey is the project's API key, printable ASCII without spaces. Required
	// unless Off. A Client never prints it, but printing this Config does.
	APIKey string
	// OnError is called once for each event that the service refuses or the SDK
	// drops after Record accepted it. The events still waiting when Close ends
	// are the exception: they give one call with their number in Err, and no
	// DedupeKey or Action. If nil, each call is logged with slog at error level:
	// the error, the action and the names of the refused fields.
	//
	// It is called from the goroutine that sends, so a slow OnError delays
	// sending, though never Record. It must not call Close: the two would wait
	// for each other for ever.
	OnError func(Failure)
	// HTTPClient is the app's own HTTP client. If nil, the SDK makes one with a
	// timeout of 60 seconds. Redirects are never followed, whatever the client
	// says, and the client is not changed. Give it a timeout: without one, a
	// service that never answers stops all sending until Close.
	HTTPClient *http.Client
	// Redact names what to hide, added to the built-in names: password, token,
	// secret, pin, bvn and nin. A name is matched against a whole key or one of
	// its words, ignoring capitals. A name of two words, such as apiKey, matches
	// only a whole key, so list each spelling, such as api_key too.
	Redact []string
	// MaxWaiting is how many events may wait in memory. If 0, 10,000.
	MaxWaiting int
	// WaitTimeout is how long to wait for an event to be saved when the context
	// has no deadline. If 0, 5 seconds.
	WaitTimeout time.Duration
	// Off checks and redacts events, but sends nothing.
	Off bool
}

// Failure is an event that was lost, or, with no DedupeKey or Action, the events
// still waiting when Close ended.
type Failure struct {
	DedupeKey string
	Action    string
	Err       error
}

// Client records events for one project.
type Client struct {
	// apiKey is a pointer because fmt calls no method on a Client held in an
	// unexported field, and prints a pointer there as an address.
	apiKey      *string
	host        string
	off         bool
	onError     func(Failure)
	httpClient  *http.Client
	redact      []string
	maxWaiting  int
	waitTimeout time.Duration
	queue       *queue
	// sender is nil for a switched-off client. It is a pointer for the reason
	// apiKey is one.
	sender *sender
}

// New returns a Client with the settings of config. Its errors name the wrong
// setting and never repeat it.
func New(config Config) (*Client, error) {
	return newClient(config, nil, defaultBatchSize)
}

// newClient is New with the sender and the batch size. With a nil sender, a
// client that is on sends to the service.
func newClient(config Config, send sendFunc, batchSize int) (*Client, error) {
	var (
		host    string
		address *url.URL
	)
	if !config.Off {
		if strings.TrimSpace(config.URL) == "" {
			return nil, errors.New("recordlark: URL is required unless Off is set")
		}
		if strings.TrimSpace(config.APIKey) == "" {
			return nil, errors.New("recordlark: APIKey is required unless Off is set")
		}
		// A key that cannot go in a header would fail every request, and the
		// events would be tried again for ever.
		if strings.ContainsFunc(config.APIKey, func(c rune) bool { return c < '!' || c > '~' }) {
			return nil, errors.New("recordlark: APIKey must be printable ASCII without spaces")
		}
		// The error of url.Parse repeats the address, so it is not wrapped.
		var err error
		address, err = url.Parse(config.URL)
		if err != nil || (address.Scheme != "http" && address.Scheme != "https") ||
			address.Hostname() == "" || address.User != nil {
			return nil, errors.New("recordlark: URL must be an http or https address with a host and no user name or password")
		}
		host = address.Host
	}
	if config.MaxWaiting < 0 {
		return nil, errors.New("recordlark: MaxWaiting must not be negative")
	}
	if config.WaitTimeout < 0 {
		return nil, errors.New("recordlark: WaitTimeout must not be negative")
	}

	if batchSize < 1 || batchSize > maxBatchSize {
		return nil, fmt.Errorf("recordlark: the batch size must be from 1 to %d", maxBatchSize)
	}

	client := &Client{
		apiKey:      &config.APIKey,
		host:        host,
		off:         config.Off,
		onError:     config.OnError,
		httpClient:  config.HTTPClient,
		redact:      slices.Clone(config.Redact),
		maxWaiting:  config.MaxWaiting,
		waitTimeout: config.WaitTimeout,
	}
	if client.onError == nil {
		client.onError = logFailure
	}
	if client.httpClient == nil {
		client.httpClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	if !config.Off {
		client.sender = newSender(address, config.APIKey, client.httpClient)
		if send == nil {
			send = client.sender.send
		}
	}
	if client.maxWaiting == 0 {
		client.maxWaiting = defaultMaxWaiting
	}
	if client.waitTimeout == 0 {
		client.waitTimeout = defaultWaitTimeout
	}
	client.queue = newQueue(send, client.onError, batchSize, client.maxWaiting)
	return client, nil
}

// RecordOption changes how one event is recorded.
type RecordOption func(*recordSettings)

type recordSettings struct {
	dedupeKey string
}

// WithDedupeKey gives the event the app's own dedupe key, by which the service
// saves it only once. A later event can name it in Context.CausedBy. Without it,
// or with an empty key, the SDK makes one. Record and RecordAndWait refuse a
// key that is not UTF-8 text or holds U+0000. RecordAndWait also refuses one that
// an HTTP header would change or refuse: see there.
func WithDedupeKey(key string) RecordOption {
	return func(settings *recordSettings) { settings.dedupeKey = key }
}

// Record hides the secrets in event, checks it, puts it in memory and returns
// without waiting for it to be saved. It returns an error, and queues nothing,
// for an event that is refused (a *RefusedError), for a closed client
// (ErrClosed) and when MaxWaiting events already wait (ErrFull). Every later
// failure goes to Config.OnError. Cancelling ctx does not stop the event from
// being sent.
//
// Set event.OccurredAt: an event without it gets the time the service receives
// it, which is much later after an outage.
//
// A waiting event is held in memory only, so it is lost if the app crashes or
// exits without Close. A switched-off client holds nothing.
func (c *Client) Record(ctx context.Context, event Event, opts ...RecordOption) error {
	added, err := c.prepare(event, opts)
	if err != nil {
		c.queue.notSaved.Add(1)
		return err
	}
	return c.queue.add(added, c.off)
}

// prepare applies the options, checks and encodes event, and gives it a dedupe
// key if it has none. It does what Record and RecordAndWait share.
func (c *Client) prepare(event Event, opts []RecordOption) (item, error) {
	var settings recordSettings
	for _, opt := range opts {
		opt(&settings)
	}
	// One such key would keep its whole batch from being written as JSON. The
	// words are the service's.
	if !utf8.ValidString(settings.dedupeKey) || strings.ContainsRune(settings.dedupeKey, 0) {
		return item{}, &RefusedError{Fields: map[string]string{"dedupeKey": "must be UTF-8 text without the character U+0000"}}
	}
	data, err := c.encode(event)
	if err != nil {
		return item{}, err
	}
	key := settings.dedupeKey
	if key == "" {
		key = rand.Text()
	}
	return item{key: key, action: event.Action, data: data}, nil
}

// Close stops new events and sends what waits, until it is all answered or ctx
// ends. What still waits then is lost. Set a deadline on ctx: without one, Close
// does not return while the service cannot be reached.
//
// It returns an error if any event was lost after Record accepted it, whether
// during Close or before. A later call waits for the first and returns the same,
// unless its own ctx ends first.
func (c *Client) Close(ctx context.Context) error {
	return c.queue.close(ctx)
}

// NotSaved is how many events were not saved. It counts each call of Record or
// RecordAndWait that returned an error, each event refused or dropped after
// Record accepted it, and those still waiting when Close ended. An event that
// RecordAndWait could not confirm is counted, though it may have been saved.
func (c *Client) NotSaved() int64 {
	return c.queue.notSaved.Load()
}

// logFailure logs why an event was lost, its action and the names of the fields
// that were refused. Nothing else the app sent reaches the log, not even the
// dedupe key.
func logFailure(failure Failure) {
	var fields []string
	var refused *RefusedError
	if errors.As(failure.Err, &refused) {
		fields = slices.Sorted(maps.Keys(refused.Fields))
	}
	slog.Error("recordlark: events were not saved",
		"reason", failure.Err.Error(), "action", failure.Action, "fields", fields)
}

// String gives the host the client sends to, or says that it is off.
func (c *Client) String() string {
	if c.off {
		return "recordlark client (off)"
	}
	return "recordlark client for " + c.host
}
