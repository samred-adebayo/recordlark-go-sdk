package recordlark

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// This file sends one event while the app waits, and tries again until the event
// is saved, is refused or the wait is over. Its errors are in the SDK's own
// words, for the reason those of send.go are.

const (
	// The wait between two tries starts at firstTryWait and doubles up to
	// maxTryWait.
	firstTryWait = 100 * time.Millisecond
	maxTryWait   = time.Second
)

// Saved is what the service gave a saved event.
type Saved struct {
	ID       string
	Sequence int64
	Hash     string
}

// ErrNotConfirmed means it is not known whether the event was saved. Sending it
// again with the same dedupe key is safe.
var ErrNotConfirmed = errors.New("recordlark: the event was not confirmed as saved")

// RecordAndWait hides the secrets in event and checks it as Record does, sends
// it at once and returns when the service has saved it. It does not wait for the
// events of Record, and may be saved before them.
//
// While the service cannot be reached or cannot take the event, it is sent again
// until ctx ends. A ctx with no deadline is given Config.WaitTimeout.
//
// An error is one of these: a *RefusedError, for an event that will not be saved
// as it is, whoever refused it, or that the service refused because a usage limit
// is reached; ErrClosed; or one that matches ErrNotConfirmed, and also ctx.Err()
// when the wait ended. Nothing is kept or sent later after an error, and
// Config.OnError is not called.
//
// A dedupe key with a control character, or with a space at either end, is
// refused. A switched-off client gives an empty Saved and no error for an event
// that passes the checks.
func (c *Client) RecordAndWait(ctx context.Context, event Event, opts ...RecordOption) (saved Saved, err error) {
	defer func() {
		if err != nil {
			c.queue.notSaved.Add(1)
		}
	}()
	added, err := c.prepare(event, opts)
	if err != nil {
		return Saved{}, err
	}
	// HTTP trims spaces from a header, so the key would not be the one that
	// Record sends, and refuses control characters.
	if !staysInHeader(added.key) {
		return Saved{}, &RefusedError{Fields: map[string]string{
			"dedupeKey": "must not hold a control character, or begin or end with a space"}}
	}
	select {
	case <-c.queue.closing:
		return Saved{}, ErrClosed
	default:
	}
	if c.off {
		return Saved{}, nil
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.waitTimeout)
		defer cancel()
	}

	last := "nothing, as it was not made"
	wait := firstTryWait
	for {
		if ended := ctx.Err(); ended != nil {
			return Saved{}, fmt.Errorf("%w: %w; the last try got %s", ErrNotConfirmed, ended, last)
		}
		saved, again, err := c.sender.saveOne(ctx, added)
		if again == "" {
			return saved, err
		}
		last = again
		select {
		case <-time.After(wait):
			wait = min(2*wait, maxTryWait)
		case <-ctx.Done():
		}
	}
}

// staysInHeader reports whether key arrives as it is when sent in a header.
func staysInHeader(key string) bool {
	control := func(i int) bool { return key[i] < ' ' || key[i] == 0x7f }
	for i := range len(key) {
		if control(i) {
			return false
		}
	}
	return strings.Trim(key, " ") == key
}

type receivedSaved struct {
	Data struct {
		ID        string `json:"id"`
		Sequence  int64  `json:"sequence"`
		Integrity struct {
			Hash string `json:"hash"`
		} `json:"integrity"`
	} `json:"data"`
}

// saveOne sends one event once. A non-empty again says what this try met and
// that another may succeed. Otherwise saved and err are the result.
func (s *sender) saveOne(ctx context.Context, added item) (saved Saved, again string, err error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.eventEndpoint, bytes.NewReader(added.data))
	if err != nil {
		return Saved{}, "", fmt.Errorf("%w: a request cannot be made for URL", ErrNotConfirmed)
	}
	s.setHeaders(request)
	request.Header.Set("Idempotency-Key", added.key)

	response, err := s.client.Do(request)
	if err != nil {
		return Saved{}, "no answer", nil
	}
	defer response.Body.Close()

	switch status := response.StatusCode; {
	case status == http.StatusOK || status == http.StatusCreated:
		// The event may have been saved, and its dedupe key makes sending it
		// again safe.
		var body receivedSaved
		if err := json.UnmarshalRead(response.Body, &body); err != nil ||
			body.Data.ID == "" || body.Data.Sequence < 1 || body.Data.Integrity.Hash == "" {
			return Saved{}, fmt.Sprintf("an answer with status %d that could not be read", status), nil
		}
		return Saved{ID: body.Data.ID, Sequence: body.Data.Sequence, Hash: body.Data.Integrity.Hash}, "", nil
	case status == http.StatusRequestTimeout || status == http.StatusTooManyRequests ||
		(status >= 500 && status <= 599):
		return Saved{}, fmt.Sprintf("status %d", status), nil
	case status == http.StatusUnprocessableEntity:
		return Saved{}, "", s.refusal(receivedResult{Reason: "invalid", Errors: fieldErrors(response)})
	case status == http.StatusConflict:
		return Saved{}, "", s.refusal(receivedResult{Reason: "conflict"})
	case status == http.StatusPaymentRequired && limitReached(response):
		return Saved{}, "", s.refusal(receivedResult{Reason: "limit"})
	case status == http.StatusUnauthorized:
		return Saved{}, "", &RefusedError{Reason: "the service refused the API key"}
	case status == http.StatusBadRequest:
		return Saved{}, "", &RefusedError{Reason: "the service could not read the event"}
	case status >= 300 && status <= 399:
		return Saved{}, "", fmt.Errorf("%w: the service answered with a redirect, which is not followed; check URL", ErrNotConfirmed)
	default:
		return Saved{}, "", fmt.Errorf("%w: the service answered with status %d", ErrNotConfirmed, status)
	}
}

// limitReached reports whether the answer, a 402, says that a usage limit is
// reached. A 402 for another reason, or one that cannot be read, does not.
func limitReached(response *http.Response) bool {
	var body struct {
		Reason string `json:"reason"`
	}
	err := json.UnmarshalRead(response.Body, &body)
	return err == nil && body.Reason == "limit"
}

// fieldErrors reads the refused fields of a 422, and gives none if it cannot.
// This endpoint names the dedupe key by its header.
func fieldErrors(response *http.Response) map[string]string {
	var body struct {
		Errors map[string]string `json:"errors"`
	}
	if err := json.UnmarshalRead(response.Body, &body); err != nil {
		return nil
	}
	if reason, ok := body.Errors["Idempotency-Key"]; ok {
		delete(body.Errors, "Idempotency-Key")
		body.Errors["dedupeKey"] = reason
	}
	return body.Errors
}
