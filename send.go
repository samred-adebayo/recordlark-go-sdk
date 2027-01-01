package recordlark

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// This file sends events to the service over HTTP and reads its answer to a
// batch. wait.go does so for a single event. Every error it gives is in the SDK's
// own words: an error of net/http, a message of the service and an address can
// each repeat the API key.

// version is the SDK's version, which the service saves with each event.
const version = "0.1.1"

// sender sends events to one service.
type sender struct {
	batchEndpoint string
	eventEndpoint string
	// apiKey is a pointer for the reason it is one in Client.
	apiKey *string
	client http.Client
}

// newSender returns a sender to the service at address. It works on a copy of
// client that follows no redirect, so that neither the API key nor the events
// reach a second address.
func newSender(address *url.URL, apiKey string, client *http.Client) *sender {
	own := *client
	own.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &sender{
		batchEndpoint: address.JoinPath("v1", "events", "batch").String(),
		eventEndpoint: address.JoinPath("v1", "events").String(),
		apiKey:        &apiKey,
		client:        own,
	}
}

// setHeaders sets the headers every request has.
func (s *sender) setHeaders(request *http.Request) {
	request.Header.Set("Authorization", "Bearer "+*s.apiKey)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Recordlark-SDK", "go/"+version)
}

type sentEvent struct {
	DedupeKey string         `json:"dedupeKey"`
	Event     jsontext.Value `json:"event"`
}

type sentBody struct {
	Events []sentEvent `json:"events"`
}

// send is a sendFunc.
func (s *sender) send(ctx context.Context, batch []item) ([]error, bool) {
	body := sentBody{Events: make([]sentEvent, len(batch))}
	for i, item := range batch {
		body.Events[i] = sentEvent{DedupeKey: item.key, Event: item.data}
	}
	// The strings of an event go as they were written when it was checked.
	data, err := json.Marshal(body, jsontext.PreserveRawStrings(true))
	if err != nil {
		// Trying again would give the same, and block the queue for good.
		return dropAll(batch, errors.New("recordlark: the batch cannot be written as JSON"))
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.batchEndpoint, bytes.NewReader(data))
	if err != nil {
		return dropAll(batch, errors.New("recordlark: a request cannot be made for URL"))
	}
	s.setHeaders(request)

	response, err := s.client.Do(request)
	if err != nil {
		return nil, true
	}
	defer response.Body.Close()

	// Only the body of a 200 is read.
	switch status := response.StatusCode; {
	case status == http.StatusOK:
		return s.results(response, len(batch))
	case status == http.StatusRequestTimeout || status == http.StatusTooManyRequests ||
		(status >= 500 && status <= 599):
		return nil, true
	case status == http.StatusBadRequest:
		return dropAll(batch, errors.New("recordlark: the service could not read the batch"))
	case status == http.StatusUnauthorized:
		return dropAll(batch, errors.New("recordlark: API key refused"))
	case status >= 300 && status <= 399:
		return dropAll(batch, errors.New("recordlark: the service answered with a redirect, which is not followed; check URL"))
	default:
		return dropAll(batch, fmt.Errorf("recordlark: the service answered with status %d", status))
	}
}

// dropAll drops every event of the batch for the same reason.
func dropAll(batch []item, err error) ([]error, bool) {
	return slices.Repeat([]error{err}, len(batch)), false
}

type receivedResult struct {
	Status string            `json:"status"`
	Reason string            `json:"reason"`
	Errors map[string]string `json:"errors"`
}

type receivedBody struct {
	Data struct {
		Results []receivedResult `json:"results"`
	} `json:"data"`
}

// results reads the answer for a batch of n events. An answer that cannot be
// understood gives "try again": the events may have been saved, and their dedupe
// keys make sending them again safe.
func (s *sender) results(response *http.Response, n int) ([]error, bool) {
	var body receivedBody
	if err := json.UnmarshalRead(response.Body, &body); err != nil || len(body.Data.Results) != n {
		return nil, true
	}
	results := make([]error, n)
	for i, result := range body.Data.Results {
		switch result.Status {
		case "saved", "duplicate":
		case "refused":
			results[i] = s.refusal(result)
		default:
			return nil, true
		}
	}
	return results, false
}

// refusal is the error for an event the service refused. The service's message
// is never used, and the API key is taken out of what is.
func (s *sender) refusal(result receivedResult) *RefusedError {
	hide := func(text string) string {
		return strings.ReplaceAll(text, *s.apiKey, redactedValue)
	}
	switch result.Reason {
	case "invalid":
		if len(result.Errors) == 0 {
			return &RefusedError{Reason: "the service says the event is not valid"}
		}
		fields := make(map[string]string, len(result.Errors))
		for name, reason := range result.Errors {
			fields[hide(name)] = hide(reason)
		}
		return &RefusedError{Fields: fields}
	case "conflict":
		return &RefusedError{Reason: "the dedupe key was used for an event with other content"}
	case "limit":
		return &RefusedError{Reason: "a usage limit is reached"}
	case "too_large":
		return &RefusedError{Reason: "is larger than 65,536 bytes of JSON"}
	default:
		return &RefusedError{Reason: "the service refused it for a reason this SDK does not know"}
	}
}
