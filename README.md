# Recordlark Go SDK

Send audit events from a Go app to a Recordlark service: who did what, to what, and when. The SDK uses the standard library only.

## Install

```sh
go get recordlark.com/go
```

The package is named `recordlark`, which is not the last part of the path, so import it with that name, as the programs below do.

It needs Go 1.27 or later, with the `jsonv2` experiment left on. It does not build with `GOEXPERIMENT=nojsonv2`.

## Record an event

Make one client when the app starts, here from two environment variables: `RECORDLARK_URL`, the service's address, and `RECORDLARK_API_KEY`, the project's API key.

`Record` puts an event in memory and returns without waiting. The events are sent in batches from there, and sent again while the service cannot take them.

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	recordlark "recordlark.com/go"
)

func main() {
	client, err := recordlark.New(recordlark.Config{
		URL:    os.Getenv("RECORDLARK_URL"),
		APIKey: os.Getenv("RECORDLARK_API_KEY"),
	})
	if err != nil {
		log.Fatal(err)
	}
	// Close before the app exits, with a deadline.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.Close(ctx); err != nil {
			log.Print(err)
		}
	}()

	// An error here means the event was not taken.
	err = client.Record(context.Background(), recordlark.Event{
		Action:     "user.signed_in",
		OccurredAt: time.Now(),
		Actor:      recordlark.Actor{ID: "user_12"},
	})
	if err != nil {
		log.Print(err)
	}
}
```

Set `OccurredAt`. An event without it gets the time the service receives it, which is much later after an outage.

The SDK checks an event before it is sent, and refuses one that is not valid with an error that says why: for example, one with no `Action`, or with the character U+0000 in any text or key.

## Wait until an event is saved

`RecordAndWait` is for an action that must be on record before the app goes on. It sends one event at once and returns the saved id, sequence and hash. It waits until the context ends, or 5 seconds if the context has no deadline.

```go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	recordlark "recordlark.com/go"
)

func main() {
	client, err := recordlark.New(recordlark.Config{
		URL:    os.Getenv("RECORDLARK_URL"),
		APIKey: os.Getenv("RECORDLARK_API_KEY"),
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer client.Close(ctx)

	saved, err := client.RecordAndWait(ctx, recordlark.Event{
		Action:     "loan.approved",
		OccurredAt: time.Now(),
		Actor:      recordlark.Actor{ID: "user_12"},
		Targets:    []recordlark.Target{{Type: "loan", ID: "loan_7"}},
	}, recordlark.WithDedupeKey("loan_7-approved"))

	var refused *recordlark.RefusedError
	switch {
	case errors.As(err, &refused):
		log.Print("the event was not saved: ", refused)
	case errors.Is(err, recordlark.ErrNotConfirmed):
		// It may or may not be saved. Sending it again with the same dedupe
		// key is safe.
		log.Print(err)
	case err != nil:
		log.Print(err)
	default:
		log.Printf("saved: id %s, sequence %d, hash %s", saved.ID, saved.Sequence, saved.Hash)
	}
}
```

After an error, nothing is sent later: the app decides what to do. An event that the service refuses because a usage limit is reached gives a `*RefusedError` at once, with the reason `a usage limit is reached`.

## Lost events

Events that `Record` accepted wait in memory only. **An event still in memory is lost if the app crashes, or exits without `Close`.** Note that `log.Fatal` and `os.Exit` run no deferred calls.

`Config.OnError` is told of the events that the service refuses or the SDK drops, with the reason. One reason is `a usage limit is reached`: such an event is not sent again. The events still waiting when `Close` ends give one call with their number in the error, and no action. Without `OnError`, lost events are logged with `slog`. `OnError` must not call `Close`: the two would wait for each other for ever.

`client.NotSaved()` says how many events were not saved.

## Hide secret fields

Secrets are hidden before anything is sent. The value of a key named `password`, `token`, `secret`, `pin`, `bvn` or `nin`, or with one of these as a word, such as `accessToken`, is sent as `[redacted]`. `Config.Redact` adds names.

**Only keys inside `Changes` and each `Metadata` are hidden.** A secret in `Reason` or another fixed field, inside a text value, or under a name that is not listed is sent as it is, and a saved event cannot be changed.

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	recordlark "recordlark.com/go"
)

func main() {
	client, err := recordlark.New(recordlark.Config{
		URL:    os.Getenv("RECORDLARK_URL"),
		APIKey: os.Getenv("RECORDLARK_API_KEY"),
		// A name of two words matches only a whole key, so list each spelling.
		Redact: []string{"apiKey", "api_key"},
		OnError: func(failure recordlark.Failure) {
			log.Printf("audit event lost: %s: %v", failure.Action, failure.Err)
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer client.Close(ctx)

	err = client.Record(ctx, recordlark.Event{
		Action:     "account.updated",
		OccurredAt: time.Now(),
		Actor:      recordlark.Actor{ID: "user_12"},
		Changes: recordlark.Changes{
			"password": {From: "old value", To: "new value"}, // both are hidden
		},
		Metadata: map[string]any{"apiKey": "a value to hide"},
	})
	if err != nil {
		log.Print(err)
	}
}
```

## Switch it off

With `Config.Off` set, the client checks and hides as usual but sends nothing, and needs no address or key. It is useful in tests.

## Example program

[example](example) records one event each way. With the two variables set:

```sh
go run recordlark.com/go/example@latest
```

## Licence and changes

MIT, see [LICENSE](LICENSE).

The SDK is developed in this repository. Changes are made here by pull request, and `go vet ./...` and `go test -race ./...` must pass.
