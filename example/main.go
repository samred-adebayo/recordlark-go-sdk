// Command example records one event with each of Record and RecordAndWait, and
// prints where the second was saved. It reads the service's address from
// RECORDLARK_URL and the project's API key from RECORDLARK_API_KEY:
//
//	RECORDLARK_URL=http://127.0.0.1:8080 RECORDLARK_API_KEY=... go run ./example
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	recordlark "recordlark.com/go"
)

func main() {
	os.Exit(run(os.Stdout, os.Stderr))
}

// run returns the exit code: 0 when both events were saved.
func run(stdout, stderr io.Writer) (code int) {
	client, err := recordlark.New(recordlark.Config{
		URL:    os.Getenv("RECORDLARK_URL"),
		APIKey: os.Getenv("RECORDLARK_API_KEY"),
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// An app would use the context of the request it is answering.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Close sends what Record put in memory, so it is called however the rest
	// goes.
	defer func() {
		if err := client.Close(ctx); err != nil {
			fmt.Fprintln(stderr, err)
			code = 1
		}
	}()

	// Record does not wait: an error here means the event was not taken.
	if err := client.Record(ctx, recordlark.Event{
		Action:     "user.logged_in",
		OccurredAt: time.Now(),
		Actor:      recordlark.Actor{ID: "user-1"},
	}); err != nil {
		fmt.Fprintln(stderr, err)
		code = 1
	}

	// RecordAndWait returns when the event is saved, for an action that must be
	// on record before the app goes on.
	saved, err := client.RecordAndWait(ctx, recordlark.Event{
		Action:     "loan.approved",
		OccurredAt: time.Now(),
		Actor:      recordlark.Actor{ID: "user-1"},
		Targets:    []recordlark.Target{{Type: "loan", ID: "loan-7"}},
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "saved: id %s, sequence %d\n", saved.ID, saved.Sequence)
	return code
}
