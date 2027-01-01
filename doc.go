// Package recordlark is the Go SDK for Recordlark. An app uses it to send
// audit events to a Recordlark service.
//
// It is its own module so that importing it never pulls in the service's
// dependencies, and it uses the standard library only.
//
// Secrets are hidden before anything is sent. Inside Changes and each Metadata,
// the value of a key named password, token, secret, pin, bvn or nin is sent as
// [redacted], and so is a key with one of these as a word, such as accessToken
// or user_password. Config.Redact adds names. The app's own event is not
// changed. Only keys are looked at: a secret under a name that is not listed
// (passwd, tokens, cvv), in Reason or another fixed field, or inside a text
// value is sent as it is, and a saved event cannot be changed.
//
// An event with the character U+0000 in any text or key is refused before it is
// sent, because the service never saves one. The character does no harm in a
// value that is hidden.
//
// Client.Record puts an event in memory and returns without waiting. The events
// are sent in batches from there, and sent again with growing waits while the
// service cannot take them. Config.OnError is told of the ones that are lost,
// such as an event the service refuses because a usage limit is reached, which
// is not sent again. Call Client.Close, with a deadline, before the app exits.
// Events that still wait are lost if the app crashes or exits without it. A
// batch goes to the service over HTTP with the API key, and no redirect is
// followed.
//
// Client.RecordAndWait is for an action that must be on record before the app
// goes on. It sends one event at once and returns the saved id, sequence and
// hash. If it cannot, its error says either that the event was refused (a
// *RefusedError), also when a usage limit is reached, or that it is not known
// whether it was saved (ErrNotConfirmed), and the app decides what to do.
// Nothing is sent later.
//
// The program in the example directory records an event each way.
package recordlark
