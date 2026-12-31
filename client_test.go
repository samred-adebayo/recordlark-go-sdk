package recordlark

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	testURL = "https://audit.example.com:8443/base"
	testKey = "rk_SECRET-KEY"
)

func TestNew(t *testing.T) {
	on := func(change func(*Config)) Config {
		config := Config{URL: testURL, APIKey: testKey}
		change(&config)
		return config
	}
	address := func(url string) Config {
		return on(func(c *Config) { c.URL = url })
	}

	refusals := []struct {
		name    string
		config  Config
		setting string
	}{
		{"empty address", address(""), "URL"},
		{"blank address", address("  \t"), "URL"},
		{"empty key", on(func(c *Config) { c.APIKey = "" }), "APIKey"},
		{"blank key", on(func(c *Config) { c.APIKey = " \n" }), "APIKey"},
		{"key with a newline", on(func(c *Config) { c.APIKey = testKey + "\n" }), "APIKey"},
		{"key with a space", on(func(c *Config) { c.APIKey = "rk_SECRET KEY" }), "APIKey"},
		{"key that is not ASCII", on(func(c *Config) { c.APIKey = "rk_SECRÉT-KEY" }), "APIKey"},
		{"relative address", address("audit-host/path"), "URL"},
		{"not http", address("ftp://audit-host"), "URL"},
		{"no host", address("https:///path-of-audit-host"), "URL"},
		{"only a port", address("http://:8080"), "URL"},
		{"user and password", address("https://audit-user:audit-pass@audit-host"), "URL"},
		{"cannot be parsed", address("https://audit-host/%zz"), "URL"},
		{"negative MaxWaiting", on(func(c *Config) { c.MaxWaiting = -1 }), "MaxWaiting"},
		{"negative WaitTimeout", on(func(c *Config) { c.WaitTimeout = -time.Second }), "WaitTimeout"},
		{"off with negative MaxWaiting", Config{Off: true, MaxWaiting: -1}, "MaxWaiting"},
		{"off with negative WaitTimeout", Config{Off: true, WaitTimeout: -1}, "WaitTimeout"},
	}
	for _, tt := range refusals {
		t.Run(tt.name, func(t *testing.T) {
			client, err := New(tt.config)

			if err == nil || client != nil {
				t.Fatalf("New() = %v, %v, want no client and an error", client, err)
			}
			if !strings.Contains(err.Error(), tt.setting) {
				t.Errorf("error = %q, want it to name %s", err, tt.setting)
			}
			for _, secret := range []string{"audit-", "audit.example", "SECR", testKey} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("error = %q, repeats %q", err, secret)
				}
			}
		})
	}

	t.Run("defaults", func(t *testing.T) {
		client, err := New(Config{URL: testURL, APIKey: testKey})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if client.maxWaiting != 10_000 {
			t.Errorf("maxWaiting = %d, want 10000", client.maxWaiting)
		}
		if client.waitTimeout != 5*time.Second {
			t.Errorf("waitTimeout = %v, want 5s", client.waitTimeout)
		}
		if client.httpClient == nil {
			t.Fatal("httpClient = nil, want one the SDK made")
		}
		if got := client.httpClient.Timeout; got != 60*time.Second {
			t.Errorf("httpClient.Timeout = %v, want 60s", got)
		}
		if client.onError == nil {
			t.Fatal("onError = nil, want one that logs")
		}

		var log bytes.Buffer
		previous := slog.Default()
		t.Cleanup(func() { slog.SetDefault(previous) })
		slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))

		client.onError(Failure{DedupeKey: "MARKER-key", Action: "MARKER-action", Err: errors.New("not sent")})

		if got := log.String(); !strings.Contains(got, "level=ERROR") || !strings.Contains(got, "not sent") {
			t.Errorf("log = %q, want the error at error level", got)
		}
		if strings.Contains(log.String(), "MARKER-key") {
			t.Errorf("log = %q, repeats what the app sent", log.String())
		}
	})

	t.Run("own settings are kept", func(t *testing.T) {
		own := &http.Client{}
		called := 0
		client, err := New(Config{
			URL: "http://localhost:8080", APIKey: testKey,
			HTTPClient: own, MaxWaiting: 3, WaitTimeout: time.Minute,
			OnError: func(Failure) { called++ },
		})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		client.onError(Failure{})
		if client.httpClient != own || client.maxWaiting != 3 || client.waitTimeout != time.Minute || called != 1 {
			t.Errorf("client = %v, the app's settings were not kept", client)
		}
	})

	t.Run("off needs no address or key", func(t *testing.T) {
		if _, err := New(Config{Off: true}); err != nil {
			t.Errorf("New() error = %v", err)
		}
	})

	t.Run("off does not check the address", func(t *testing.T) {
		if _, err := New(Config{Off: true, URL: "not an address", APIKey: " "}); err != nil {
			t.Errorf("New() error = %v", err)
		}
	})

	t.Run("redact is copied", func(t *testing.T) {
		names := []string{"apiKey"}
		client, err := New(Config{Off: true, Redact: names})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		names[0] = "changed"
		if !slices.Equal(client.redact, []string{"apiKey"}) {
			t.Errorf("redact = %q, want the names as they were given", client.redact)
		}
	})
}

func TestClientHidesAPIKey(t *testing.T) {
	tests := []struct {
		name   string
		config Config
		want   string
	}{
		{"on", Config{URL: testURL, APIKey: testKey}, "audit.example.com:8443"},
		{"off with a key", Config{URL: testURL, APIKey: testKey, Off: true}, "off"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := New(tt.config)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			if got := client.String(); !strings.Contains(got, tt.want) || strings.Contains(got, "/base") {
				t.Errorf("String() = %q, want %q and no path", got, tt.want)
			}

			holder := struct {
				Client *Client
				hidden *Client
				Value  Client
			}{client, client, *client}
			printed := []string{fmt.Sprintf("%+v", holder), fmt.Sprintf("%#v", holder), fmt.Sprintf("%+v", *client)}
			for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d"} {
				printed = append(printed, fmt.Sprintf(verb, client))
			}
			// %x prints text as hexadecimal, so look for the key in that form too.
			printed = append(printed, fmt.Sprintf("%x", client))
			for _, text := range printed {
				if strings.Contains(text, testKey) || strings.Contains(text, fmt.Sprintf("%x", testKey)) {
					t.Errorf("printed form %q holds the API key", text)
				}
			}
		})
	}
}
