package natsjs_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/velmie/broker"
	"github.com/velmie/broker/natsjs/v4"
)

func TestConnectionConfigValidation(t *testing.T) {
	base := natsjs.ConnectionConfig{
		URL:            "nats://127.0.0.1:4222",
		TLSMode:        "disabled",
		ConnectTimeout: time.Second,
		ReconnectWait:  time.Second,
		MaxReconnects:  0,
		InboxPrefix:    "_INBOX.bookstore",
	}
	if err := base.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*natsjs.ConnectionConfig)
	}{
		{
			name:   "IPv6 loopback without TLS",
			change: func(c *natsjs.ConnectionConfig) { c.URL = "nats://[::1]:4222" },
		},
		{
			name:   "loopback TLS without credentials",
			change: func(c *natsjs.ConnectionConfig) { c.TLSMode = "verify" },
		},
		{
			name: "remote TLS with credentials",
			change: func(c *natsjs.ConnectionConfig) {
				c.URL = "nats://example.com:4222"
				c.Username = "a"
				c.Password = "b"
				c.TLSMode = "verify"
			},
		},
		{
			name:   "unlimited reconnects",
			change: func(c *natsjs.ConnectionConfig) { c.MaxReconnects = -1 },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.change(&cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
	badPort := base
	badPort.URL = "nats://127.0.0.1:invalid"
	var urlField *broker.FieldError
	if err := badPort.Validate(); !errors.As(err, &urlField) || urlField.Field != "url" || urlField.Reason != "type" {
		t.Fatalf("invalid port not identified: %v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*natsjs.ConnectionConfig)
		field  string
	}{
		{
			name:   "url credentials",
			change: func(c *natsjs.ConnectionConfig) { c.URL = "nats://u:p@localhost:4222" },
			field:  "url",
		},
		{
			name:   "remote credentials",
			change: func(c *natsjs.ConnectionConfig) { c.URL = "nats://example.com:4222" },
			field:  "username",
		},
		{
			name: "remote TLS",
			change: func(c *natsjs.ConnectionConfig) {
				c.URL = "nats://example.com:4222"
				c.Username = "a"
				c.Password = "b"
			},
			field: "tls_mode",
		},
		{
			name:   "zero timeout",
			change: func(c *natsjs.ConnectionConfig) { c.ConnectTimeout = 0 },
			field:  "connect_timeout",
		},
		{
			name:   "invalid inbox",
			change: func(c *natsjs.ConnectionConfig) { c.InboxPrefix = "_INBOX.*" },
			field:  "inbox_prefix",
		},
		{
			name:   "hostname without TLS",
			change: func(c *natsjs.ConnectionConfig) { c.URL = "nats://localhost:4222" },
			field:  "tls_mode",
		},
		{
			name:   "unknown TLS mode",
			change: func(c *natsjs.ConnectionConfig) { c.TLSMode = "skip" },
			field:  "tls_mode",
		},
		{
			name:   "password without username",
			change: func(c *natsjs.ConnectionConfig) { c.Password = "b" },
			field:  "username",
		},
		{
			name:   "username without password",
			change: func(c *natsjs.ConnectionConfig) { c.Username = "a" },
			field:  "password",
		},
		{
			name:   "CA file without TLS",
			change: func(c *natsjs.ConnectionConfig) { c.TLSCAFile = "ca.pem" },
			field:  "tls_ca_file",
		},
		{
			name:   "server name without TLS",
			change: func(c *natsjs.ConnectionConfig) { c.TLSServerName = "nats.test" },
			field:  "tls_server_name",
		},
		{
			name:   "zero reconnect wait",
			change: func(c *natsjs.ConnectionConfig) { c.ReconnectWait = 0 },
			field:  "reconnect_wait",
		},
		{
			name:   "negative reconnects",
			change: func(c *natsjs.ConnectionConfig) { c.MaxReconnects = -2 },
			field:  "max_reconnects",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.change(&cfg)
			err := cfg.Validate()
			joined, ok := err.(interface{ Unwrap() []error })
			if !ok {
				t.Fatalf("expected joined field errors: %v", err)
			}
			for _, violation := range joined.Unwrap() {
				var field *broker.FieldError
				if errors.As(violation, &field) && field.Field == tc.field {
					return
				}
			}
			t.Fatalf("missing %s: %v", tc.field, err)
		})
	}
}

func TestConnectionConfigURLRules(t *testing.T) {
	const (
		character = "expected a single NATS endpoint without credentials, query or fragment"
		form      = "expected nats://host:port"
		port      = "expected host and port in range 1 to 65535"
	)
	for _, tc := range []struct {
		name string
		url  string
		rule string
	}{
		{"scheme", "tls://127.0.0.1:4222", form},
		{"path", "nats://127.0.0.1:4222/", form},
		{"query", "nats://127.0.0.1:4222?", character},
		{"fragment", "nats://127.0.0.1:4222#secret", character},
		{"list", "nats://127.0.0.1:4222,nats://127.0.0.1:4223", character},
		{"port range", "nats://127.0.0.1:70000", port},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := natsjs.ConnectionConfig{
				URL:            tc.url,
				TLSMode:        "disabled",
				ConnectTimeout: time.Second,
				ReconnectWait:  time.Second,
				InboxPrefix:    "_INBOX",
			}
			err := cfg.Validate()
			var field *broker.FieldError
			if !errors.As(err, &field) || field.Field != "url" {
				t.Fatalf("url not identified: %v", err)
			}
			if cause := errors.Unwrap(field.Cause); cause == nil || cause.Error() != tc.rule {
				t.Fatalf("rule: %v, want %q", cause, tc.rule)
			}
			_, value, _ := strings.Cut(tc.url, "://")
			if strings.Contains(err.Error(), value) || strings.Contains(err.Error(), "secret") {
				t.Fatalf("error repeats the value: %v", err)
			}
		})
	}
}

func TestOpenConnectionCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := natsjs.ConnectionConfig{
		URL:            "nats://127.0.0.1:4222",
		TLSMode:        "disabled",
		ConnectTimeout: time.Second,
		ReconnectWait:  time.Second,
		InboxPrefix:    "_INBOX",
	}
	_, err := natsjs.OpenConnection(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

func TestOpenConnectionRealServerAndCAFailure(t *testing.T) {
	cfg := natsjs.ConnectionConfig{
		URL:            serverURL,
		TLSMode:        "disabled",
		ConnectTimeout: time.Second,
		ReconnectWait:  time.Second,
		InboxPrefix:    "_INBOX.bookstore",
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	conn, err := natsjs.OpenConnection(t.Context(), cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	cfg.TLSMode = "verify"
	cfg.TLSCAFile = t.TempDir() + "/missing.pem"
	_, err = natsjs.OpenConnection(t.Context(), cfg, logger)
	var pathError *os.PathError
	if !errors.As(err, &pathError) || !strings.Contains(err.Error(), "tls_ca_file") {
		t.Fatalf("expected CA field and filesystem cause: %v", err)
	}
}

func TestConfiguredConnectionReconnectLimit(t *testing.T) {
	cfg := natsjs.ConnectionConfig{
		URL:            serverURL,
		TLSMode:        "disabled",
		ConnectTimeout: time.Second,
		ReconnectWait:  50 * time.Millisecond,
		MaxReconnects:  0,
		InboxPrefix:    "_INBOX",
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	conn, err := natsjs.OpenConnection(t.Context(), cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	restartServer(t)
	waitUntil(t, conn.IsClosed)
}

func TestConnectionFailureRetainsTLSAndDialCauses(t *testing.T) {
	cfg := natsjs.ConnectionConfig{
		URL:            "nats://127.0.0.1:4222",
		TLSMode:        "verify",
		ConnectTimeout: time.Second,
		ReconnectWait:  time.Second,
		InboxPrefix:    "_INBOX",
	}
	cfg.TLSCAFile = t.TempDir() + "/invalid.pem"
	if err := os.WriteFile(cfg.TLSCAFile, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, err := natsjs.OpenConnection(t.Context(), cfg, logger); err == nil || !strings.Contains(err.Error(), "tls_ca_file") {
		t.Fatalf("missing CA field: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	cfg.URL = "nats://" + listener.Addr().String()
	cfg.TLSMode = "disabled"
	cfg.TLSCAFile = ""
	cfg.ConnectTimeout = 50 * time.Millisecond
	started := time.Now()
	if conn, err := natsjs.OpenConnection(t.Context(), cfg, logger); err == nil {
		conn.Close()
		t.Fatal("stalled protocol accepted")
	}
	if time.Since(started) > time.Second {
		t.Fatal("dial exceeded the configured deadline")
	}
}

func TestConnectionConfigURLErrorsKeepCauses(t *testing.T) {
	base := natsjs.ConnectionConfig{
		URL:            "nats://127.0.0.1:4222",
		TLSMode:        "disabled",
		ConnectTimeout: time.Second,
		ReconnectWait:  time.Second,
		InboxPrefix:    "_INBOX",
	}
	missingPort := base
	missingPort.URL = "nats://127.0.0.1"
	var addrErr *net.AddrError
	if err := missingPort.Validate(); !errors.As(err, &addrErr) {
		t.Fatalf("missing port cause = %v, want *net.AddrError", err)
	}
	badPort := base
	badPort.URL = "nats://127.0.0.1:invalid"
	var numErr *strconv.NumError
	if err := badPort.Validate(); !errors.As(err, &numErr) {
		t.Fatalf("invalid port cause = %v, want *strconv.NumError", err)
	}
	withCredentials := base
	withCredentials.URL = "nats://user:secret-password@127.0.0.1:bad"
	err := withCredentials.Validate()
	if err == nil || strings.Contains(err.Error(), "secret-password") {
		t.Fatalf("credentials error = %v, want rejection without the password", err)
	}
}
