package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/jarcoal/httpmock"
)

func Test_validateRemotes(t *testing.T) {

	tests := []struct {
		name    string
		remotes []string
		want    string
		wantErr bool
	}{
		{
			name:    "success",
			remotes: []string{"R:15800:localhost:7000", "R:15801:localhost:7001"},
			want:    "15800,15801",
			wantErr: false,
		},
		{
			name:    "error",
			remotes: []string{"R:15800:localhost:7000", "R:15800:localhost:7001"},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateRemotes(tt.remotes)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateRemotes() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("validateRemotes() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_getURL(t *testing.T) {
	tests := []struct {
		name               string
		requestLocation    string
		responseStatusCode int
		redirectLocation   string
		want               string
	}{
		{
			name:               "valid location",
			requestLocation:    "https://service.us-east-1.example.com",
			responseStatusCode: http.StatusOK,
			redirectLocation:   "",
			want:               "https://service.us-east-1.example.com",
		},

		{
			name:               "valid location - no scheme",
			requestLocation:    "service.us-east-1.example.com",
			responseStatusCode: http.StatusOK,
			redirectLocation:   "",
			want:               "http://service.us-east-1.example.com",
		},
		{
			name:               "302 redirect",
			requestLocation:    "https://service.us-east-1.example.com",
			responseStatusCode: http.StatusFound,
			redirectLocation:   "https://redirected.example.com",
			want:               "https://redirected.example.com",
		},
		{
			name:               "302 redirect - no scheme",
			requestLocation:    "service.us-east-1.example.com",
			responseStatusCode: http.StatusFound,
			redirectLocation:   "https://redirected.example.com",
			want:               "https://redirected.example.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := resty.New()

			// Activate httpmock for this client
			httpmock.ActivateNonDefault(client.GetClient())
			defer httpmock.DeactivateAndReset()
			mockRequestLocation := tt.requestLocation

			if !strings.HasPrefix(tt.requestLocation, "http") {
				mockRequestLocation = "http://" + mockRequestLocation
			}

			// Register a mocked response
			httpmock.RegisterResponder("GET", mockRequestLocation,
				func(req *http.Request) (*http.Response, error) {
					resp := httpmock.NewStringResponse(tt.responseStatusCode, "")
					resp.Header.Set("Location", tt.redirectLocation)
					return resp, nil
				},
			)

			got := fetchURL(client, tt.requestLocation)
			if got != tt.want {
				t.Errorf("getURL() = %v, want %v", got, tt.want)
			}
			if tt.responseStatusCode == http.StatusFound {
				// Check if the redirect location was set correctly
				httpmock.RegisterResponder("GET", mockRequestLocation,
					httpmock.NewStringResponder(tt.responseStatusCode, "Location: "+tt.redirectLocation),
				)
			}
		})
	}
}

// captureLog redirects the standard logger to a buffer for the duration of the
// test, restoring it when done. Returns a pointer to the buffer.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	log.SetFlags(0) // suppress timestamp for deterministic assertions
	t.Cleanup(func() {
		log.SetOutput(os.Stderr)
		log.SetFlags(log.LstdFlags)
	})
	return &buf
}

// startTCPListener starts a TCP listener on a random port and returns it.
// It accepts one connection in the background and immediately closes it.
func startTCPListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()
	return ln
}

// ----------------------------------------------------------------------------
// measuredConn tests
// ----------------------------------------------------------------------------

// Test_measuredConn_bytes verifies that Read and Write update the byte counters.
func Test_measuredConn_bytes(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()

	mc := &measuredConn{
		Conn:      client,
		route:     "R:8081:localhost:7000",
		connStart: time.Now(),
	}

	payload := []byte("hello world")

	// server → client (bytesIn)
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.Write(payload)
	}()

	buf := make([]byte, len(payload))
	mc.Read(buf)
	<-done

	// client → server (bytesOut)
	go server.Read(make([]byte, len(payload)))
	mc.Write(payload)

	if got := atomic.LoadInt64(&mc.bytesIn); got != int64(len(payload)) {
		t.Errorf("bytesIn = %d, want %d", got, len(payload))
	}
	if got := atomic.LoadInt64(&mc.bytesOut); got != int64(len(payload)) {
		t.Errorf("bytesOut = %d, want %d", got, len(payload))
	}

	mc.Close()
}

// Test_measuredConn_close_emits_audit verifies that Close emits an [AUDIT]
// line with the expected fields.
func Test_measuredConn_close_emits_audit(t *testing.T) {
	buf := captureLog(t)

	client, server := net.Pipe()
	defer server.Close()

	mc := &measuredConn{
		Conn:        client,
		route:       "R:8081:localhost:7000",
		dialLatency: 2 * time.Millisecond,
		connStart:   time.Now(),
	}
	mc.Close()

	output := buf.String()
	for _, want := range []string{"[AUDIT]", "route=R:8081:localhost:7000", "success=true"} {
		if !strings.Contains(output, want) {
			t.Errorf("audit line missing %q; got: %s", want, output)
		}
	}
}

// Test_measuredConn_close_once verifies that calling Close multiple times only
// emits a single [AUDIT] line.
func Test_measuredConn_close_once(t *testing.T) {
	buf := captureLog(t)

	client, server := net.Pipe()
	defer server.Close()

	mc := &measuredConn{
		Conn:      client,
		route:     "R:8081:localhost:7000",
		connStart: time.Now(),
	}
	mc.Close()
	mc.Close()
	mc.Close()

	lines := strings.Count(buf.String(), "[AUDIT]")
	if lines != 1 {
		t.Errorf("expected exactly 1 [AUDIT] line, got %d; output: %s", lines, buf.String())
	}
}

// ----------------------------------------------------------------------------
// makeAuditDialContext tests
// ----------------------------------------------------------------------------

// Test_makeAuditDialContext_success verifies that a successful dial to a
// tracked route address returns a *measuredConn.
func Test_makeAuditDialContext_success(t *testing.T) {
	ln := startTCPListener(t)
	host, port, _ := net.SplitHostPort(ln.Addr().String())
	route := fmt.Sprintf("R:8081:%s:%s", host, port)

	dialFn := makeAuditDialContext([]string{route})
	conn, err := dialFn(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	mc, ok := conn.(*measuredConn)
	if !ok {
		t.Fatalf("expected *measuredConn, got %T", conn)
	}
	if mc.route != route {
		t.Errorf("route = %q, want %q", mc.route, route)
	}
}

// Test_makeAuditDialContext_failure verifies that a failed dial to a tracked
// route address emits an [AUDIT] line with success=false immediately.
func Test_makeAuditDialContext_failure(t *testing.T) {
	buf := captureLog(t)

	// Port 1 is privileged and never listening in test environments.
	route := "R:8081:127.0.0.1:1"
	dialFn := makeAuditDialContext([]string{route})

	_, err := dialFn(context.Background(), "tcp", "127.0.0.1:1")
	if err == nil {
		t.Fatal("expected dial to fail, but it succeeded")
	}

	output := buf.String()
	for _, want := range []string{"[AUDIT]", "route=R:8081:127.0.0.1:1", "success=false"} {
		if !strings.Contains(output, want) {
			t.Errorf("audit line missing %q; got: %s", want, output)
		}
	}
}

// Test_makeAuditDialContext_untracked verifies that connections to addresses
// not in the route list are dialed normally without [AUDIT] logging and
// without wrapping in measuredConn.
func Test_makeAuditDialContext_untracked(t *testing.T) {
	buf := captureLog(t)

	ln := startTCPListener(t)

	// Empty route list — nothing is tracked.
	dialFn := makeAuditDialContext([]string{})
	conn, err := dialFn(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	if _, ok := conn.(*measuredConn); ok {
		t.Fatal("untracked address should return plain net.Conn, not *measuredConn")
	}
	if strings.Contains(buf.String(), "[AUDIT]") {
		t.Errorf("untracked address should not emit [AUDIT] line; got: %s", buf.String())
	}
}

// Test_makeAuditDialContext_close_logs_audit is an integration test that dials
// a real listener, exchanges bytes through the measuredConn, and verifies the
// final [AUDIT] line on Close contains all expected fields and accurate counts.
func Test_makeAuditDialContext_close_logs_audit(t *testing.T) {
	buf := captureLog(t)

	// Echo server: reads whatever is sent and writes it back.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		b := make([]byte, 64)
		n, _ := conn.Read(b)
		conn.Write(b[:n])
	}()

	host, port, _ := net.SplitHostPort(ln.Addr().String())
	route := fmt.Sprintf("R:9090:%s:%s", host, port)

	dialFn := makeAuditDialContext([]string{route})
	conn, err := dialFn(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}

	payload := []byte("ping")
	conn.Write(payload)

	reply := make([]byte, len(payload))
	conn.Read(reply)

	conn.Close()

	output := buf.String()
	wantFields := []string{
		"[AUDIT]",
		fmt.Sprintf("route=%s", route),
		"success=true",
		fmt.Sprintf("bytes_in=%d", len(payload)),
		fmt.Sprintf("bytes_out=%d", len(payload)),
	}
	for _, want := range wantFields {
		if !strings.Contains(output, want) {
			t.Errorf("audit line missing %q; got: %s", want, output)
		}
	}
}
