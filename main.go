package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-resty/resty/v2"

	chclient "github.com/jpillora/chisel/client"
	"github.com/jpillora/chisel/share/cos"
	"github.com/jpillora/chisel/share/settings"
)

var (
	version = "dev" // Set by goreleaser
)

func main() {
	client(os.Args[1:])
}

func generatePidFile() {
	pid := []byte(strconv.Itoa(os.Getpid()))
	if err := os.WriteFile("outsystemscc.pid", pid, 0644); err != nil {
		log.Fatal(err)
	}
}

type headerFlags struct {
	http.Header
}

func (flag *headerFlags) String() string {
	out := ""
	for k, v := range flag.Header {
		out += fmt.Sprintf("%s: %s\n", k, v)
	}
	return out
}

func (flag *headerFlags) Set(arg string) error {
	index := strings.Index(arg, ":")
	if index < 0 {
		return fmt.Errorf(`invalid header (%s). Should be in the format "HeaderName: HeaderContent"`, arg)
	}
	if flag.Header == nil {
		flag.Header = http.Header{}
	}
	key := arg[0:index]
	value := arg[index+1:]
	flag.Header.Set(key, strings.TrimSpace(value))
	return nil
}

var clientHelp = `
  Usage: outsystemscc [options] <server> <remote> [remote] [remote] ...

  <server> is the URL to the server. Use the Address displayed on ODC Portal.

  <remote>s are remote connections tunneled through the server, each of
  which come in the form:

    R:<local-port>:<remote-host>:<remote-port>

  which does reverse port forwarding, sharing <remote-host>:<remote-port>
  from the client to the server's <local-port>.

    example remotes

      R:8081:192.168.0.3:8393
	  R:8082:192.168.0.4:587

    See https://github.com/OutSystems/cloud-connector for  examples in context.

  Options:

    --keepalive, An optional keepalive interval. Since the underlying
    transport is HTTP, in many instances we'll be traversing through
    proxies, often these proxies will close idle connections. You must
    specify a time with a unit, for example '5s' or '2m'. Defaults
    to '25s' (set to 0s to disable).

    --max-retry-count, Maximum number of times to retry before exiting.
    Defaults to unlimited.

    --max-retry-interval, Maximum wait time before retrying after a
    disconnection. Defaults to 5 minutes.

    --proxy, An optional HTTP CONNECT or SOCKS5 proxy which will be
    used to reach the server. Authentication can be specified
    inside the URL.
    For example, http://admin:password@my-server.com:8081
            or: socks://admin:password@my-server.com:1080

    --header, Set a custom header in the form "HeaderName: HeaderContent".
	Use the Token displayed on ODC Portal in using token as HeaderName.

	--pid Generate pid file in current working directory

    --audit, Emit a structured [AUDIT] log line for every tunneled connection.
    Each line records the matched route rule, whether the TCP forward to the
    target succeeded, dial latency, bytes transferred, and total connection
    duration. Can be used independently of -v.

    Example output:
      [AUDIT] route=R:8081:192.168.0.3:8393 success=true latency_ms=1.234 bytes_in=2048 bytes_out=512 duration_ms=310.500
      [AUDIT] route=R:8082:10.0.0.5:5432   success=false latency_ms=5003.001 bytes_in=0 bytes_out=0 duration_ms=5003.001

    Filter audit lines from a mixed log stream:
      outsystemscc --audit ... 2>&1 | grep '\[AUDIT\]'

    -v, Enable verbose logging

    --help, This help text

  Signals:
    The outsystemscc process is listening for:
      a SIGUSR2 to print process stats, and
      a SIGHUP to short-circuit the client reconnect timer

  Version:
    ` + version + ` (` + runtime.Version() + `)
`

// measuredConn wraps a net.Conn to count bytes in both directions and emit a
// single structured [AUDIT] log line when the connection closes.
//
// Read/Write are called from two independent goroutines (one per direction of
// the bidirectional pipe), so byte counters are updated with atomic ops.
// Close may be called more than once; sync.Once ensures the audit line is
// emitted exactly once.
type measuredConn struct {
	net.Conn
	route       string
	dialLatency time.Duration
	connStart   time.Time
	bytesIn     int64 // bytes received FROM the remote target (atomic)
	bytesOut    int64 // bytes sent TO the remote target (atomic)
	once        sync.Once
}

func (mc *measuredConn) Read(b []byte) (int, error) {
	n, err := mc.Conn.Read(b)
	if n > 0 {
		atomic.AddInt64(&mc.bytesIn, int64(n))
	}
	return n, err
}

func (mc *measuredConn) Write(b []byte) (int, error) {
	n, err := mc.Conn.Write(b)
	if n > 0 {
		atomic.AddInt64(&mc.bytesOut, int64(n))
	}
	return n, err
}

func (mc *measuredConn) Close() error {
	err := mc.Conn.Close()
	mc.once.Do(func() {
		logAuditEntry(
			mc.route,
			true,
			mc.dialLatency,
			time.Since(mc.connStart),
			atomic.LoadInt64(&mc.bytesIn),
			atomic.LoadInt64(&mc.bytesOut),
		)
	})
	return err
}

// logAuditEntry writes a single structured [AUDIT] line using the standard
// logger. Fields:
//
//	route       - the matched route rule, e.g. R:8081:192.168.0.3:8393
//	success     - true if the TCP connection to the target was established
//	latency_ms  - time to establish the TCP connection to the target (ms)
//	bytes_in    - bytes received from the remote target
//	bytes_out   - bytes sent to the remote target
//	duration_ms - total time the connection was open, including dial (ms)
func logAuditEntry(route string, success bool, latency, duration time.Duration, bytesIn, bytesOut int64) {
	log.Printf("[AUDIT] route=%s success=%v latency_ms=%.3f bytes_in=%d bytes_out=%d duration_ms=%.3f",
		route,
		success,
		float64(latency.Nanoseconds())/1e6,
		bytesIn,
		bytesOut,
		float64(duration.Nanoseconds())/1e6,
	)
}

// makeAuditDialContext returns a DialContext function that instruments every
// outbound TCP connection whose destination address matches one of the
// configured route targets.
//
// Connections to other addresses (e.g. the WebSocket connection to the gateway)
// are dialed normally without instrumentation.
//
// On a successful dial the returned net.Conn is wrapped in a measuredConn that
// counts bytes and emits an [AUDIT] line on Close.
// On a failed dial an [AUDIT] line with success=false is emitted immediately.
func makeAuditDialContext(remotes []string) func(context.Context, string, string) (net.Conn, error) {
	// routeByAddr maps "host:port" → full route string for O(1) lookup.
	routeByAddr := make(map[string]string, len(remotes))
	for _, r := range remotes {
		remote, err := settings.DecodeRemote(r)
		if err != nil {
			continue
		}
		addr := net.JoinHostPort(remote.RemoteHost, remote.RemotePort)
		routeByAddr[addr] = r
	}

	dialer := &net.Dialer{}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		route, tracked := routeByAddr[addr]

		start := time.Now()
		conn, err := dialer.DialContext(ctx, network, addr)
		dialLatency := time.Since(start)

		if err != nil {
			if tracked {
				logAuditEntry(route, false, dialLatency, dialLatency, 0, 0)
			}
			return nil, err
		}

		if !tracked {
			// Not a route target (e.g. the gateway WebSocket connection).
			return conn, nil
		}

		return &measuredConn{
			Conn:        conn,
			route:       route,
			dialLatency: dialLatency,
			connStart:   start,
		}, nil
	}
}

func client(args []string) {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	config := chclient.Config{Headers: http.Header{}}
	flags.DurationVar(&config.KeepAlive, "keepalive", 25*time.Second, "")
	flags.IntVar(&config.MaxRetryCount, "max-retry-count", -1, "")
	flags.DurationVar(&config.MaxRetryInterval, "max-retry-interval", 0, "")
	flags.StringVar(&config.Proxy, "proxy", "", "")
	flags.Var(&headerFlags{config.Headers}, "header", "")
	hostname := flags.String("hostname", "", "Deprecated, will be ignored")
	pid := flags.Bool("pid", false, "")
	verbose := flags.Bool("v", false, "")
	audit := flags.Bool("audit", false, "")
	flags.Usage = func() {
		fmt.Print(clientHelp)
		os.Exit(0)
	}
	flags.Parse(args)

	// Set custom User-Agent
	if config.Headers.Get("User-Agent") == "" {
		config.Headers.Set("User-Agent", fmt.Sprintf("CloudConnector/%s", version))
	}

	//pull out options, put back remaining args
	args = flags.Args()
	if len(args) < 2 {
		log.Fatalf("A server and least one remote is required")
	}

	localPorts, err := validateRemotes(args[1:])
	if err != nil {
		log.Fatal(err)
	}

	queryParams := generateQueryParameters(localPorts)

	//get server URL
	serverURL := fetchURL(createHTTPClient(&config), args[0])

	config.Server = fmt.Sprintf("%s%s", serverURL, queryParams)
	config.Remotes = args[1:]

	//default auth
	if config.Auth == "" {
		config.Auth = os.Getenv("AUTH")
	}
	//move hostname onto headers
	if *hostname != "" {
		log.Printf("[WARN] The --hostname flag will be removed in a future release. Please consider removing it to avoid breaking changes.\n" +
			"Please specify the correct server URL directly instead.\n")
	}

	// Enable per-connection audit logging when --audit is set.
	if *audit {
		config.DialContext = makeAuditDialContext(config.Remotes)
	}

	//ready
	c, err := chclient.NewClient(&config)
	if err != nil {
		log.Fatal(err)
	}
	c.Debug = *verbose
	if *pid {
		generatePidFile()
	}
	go cos.GoStats()
	ctx := cos.InterruptContext()
	if err := c.Start(ctx); err != nil {
		log.Fatal(err)
	}
	if err := c.Wait(); err != nil {
		log.Fatal(err)
	}
}

func createHTTPClient(config *chclient.Config) *resty.Client {
	client := resty.New()

	// Set proxy if configured
	if config.Proxy != "" {
		client.SetProxy(config.Proxy)
	}

	return client
}

func fetchURL(client *resty.Client, requestLocation string) string {

	client.SetRedirectPolicy(resty.NoRedirectPolicy())

	if !strings.HasPrefix(requestLocation, "http") {
		requestLocation = "http://" + requestLocation
	}

	resp, err := client.SetDoNotParseResponse(true).R().Get(requestLocation)
	if err != nil {
		if resp != nil && resp.StatusCode() == http.StatusFound {
			redirectURL := resp.Header().Get("Location")
			if redirectURL == "" {
				log.Fatalf("Redirect response missing 'Location' header")
			}
			return redirectURL
		} else {
			log.Fatalf("Failed to fetch URL '%s': %v", requestLocation, err)
		}
	}

	return requestLocation
}

func generateQueryParameters(localPorts string) string {
	return fmt.Sprintf("?id=%v&ports=%v", rand.Intn(999999999-100000000)+100000000, localPorts)
}

// validate the provided Remotes configuration is valid
func validateRemotes(remotes []string) (string, error) {
	uniqueRemotes := []string{}
	localPorts := []string{}

	for _, newRemote := range remotes {

		remote, err := settings.DecodeRemote(newRemote)
		if err != nil {
			return "", fmt.Errorf("failed to decode remote '%s': %s", newRemote, err)
		}

		// iterate all remotes already in the unique list, if duplicate is found return error
		for _, unique := range uniqueRemotes {
			validatedRemote, err := settings.DecodeRemote(unique)
			if err != nil {
				return "", fmt.Errorf("failed to decode remote '%s': %s", unique, err)
			}

			if isDuplicatedRemote(validatedRemote, remote) {
				return "", fmt.Errorf("invalid Remote configuration: local port '%s' is duplicated", remote.LocalPort)
			}
		}

		uniqueRemotes = append(uniqueRemotes, newRemote)
		localPorts = append(localPorts, remote.LocalPort)
	}

	return strings.Join(localPorts, ","), nil
}

func isDuplicatedRemote(first, second *settings.Remote) bool {
	return first.LocalPort == second.LocalPort
}
