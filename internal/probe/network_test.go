package probe

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
)

func TestTCPRealConnectionAndRefusalNeverBecomePacketLoss(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, e := listener.Accept()
		if e == nil {
			conn.Close()
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	task := testTask("tcp", "127.0.0.1")
	task.Port = &port
	runner := NewNetworkRunner()
	defer runner.Close()
	result := runner.Check(context.Background(), task).Result
	if result.Status != "up" || result.LatencyMS == nil || result.PacketLossPct != nil || result.PacketsSent != nil || result.HTTPStatus != nil {
		t.Fatalf("bad TCP result %+v", result)
	}
	listener.Close()
	<-done
	result = runner.Check(context.Background(), task).Result
	if result.Status != "down" || result.ErrorCode == nil || *result.ErrorCode != "connection_refused" || result.PacketLossPct != nil {
		t.Fatalf("bad refusal %+v", result)
	}
}
func TestHTTPStatusRedirectPrivacyAndCancellation(t *testing.T) {
	var mu sync.Mutex
	redirectVisits := 0
	privacyViolation := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.ContentLength > 0 {
			mu.Lock()
			privacyViolation = true
			mu.Unlock()
		}
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/destination", http.StatusFound)
		case "/destination":
			mu.Lock()
			redirectVisits++
			mu.Unlock()
		case "/status":
			w.WriteHeader(503)
		case "/slow":
			<-r.Context().Done()
		default:
			w.WriteHeader(204)
		}
	}))
	defer server.Close()
	runner := NewNetworkRunner()
	defer runner.Close()
	task := testTask("http", server.URL)
	task.ExpectedStatus = ptr(204)
	if r := runner.Check(context.Background(), task).Result; r.Status != "up" || r.HTTPStatus == nil || *r.HTTPStatus != 204 {
		t.Fatalf("HTTP expected status %+v", r)
	}
	task.Target = server.URL + "/redirect"
	task.ExpectedStatus = ptr(302)
	if r := runner.Check(context.Background(), task).Result; r.Status != "up" || *r.HTTPStatus != 302 {
		t.Fatalf("redirect not observed %+v", r)
	}
	task.Target = server.URL + "/status"
	task.ExpectedStatus = ptr(200)
	if r := runner.Check(context.Background(), task).Result; r.Status != "down" || *r.ErrorCode != "http_status" || *r.HTTPStatus != 503 || r.PacketLossPct != nil {
		t.Fatalf("status mismatch %+v", r)
	}
	task.Target = server.URL + "/slow"
	started := time.Now()
	if r := runner.Check(context.Background(), task).Result; r.Status != "down" || *r.ErrorCode != "timeout" || time.Since(started) > time.Second {
		t.Fatalf("HTTP timeout %+v", r)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if r := runner.Check(ctx, task).Result; r.ErrorCode == nil || *r.ErrorCode != "cancelled" {
		t.Fatalf("cancellation %+v", r)
	}
	mu.Lock()
	defer mu.Unlock()
	if redirectVisits != 0 || privacyViolation {
		t.Fatal("HTTP followed redirect or sent credentials/body")
	}
}
func TestHTTPSValidatesCertificateAndSupportsTrustedTLS(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	runner := NewNetworkRunner()
	defer runner.Close()
	task := testTask("http", server.URL)
	task.ExpectedStatus = ptr(204)
	if r := runner.Check(context.Background(), task).Result; r.Status != "down" || r.ErrorCode == nil || *r.ErrorCode != "tls_error" {
		t.Fatalf("invalid certificate accepted %+v", r)
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	runner.transport.TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	runner.transport.TLSClientConfig.RootCAs = roots
	if r := runner.Check(context.Background(), task).Result; r.Status != "up" {
		t.Fatalf("trusted HTTPS failed %+v", r)
	}
}
func TestICMPPermissionUnavailableIsUnsupportedWithoutInventedLoss(t *testing.T) {
	runner := NewNetworkRunner()
	defer runner.Close()
	runner.resolve = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
	}
	runner.listen = func(string, string) (packetConnection, error) { return nil, os.ErrPermission }
	out := runner.Check(context.Background(), testTask("icmp", "localhost"))
	r := out.Result
	if r.Status != "unsupported" || out.Capability != "permission_denied" || r.PacketLossPct != nil || r.PacketsSent != nil || r.PacketsReceived != nil || *r.ErrorCode != "permission_denied" {
		t.Fatalf("permission misrepresented %+v", out)
	}
}

type fakePacket struct {
	mu          sync.Mutex
	packets     [][]byte
	peers       []net.Addr
	closed      chan struct{}
	once        sync.Once
	failOnWrite int
	writes      int
}

func (f *fakePacket) Close() error                { f.once.Do(func() { close(f.closed) }); return nil }
func (f *fakePacket) SetDeadline(time.Time) error { return nil }
func (f *fakePacket) WriteTo(b []byte, _ net.Addr) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	if f.failOnWrite == f.writes {
		return 0, errors.New("safe socket failure")
	}
	msg, _ := icmp.ParseMessage(1, b)
	e := msg.Body.(*icmp.Echo)
	add := func(id, seq int, data []byte, source string) {
		reply, _ := (&icmp.Message{Type: ipv4.ICMPTypeEchoReply, Body: &icmp.Echo{ID: id, Seq: seq, Data: data}}).Marshal(nil)
		f.packets = append(f.packets, reply)
		f.peers = append(f.peers, &net.IPAddr{IP: net.ParseIP(source)})
	}
	add(e.ID, e.Seq, e.Data, "192.0.2.2")
	add(e.ID+1, e.Seq, e.Data, "127.0.0.1")
	add(e.ID, e.Seq+1, e.Data, "127.0.0.1")
	add(e.ID, e.Seq, []byte("unrelated"), "127.0.0.1")
	add(e.ID, e.Seq, e.Data, "127.0.0.1")
	return len(b), nil
}
func (f *fakePacket) ReadFrom(b []byte) (int, net.Addr, error) {
	f.mu.Lock()
	if len(f.packets) > 0 {
		packet, peer := f.packets[0], f.peers[0]
		f.packets = f.packets[1:]
		f.peers = f.peers[1:]
		f.mu.Unlock()
		return copy(b, packet), peer, nil
	}
	f.mu.Unlock()
	<-f.closed
	return 0, nil, net.ErrClosed
}
func TestICMPMatchesTargetIDSequenceAndNonce(t *testing.T) {
	runner := NewNetworkRunner()
	defer runner.Close()
	runner.resolve = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
	}
	conn := &fakePacket{closed: make(chan struct{})}
	runner.listen = func(string, string) (packetConnection, error) { return conn, nil }
	task := testTask("icmp", "localhost")
	task.PacketCount = 3
	r := runner.Check(context.Background(), task).Result
	if r.Status != "up" || *r.PacketsSent != 3 || *r.PacketsReceived != 3 || *r.PacketLossPct != 0 || r.LatencyMS == nil {
		t.Fatalf("bad ICMP correlation %+v", r)
	}
}
func TestRealICMPLoopback(t *testing.T) {
	if os.Getenv("XBOARD_PROBE_ICMP_INTEGRATION") != "1" {
		t.Skip("set XBOARD_PROBE_ICMP_INTEGRATION=1 for privileged loopback integration")
	}
	r := NewNetworkRunner()
	defer r.Close()
	task := testTask("icmp", "127.0.0.1")
	task.TimeoutMS = 1000
	task.PacketCount = 3
	out := r.Check(context.Background(), task)
	if out.Result.Status != "up" || out.Result.PacketsReceived == nil || *out.Result.PacketsReceived != 3 || *out.Result.PacketLossPct != 0 {
		t.Fatalf("real loopback failed %+v", out)
	}
}
func TestDNSFailuresAndInvalidTargetsUseSafeErrors(t *testing.T) {
	r := NewNetworkRunner()
	defer r.Close()
	r.resolve = func(context.Context, string) ([]net.IPAddr, error) {
		return nil, &net.DNSError{Err: "secret raw failure", Name: "secret", IsNotFound: true}
	}
	if result := r.Check(context.Background(), testTask("icmp", "localhost")).Result; *result.ErrorCode != "dns_error" || strings.Contains(*result.ErrorCode, "secret") {
		t.Fatal("unsafe DNS error")
	}
	if result := r.Check(context.Background(), testTask("http", "http://user:secret@localhost/")).Result; *result.ErrorCode != "invalid_target" {
		t.Fatal("invalid target reached transport")
	}
	if networkCode(errors.New("secret")) != "network_error" {
		t.Fatal("unsafe generic error")
	}
}

func TestICMPSocketFailureAfterReplyIsStillAnError(t *testing.T) {
	r := NewNetworkRunner()
	defer r.Close()
	r.resolve = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
	}
	r.listen = func(string, string) (packetConnection, error) {
		return &fakePacket{closed: make(chan struct{}), failOnWrite: 2}, nil
	}
	task := testTask("icmp", "localhost")
	task.PacketCount = 3
	result := r.Check(context.Background(), task).Result
	if result.Status != "error" || result.ErrorCode == nil || *result.ErrorCode != "network_error" || *result.PacketsSent != 1 || *result.PacketsReceived != 1 {
		t.Fatalf("socket failure masked by earlier reply: %+v", result)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestTCPAndHTTPPermissionFailuresAreUnsupportedWithoutMetrics(t *testing.T) {
	for _, kind := range []string{"tcp", "http"} {
		t.Run(kind, func(t *testing.T) {
			r := NewNetworkRunner()
			defer r.Close()
			r.dial = func(context.Context, string, string) (net.Conn, error) { return nil, os.ErrPermission }
			r.client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, os.ErrPermission })
			target := "localhost"
			if kind == "http" {
				target = "http://localhost"
			}
			out := r.Check(context.Background(), testTask(kind, target))
			result := out.Result
			if result.Status != "unsupported" || out.Capability != "permission_denied" || result.LatencyMS != nil || result.HTTPStatus != nil || result.PacketLossPct != nil || result.PacketsSent != nil || result.PacketsReceived != nil {
				t.Fatalf("permission failure was reported as reachability: %+v", out)
			}
		})
	}
}
func TestICMPSendFailureBeforeFirstPacketLeavesAllStatsNull(t *testing.T) {
	r := NewNetworkRunner()
	defer r.Close()
	r.resolve = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
	}
	r.listen = func(string, string) (packetConnection, error) {
		return &fakePacket{closed: make(chan struct{}), failOnWrite: 1}, nil
	}
	result := r.Check(context.Background(), testTask("icmp", "localhost")).Result
	if result.Status != "error" || result.PacketLossPct != nil || result.PacketsSent != nil || result.PacketsReceived != nil {
		t.Fatalf("no sent packet must leave ICMP stats unavailable: %+v", result)
	}
}
