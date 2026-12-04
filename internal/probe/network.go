package probe

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

type Outcome struct {
	Result     Result
	Capability string
}
type packetConnection interface {
	ReadFrom([]byte) (int, net.Addr, error)
	WriteTo([]byte, net.Addr) (int, error)
	SetDeadline(time.Time) error
	Close() error
}

// NetworkRunner never shares the panel's authenticated transport. Probe HTTP
// has no proxy, cookies, credentials, redirects, response body or custom headers.
type NetworkRunner struct {
	transport *http.Transport
	client    *http.Client
	resolve   func(context.Context, string) ([]net.IPAddr, error)
	dial      func(context.Context, string, string) (net.Conn, error)
	listen    func(string, string) (packetConnection, error)
	now       func() time.Time
	once      sync.Once
}

func NewNetworkRunner() *NetworkRunner {
	r := &NetworkRunner{now: time.Now, resolve: net.DefaultResolver.LookupIPAddr}
	r.listen = func(network, address string) (packetConnection, error) { return icmp.ListenPacket(network, address) }
	r.init()
	return r
}
func (r *NetworkRunner) init() {
	r.once.Do(func() {
		if r.dial == nil {
			r.dial = (&net.Dialer{}).DialContext
		}
		if r.now == nil {
			r.now = time.Now
		}
		if r.resolve == nil {
			r.resolve = net.DefaultResolver.LookupIPAddr
		}
		if r.listen == nil {
			r.listen = func(n, a string) (packetConnection, error) { return icmp.ListenPacket(n, a) }
		}
		r.transport = &http.Transport{Proxy: nil, DialContext: (&net.Dialer{}).DialContext, DisableKeepAlives: true, DisableCompression: true, TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: 10 * time.Second, MaxResponseHeaderBytes: 32 * 1024}
		r.client = &http.Client{Transport: r.transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	})
}
func (r *NetworkRunner) Close() { r.init(); r.transport.CloseIdleConnections() }
func (r *NetworkRunner) Check(parent context.Context, t Task) Outcome {
	r.init()
	id, err := newID()
	out := Outcome{Result: Result{ResultID: id, TaskID: t.ID, CheckedAt: r.now().Unix(), Status: "error"}, Capability: "supported"}
	if err != nil {
		out.Result.ErrorCode = ptr("collection_error")
		return out
	}
	if t.Validate() != nil {
		out.Result.ErrorCode = ptr("invalid_target")
		return out
	}
	ctx, cancel := context.WithTimeout(parent, min(time.Duration(t.TimeoutMS)*time.Millisecond, 10*time.Second))
	defer cancel()
	switch t.Type {
	case "tcp":
		start := r.now()
		conn, e := r.dial(ctx, "tcp", net.JoinHostPort(t.Target, strconv.Itoa(*t.Port)))
		if e != nil {
			out.Result.Status = "down"
			out.Result.ErrorCode = ptr(networkCode(e))
		} else {
			conn.Close()
			out.Result.Status = "up"
			out.Result.LatencyMS = ptr(min(60000., r.now().Sub(start).Seconds()*1000))
		}
	case "http":
		req, e := http.NewRequestWithContext(ctx, http.MethodGet, t.Target, nil)
		if e != nil {
			out.Result.ErrorCode = ptr("invalid_target")
			return out
		}
		start := r.now()
		resp, e := r.client.Do(req)
		if e != nil {
			out.Result.Status = "down"
			out.Result.ErrorCode = ptr(networkCode(e))
		} else {
			resp.Body.Close()
			out.Result.HTTPStatus = ptr(resp.StatusCode)
			out.Result.LatencyMS = ptr(min(60000., r.now().Sub(start).Seconds()*1000))
			if resp.StatusCode == *t.ExpectedStatus {
				out.Result.Status = "up"
			} else {
				out.Result.Status = "down"
				out.Result.ErrorCode = ptr("http_status")
			}
		}
	case "icmp":
		return normalizeOutcome(r.checkICMP(ctx, t, out))
	}
	return normalizeOutcome(out)
}
func normalizeOutcome(out Outcome) Outcome {
	if out.Result.ErrorCode != nil && (*out.Result.ErrorCode == "permission_denied" || *out.Result.ErrorCode == "unsupported") {
		out.Result.Status = "unsupported"
		out.Capability = *out.Result.ErrorCode
		out.Result.LatencyMS = nil
		out.Result.PacketLossPct = nil
		out.Result.PacketsSent = nil
		out.Result.PacketsReceived = nil
		out.Result.HTTPStatus = nil
	}
	return out
}
func networkCode(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, os.ErrPermission):
		return "permission_denied"
	case errors.Is(err, syscall.EPROTONOSUPPORT) || errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EOPNOTSUPP):
		return "unsupported"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection_refused"
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		if dns.IsTimeout {
			return "timeout"
		}
		return "dns_error"
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return "timeout"
	}
	var cert *tls.CertificateVerificationError
	if errors.As(err, &cert) {
		return "tls_error"
	}
	return "network_error"
}
func (r *NetworkRunner) checkICMP(ctx context.Context, t Task, out Outcome) Outcome {
	addresses, err := r.resolve(ctx, t.Target)
	if err != nil || len(addresses) == 0 {
		out.Result.Status = "down"
		out.Result.ErrorCode = ptr("dns_error")
		if err != nil {
			out.Result.ErrorCode = ptr(networkCode(err))
		}
		return out
	}
	target := addresses[0]
	protocol := 1
	network, address := "ip4:icmp", "0.0.0.0"
	var request, reply icmp.Type = ipv4.ICMPTypeEcho, ipv4.ICMPTypeEchoReply
	if target.IP.To4() == nil {
		protocol = 58
		network, address = "ip6:ipv6-icmp", "::"
		request, reply = ipv6.ICMPTypeEchoRequest, ipv6.ICMPTypeEchoReply
	}
	conn, err := r.listen(network, address)
	if err != nil {
		out.Result.Status = "unsupported"
		out.Capability = capability(err)
		if out.Capability == "error" {
			out.Result.Status = "error"
			out.Result.ErrorCode = ptr("network_error")
		} else {
			out.Result.ErrorCode = ptr(out.Capability)
		}
		return out
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	// Each task has its own socket, random ID and nonce. Replies must match all
	// of source address, echo type, ID, sequence and nonce before being counted.
	idBytes := []byte(out.Result.ResultID)
	id := int(idBytes[0])<<8 | int(idBytes[1])
	nonce := []byte(out.Result.ResultID)
	sent, received := 0, 0
	var latency float64
	buffer := make([]byte, 1500)
	for seq := 1; seq <= t.PacketCount; seq++ {
		if ctx.Err() != nil {
			break
		}
		deadline, _ := ctx.Deadline()
		packetDeadline := r.now().Add(time.Until(deadline) / time.Duration(t.PacketCount-seq+1))
		if err := conn.SetDeadline(packetDeadline); err != nil {
			out.Result.ErrorCode = ptr("network_error")
			break
		}
		message := icmp.Message{Type: request, Code: 0, Body: &icmp.Echo{ID: id, Seq: seq, Data: nonce}}
		payload, e := message.Marshal(nil)
		if e != nil {
			out.Result.ErrorCode = ptr("network_error")
			break
		}
		start := r.now()
		if _, e = conn.WriteTo(payload, &net.IPAddr{IP: target.IP, Zone: target.Zone}); e != nil {
			if errors.Is(e, os.ErrPermission) {
				out.Capability = "permission_denied"
				out.Result.Status = "unsupported"
				out.Result.ErrorCode = ptr("permission_denied")
				return out
			}
			out.Result.ErrorCode = ptr(networkCode(e))
			break
		}
		sent++
		for {
			n, peer, e := conn.ReadFrom(buffer)
			if e != nil {
				if errors.Is(e, os.ErrPermission) {
					out.Capability = "permission_denied"
					out.Result.Status = "unsupported"
					out.Result.ErrorCode = ptr("permission_denied")
					return out
				}
				var timeout net.Error
				if ctx.Err() == nil && !(errors.As(e, &timeout) && timeout.Timeout()) {
					out.Result.Status = "error"
					out.Result.ErrorCode = ptr("read_error")
					return out
				}
				break
			}
			msg, e := icmp.ParseMessage(protocol, buffer[:n])
			if e != nil || msg.Type != reply || msg.Code != 0 {
				continue
			}
			echo, ok := msg.Body.(*icmp.Echo)
			if !ok || echo.ID != id || echo.Seq != seq || !bytes.Equal(echo.Data, nonce) || !samePeer(peer, target.IP) {
				continue
			}
			received++
			latency += r.now().Sub(start).Seconds() * 1000
			break
		}
	}
	if sent > 0 {
		out.Result.PacketsSent = ptr(sent)
		out.Result.PacketsReceived = ptr(received)
		out.Result.PacketLossPct = ptr(float64(sent-received) / float64(sent) * 100)
	}
	if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
		out.Result.Status = "error"
		out.Result.ErrorCode = ptr("cancelled")
	} else if out.Result.ErrorCode != nil {
		out.Result.Status = "error"
	} else if received > 0 {
		out.Result.Status = "up"
		out.Result.LatencyMS = ptr(min(60000., latency/float64(received)))
	} else {
		out.Result.Status = "down"
		if out.Result.ErrorCode == nil {
			out.Result.ErrorCode = ptr("timeout")
		}
	}
	return out
}
func samePeer(peer net.Addr, target net.IP) bool {
	switch a := peer.(type) {
	case *net.IPAddr:
		return a.IP.Equal(target)
	case *net.UDPAddr:
		return a.IP.Equal(target)
	}
	return false
}
