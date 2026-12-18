package monitor

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"ServiceStatus/pkg/common"
	"ServiceStatus/pkg/config"
)

type Monitor struct {
	cfg         *config.Config
	store       *common.Store
	lookupIP    func(context.Context, string, string) ([]net.IP, error)
	dialContext func(context.Context, string, string) (net.Conn, error)
}

func NewMonitor(cfg *config.Config, store *common.Store) *Monitor {
	return &Monitor{cfg: cfg, store: store, lookupIP: net.DefaultResolver.LookupIP, dialContext: (&net.Dialer{}).DialContext}
}

func (m *Monitor) Start(ctx context.Context) {
	go m.pingWorker(ctx, m.cfg.CU, "CU", m.cfg.ProbePort)
	go m.pingWorker(ctx, m.cfg.CT, "CT", m.cfg.ProbePort)
	go m.pingWorker(ctx, m.cfg.CM, "CM", m.cfg.ProbePort)
}

func (m *Monitor) preferredFamily() string {
	switch strings.ToLower(m.cfg.ProbeProtocolPrefer) {
	case "ip4", "ipv4":
		return "ip4"
	case "ip6", "ipv6":
		return "ip6"
	default:
		return "ip"
	}
}

// A refused connection still proves the carrier endpoint answered. On
// Windows the native socket error is WSAECONNREFUSED (10061).
func (m *Monitor) ping(ctx context.Context, host, port string) int {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if net.ParseIP(host) == nil && !strings.Contains(host, ":") {
		if ips, err := m.lookupIP(ctx, m.preferredFamily(), host); err == nil && len(ips) > 0 {
			host = ips[0].String()
		}
	}
	if ctx.Err() != nil {
		return -1
	}
	start := time.Now()
	conn, err := m.dialContext(ctx, "tcp", net.JoinHostPort(host, port))
	delay := int(time.Since(start).Milliseconds())
	if conn != nil {
		conn.Close()
	}
	if err == nil || errors.Is(err, syscall.ECONNREFUSED) || (runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(10061))) {
		return delay
	}
	return -1
}

func (m *Monitor) pingWorker(ctx context.Context, host, mark string, port int) {
	interval, err := config.IntervalDuration(m.cfg.Interval)
	if err != nil {
		interval = time.Second
	}
	var history [100]bool
	pos, count, lost := 0, 0, 0
	for ctx.Err() == nil {
		delay := m.ping(ctx, host, strconv.Itoa(port))
		if ctx.Err() != nil {
			return
		}
		if history[pos] {
			lost--
		}
		history[pos] = delay < 0
		if history[pos] {
			lost++
		}
		pos = (pos + 1) % len(history)
		count = min(count+1, len(history))
		ready := count >= min(31, len(history))
		loss := float64(lost) * 100 / float64(count)
		m.store.Update(func(s *common.Store) {
			if ctx.Err() != nil {
				return
			}
			switch mark {
			case "CU":
				s.TimeCU, s.PingCU, s.PingCUReady = delay, loss, ready
			case "CT":
				s.TimeCT, s.PingCT, s.PingCTReady = delay, loss, ready
			case "CM":
				s.TimeCM, s.PingCM, s.PingCMReady = delay, loss, ready
			}
		})
		if !waitInterval(ctx, interval) {
			return
		}
	}
}

func waitInterval(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// StartNetworkCheck runs for one authenticated session and address family.
func (m *Monitor) StartNetworkCheck(ctx context.Context, version int) {
	if version != 4 && version != 6 {
		return
	}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		online := m.checkNetwork(ctx, version)
		if ctx.Err() != nil {
			return
		}
		m.store.Update(func(s *common.Store) {
			if ctx.Err() != nil {
				return
			}
			if version == 4 {
				s.Online4, s.Online4Ready = online, true
			} else {
				s.Online6, s.Online6Ready = online, true
			}
		})
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Monitor) CheckNetwork(version int) bool {
	return m.checkNetwork(context.Background(), version)
}

func (m *Monitor) checkNetwork(ctx context.Context, version int) bool {
	if version != 4 && version != 6 {
		return false
	}
	family := strconv.Itoa(version)
	ips, err := m.resolve(ctx, "ip"+family, "ipv"+family+".google.com", 2*time.Second)
	if err != nil {
		return false
	}
	for _, ip := range ips {
		if ctx.Err() != nil {
			return false
		}
		if m.connect(ctx, "tcp"+family, net.JoinHostPort(ip.String(), "80"), 2*time.Second) >= 0 {
			return true
		}
	}
	return false
}

func (m *Monitor) resolve(ctx context.Context, network, host string, timeout time.Duration) ([]net.IP, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return m.lookupIP(ctx, network, host)
}

// Measure TCP establishment alone, excluding DNS, unsuccessful candidates,
// TLS and application responses. Each address gets its own timeout.
func (m *Monitor) connect(ctx context.Context, network, address string, timeout time.Duration) int {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	conn, err := m.dialContext(ctx, network, address)
	elapsed := time.Since(start)
	if err != nil {
		return -1
	}
	conn.Close()
	return int(elapsed.Milliseconds())
}

func monitorTarget(kind, target string) (host, port string, ok bool) {
	switch kind {
	case "tcp":
		if len(target) >= 6 && strings.EqualFold(target[:6], "tcp://") {
			target = strings.TrimRight(target[6:], "/")
		}
		i := strings.LastIndexByte(target, ':')
		if i < 1 {
			return "", "", false
		}
		host, port = target[:i], strings.TrimSpace(target[i+1:])
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		}
	case "http", "https":
		// Only a leading scheme introduces an authority. A URL embedded in
		// the path, query or fragment must not hide a scheme-less host.
		prefix, _, hasScheme := strings.Cut(target, "://")
		if !strings.HasPrefix(target, "//") && (!hasScheme || strings.ContainsAny(prefix, "/?#")) {
			target = "//" + target
		}
		// Probes only use host:port. Invalid escapes in ignored URL parts
		// must not reject an otherwise reachable target.
		authorityStart := strings.Index(target, "//") + 2
		if end := strings.IndexAny(target[authorityStart:], "/?#"); end >= 0 {
			target = target[:authorityStart+end]
		}
		if at := strings.LastIndexByte(target[authorityStart:], '@'); at >= 0 {
			target = target[:authorityStart] + target[authorityStart+at+1:]
		}
		u, err := url.Parse(target)
		if err != nil {
			return "", "", false
		}
		host, port = u.Hostname(), u.Port()
		if port == "" {
			port = "80"
			if kind == "https" {
				port = "443"
			}
		}
	default:
		return "", "", false
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 || host == "" {
		return "", "", false
	}
	return host, strconv.Itoa(number), true
}

func (m *Monitor) monitorLatency(ctx context.Context, kind, target string) int {
	host, port, ok := monitorTarget(kind, target)
	if !ok || ctx.Err() != nil {
		return -1
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return m.connect(ctx, "tcp", net.JoinHostPort(ip.String(), port), time.Second)
	}
	ips, err := m.resolve(ctx, "ip", host, time.Second)
	if err != nil {
		return -1
	}
	prefer := m.preferredFamily()
	if prefer != "ip" {
		want4 := prefer == "ip4"
		sort.SliceStable(ips, func(i, j int) bool { return (ips[i].To4() != nil) == want4 && (ips[j].To4() != nil) != want4 })
	}
	for _, ip := range ips {
		if ctx.Err() != nil {
			return -1
		}
		if delay := m.connect(ctx, "tcp", net.JoinHostPort(ip.String(), port), time.Second); delay >= 0 {
			return delay
		}
	}
	return -1
}

func (m *Monitor) StartCustomMonitor(ctx context.Context, name string, ms *common.MonitorServer) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if ms.Stop != nil {
		go func() {
			select {
			case <-ctx.Done():
			case <-ms.Stop:
				cancel()
			}
		}()
	}
	interval := time.Second
	if ms.Interval > 0 && int64(ms.Interval) <= int64((1<<63-1)/time.Second) {
		interval = time.Duration(ms.Interval) * time.Second
	}
	// Check the registration under the store lock both before probing and
	// before publishing: a reconnect can reuse the same display name.
	active := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-ms.Stop:
			return false
		default:
			return m.store.MonitorServers[name] == ms
		}
	}
	for {
		m.store.RLock()
		current := active()
		m.store.RUnlock()
		if !current {
			return
		}
		latency := m.monitorLatency(ctx, ms.Type, ms.Host)
		m.store.Update(func(s *common.Store) {
			current = active()
			if !current {
				return
			}
			switch {
			case latency < 0:
				ms.Result = "failed"
			case latency == 0:
				ms.Result = "0ms"
			default:
				ms.Result = strconv.Itoa(latency)
			}
		})
		if !current || !waitInterval(ctx, interval) {
			return
		}
	}
}

func (m *Monitor) GetCustomMonitorData() string {
	m.store.RLock()
	defer m.store.RUnlock()
	names := make([]string, 0, len(m.store.MonitorServers))
	for name := range m.store.MonitorServers {
		names = append(names, name)
	}
	sort.Strings(names)
	for i, name := range names {
		result := m.store.MonitorServers[name].Result
		if result == "" {
			result = "pending"
		}
		names[i] = name + "=" + result
	}
	return strings.Join(names, ";")
}
