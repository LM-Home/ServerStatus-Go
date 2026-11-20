package monitor

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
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
	return &Monitor{
		cfg:         cfg,
		store:       store,
		lookupIP:    net.DefaultResolver.LookupIP,
		dialContext: (&net.Dialer{}).DialContext,
	}
}

// msRoundUp 将耗时舍入到毫秒，并保证成功探测至少为 1ms，
// 避免 <1ms 的快速连接(如命中本机加速/代理)被 int 截断显示为 0ms。
func msRoundUp(d time.Duration) int {
	ms := d.Round(time.Millisecond).Milliseconds()
	if ms < 1 {
		ms = 1
	}
	return int(ms)
}

func (m *Monitor) Start(ctx context.Context) {
	go m.pingWorker(ctx, m.cfg.CU, "CU", m.cfg.ProbePort)
	go m.pingWorker(ctx, m.cfg.CT, "CT", m.cfg.ProbePort)
	go m.pingWorker(ctx, m.cfg.CM, "CM", m.cfg.ProbePort)
	go m.networkCheckWorker(ctx)
}

func (m *Monitor) networkCheckWorker(ctx context.Context) {
	ticker := time.NewTicker(150 * time.Second)
	defer ticker.Stop()

	check := func() {
		if ctx.Err() != nil {
			return
		}
		o4 := m.checkNetwork(ctx, 4)
		if ctx.Err() != nil {
			return
		}
		o6 := m.checkNetwork(ctx, 6)
		if ctx.Err() != nil {
			return
		}
		m.store.Update(func(s *common.Store) {
			if ctx.Err() != nil {
				return
			}
			s.Online4 = o4
			s.Online6 = o6
		})
	}

	check() // Initial check
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check()
		}
	}
}

func (m *Monitor) pingWorker(ctx context.Context, host, mark string, port int) {
	const historyLen = 64
	history := make([]int, 0, historyLen)
	lostCount := 0
	interval, err := config.IntervalDuration(m.cfg.Interval)
	if err != nil {
		interval = time.Second
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		attemptCtx, cancel := context.WithTimeout(ctx, time.Second)
		ip, err := m.resolveIP(attemptCtx, host)
		if ctx.Err() != nil {
			cancel()
			return
		}
		if err != nil {
			slog.Error("Ping resolve failed", "mark", mark, "host", host, "err", err)
			ip = host
		}

		if len(history) >= historyLen {
			if history[0] == 0 {
				lostCount--
			}
			history = history[1:]
		}

		start := time.Now()
		conn, err := m.dialContext(attemptCtx, "tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
		cancel()
		if ctx.Err() != nil {
			if conn != nil {
				conn.Close()
			}
			return
		}
		if err != nil {
			lostCount++
			history = append(history, 0)
			m.store.Update(func(s *common.Store) {
				if ctx.Err() != nil {
					return
				}
				if mark == "CU" {
					s.TimeCU = 0
				}
				if mark == "CM" {
					s.TimeCM = 0
				}
				if mark == "CT" {
					s.TimeCT = 0
				}
			})
		} else {
			conn.Close()
			delay := msRoundUp(time.Since(start))
			history = append(history, 1)
			m.store.Update(func(s *common.Store) {
				if ctx.Err() != nil {
					return
				}
				if mark == "CU" {
					s.TimeCU = delay
				}
				if mark == "CM" {
					s.TimeCM = delay
				}
				if mark == "CT" {
					s.TimeCT = delay
				}
			})
		}

		if len(history) > historyLen/2 {
			rate := float64(lostCount) / float64(len(history)) * 100
			m.store.Update(func(s *common.Store) {
				if ctx.Err() != nil {
					return
				}
				if mark == "CU" {
					s.PingCU = rate
				}
				if mark == "CM" {
					s.PingCM = rate
				}
				if mark == "CT" {
					s.PingCT = rate
				}
			})
		}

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

func (m *Monitor) resolveIP(ctx context.Context, host string) (string, error) {
	if net.ParseIP(host) != nil || strings.Contains(host, ":") {
		return host, nil
	}
	prefer := strings.ToLower(m.cfg.ProbeProtocolPrefer)
	ips, err := m.lookupIP(ctx, prefer, host)
	if err != nil {
		return "", err
	}
	if len(ips) == 0 {
		return "", fmt.Errorf("no IP addresses for %q", host)
	}
	return ips[0].String(), nil
}

func (m *Monitor) StartCustomMonitor(ctx context.Context, name string, ms *common.MonitorServer) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-ctx.Done():
		case <-ms.Stop:
			cancel()
		}
	}()

	const historyLen = 64
	history := make([]int, 0, historyLen)
	lostCount := 0
	// Server intervals are whole seconds. Guard the conversion as well as zero.
	userInterval := time.Second
	if ms.Interval > 0 && int64(ms.Interval) <= int64((1<<63-1)/time.Second) {
		userInterval = time.Duration(ms.Interval) * time.Second
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ms.Stop:
			return
		default:
		}

		if len(history) >= historyLen {
			if history[0] == 0 {
				lostCount--
			}
			history = history[1:]
		}

		success, dns, conn, down := m.monitorCheck(ctx, ms.Type, ms.Host)
		if success {
			history = append(history, 1)
		} else {
			lostCount++
			history = append(history, 0)
		}

		// Publish metrics under the same Store lock used by status readers.
		// Probes above can block on the network and must stay outside this lock.
		m.store.Update(func(_ *common.Store) {
			if success {
				ms.DnsTime = dns
				ms.ConnectTime = conn
				ms.DownloadTime = down
			} else {
				ms.DnsTime = 0
				ms.ConnectTime = 0
				ms.DownloadTime = 0
			}
			if len(history) > 5 {
				ms.OnlineRate = 1 - float64(lostCount)/float64(len(history))
			}
		})

		if !waitInterval(ctx, userInterval) {
			return
		}
	}
}

func (m *Monitor) monitorCheck(ctx context.Context, protocol, host string) (bool, int, int, int) {
	switch protocol {
	case "http", "https":
		return m.monitorHTTP(ctx, protocol, host)
	case "tcp":
		return m.monitorTCP(ctx, host)
	default:
		return false, 0, 0, 0
	}
}

func (m *Monitor) monitorHTTP(ctx context.Context, protocol, host string) (bool, int, int, int) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	target, err := url.Parse(host)
	if err != nil || target.Scheme != protocol || target.Hostname() == "" {
		return false, 0, 0, 0
	}
	start := time.Now()
	if _, err := m.resolveIP(ctx, target.Hostname()); err != nil {
		return false, 0, 0, 0
	}
	dnsTime := msRoundUp(time.Since(start))

	transport := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		DialContext: func(dialCtx context.Context, network, address string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			// Leave literals (including scoped IPv6) alone. Keep hostnames so
			// the dialer can try all matching addresses, including redirects.
			if net.ParseIP(host) == nil && !strings.Contains(host, ":") {
				switch strings.ToLower(m.cfg.ProbeProtocolPrefer) {
				case "ip4":
					network = "tcp4"
				case "ip6":
					network = "tcp6"
				}
			}
			return m.dialContext(dialCtx, network, address)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Timeout: 5 * time.Second, Transport: transport}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return false, dnsTime, 0, 0
	}

	start = time.Now()
	resp, err := client.Do(request)
	if err != nil {
		return false, dnsTime, 0, 0
	}
	defer resp.Body.Close()
	roundTrip := msRoundUp(time.Since(start))

	code := resp.StatusCode
	if code >= 200 && code < 400 || code == 401 {
		return true, dnsTime, roundTrip, roundTrip
	}
	return false, dnsTime, roundTrip, 0
}

func parseTCPHostPort(target string) (host, port string, err error) {
	host, port, err = net.SplitHostPort(target)
	if err != nil {
		return "", "", err
	}
	if host == "" || port == "" {
		return "", "", fmt.Errorf("TCP target requires a host and port")
	}
	for _, digit := range port {
		if digit < '0' || digit > '9' {
			return "", "", fmt.Errorf("TCP port must be numeric")
		}
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return "", "", fmt.Errorf("TCP port must be between 1 and 65535")
	}
	return host, port, nil
}

func (m *Monitor) monitorTCP(ctx context.Context, target string) (bool, int, int, int) {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	host, port, err := parseTCPHostPort(target)
	if err != nil {
		return false, 0, 0, 0
	}

	start := time.Now()
	ip, err := m.resolveIP(ctx, host)
	if err != nil {
		return false, 0, 0, 0
	}
	dnsTime := msRoundUp(time.Since(start))

	start = time.Now()
	dialer := net.Dialer{Timeout: 6 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(ip, port))
	if err != nil {
		return false, dnsTime, 0, 0
	}
	defer conn.Close()
	stopClose := context.AfterFunc(ctx, func() { conn.Close() })
	defer stopClose()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return false, dnsTime, 0, 0
	}
	connectTime := msRoundUp(time.Since(start))

	start = time.Now()
	if _, err := conn.Write([]byte("GET / HTTP/1.2\r\n\r\n")); err != nil {
		return false, dnsTime, connectTime, 0
	}
	buf := make([]byte, 1024)
	if n, err := conn.Read(buf); err != nil || n == 0 {
		return false, dnsTime, connectTime, 0
	}
	return true, dnsTime, connectTime, msRoundUp(time.Since(start))
}

func (m *Monitor) CheckNetwork(version int) bool {
	return m.checkNetwork(context.Background(), version)
}

func (m *Monitor) checkNetwork(ctx context.Context, version int) bool {
	// 直接使用 IP 字面量（阿里 DNS 任播地址 223.5.5.5 / 2400:3200::1）
	// 作为探测目标，绕开域名解析不一致的问题（如 captive.apple.com 的
	// AAAA 记录按地区/CDN 边缘时有时无，导致 v6 探测不可靠）。
	host := "223.5.5.5"
	network := "tcp4"
	if version == 6 {
		host = "2400:3200::1"
		network = "tcp6"
	}
	// 强制指定 IP 协议栈（tcp4/tcp6）探测，避免仅单栈可达的机器被误判。
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := m.dialContext(ctx, network, net.JoinHostPort(host, "80"))
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

func (m *Monitor) GetCustomMonitorData() string {
	m.store.RLock()
	defer m.store.RUnlock()

	type MonItem struct {
		Name string  `json:"name"`
		Dns  int     `json:"dns"`
		Conn int     `json:"conn"`
		Down int     `json:"down"`
		Rate float64 `json:"rate"`
	}

	var items []MonItem
	for name, ms := range m.store.MonitorServers {
		items = append(items, MonItem{
			Name: name,
			Dns:  ms.DnsTime,
			Conn: ms.ConnectTime,
			Down: ms.DownloadTime,
			Rate: ms.OnlineRate * 100,
		})
	}

	if len(items) == 0 {
		return ""
	}

	// 上游服务端前端(web/js/app.js parseCustom)只解析 name=ms;name=ms 格式，
	// 与 Python 客户端 array['custom'] = ';'.join(f"{k}={v}") 保持一致。
	// 使用连接往返耗时(ConnectTime)作为探测延迟；未成功探测时为 0。
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })

	parts := make([]string, 0, len(items))
	for _, it := range items {
		latency := it.Conn
		if latency < 0 {
			latency = 0
		}
		parts = append(parts, fmt.Sprintf("%s=%d", it.Name, latency))
	}
	return strings.Join(parts, ";")
}
