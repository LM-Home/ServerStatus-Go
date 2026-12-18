package sender

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"strings"
	"time"

	"ServiceStatus/pkg/common"
	"ServiceStatus/pkg/config"
	"ServiceStatus/pkg/monitor"
	jsoniter "github.com/json-iterator/go"
)

var json = jsoniter.ConfigCompatibleWithStandardLibrary

type Sender struct {
	cfg       *config.Config
	store     *common.Store
	monitor   *monitor.Monitor
	started   time.Time
	sendCount int
}

const (
	firstFastSendCount = 60
	sendSlowFactor     = 5
	heartbeatInterval  = 5 * time.Second
	sampleGrace        = 20 * time.Second
	metadataIdle       = 100 * time.Millisecond
	maxMetadataBytes   = 1 << 20
	connectionTimeout  = 30 * time.Second
)

// nextInterval 返回下一次上报间隔：前60次使用 -interval，之后使用 -interval 的 5 倍。
func (s *Sender) nextInterval() time.Duration {
	interval, err := config.IntervalDuration(s.cfg.Interval)
	if err != nil {
		return 0
	}
	if s.sendCount >= firstFastSendCount {
		interval *= sendSlowFactor
	}
	return interval
}

func NewSender(cfg *config.Config, store *common.Store, mon *monitor.Monitor) *Sender {
	return &Sender{
		cfg:     cfg,
		store:   store,
		monitor: mon,
		started: time.Now(),
	}
}

func (s *Sender) Start(ctx context.Context) {
	interval, err := config.IntervalDuration(s.cfg.Interval)
	if err != nil {
		slog.Error("Invalid collection interval", "err", err)
		return
	}
	for ctx.Err() == nil {
		// Don't reconnect a stalled sampler and falsely mark this node online.
		if _, stalled := s.sampleState(interval); !stalled {
			s.connect(ctx)
		}
		retry := time.NewTimer(3 * time.Second)
		select {
		case <-ctx.Done():
			retry.Stop()
			return
		case <-retry.C:
		}
	}
}

func (s *Sender) sampleState(interval time.Duration) (ready, stalled bool) {
	s.store.RLock()
	last := s.store.LastCollected
	s.store.RUnlock()
	ready = !last.IsZero()
	if !ready {
		// Reconnecting must not restart the wait for the first sample.
		last = s.started
	}
	return ready, time.Since(last) > interval+sampleGrace
}

func (s *Sender) connect(ctx context.Context) {
	addr := net.JoinHostPort(s.cfg.Server, fmt.Sprintf("%d", s.cfg.Port))
	slog.Info("Connecting to server", "addr", addr)

	dialer := net.Dialer{Timeout: connectionTimeout, KeepAlive: 30 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		slog.Error("Connect failed", "err", err)
		return
	}
	defer conn.Close()
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopClose := context.AfterFunc(childCtx, func() { conn.Close() })
	defer stopClose()

	reader := bufio.NewReader(conn)
	conn.SetDeadline(time.Now().Add(connectionTimeout))
	if !s.handleAuth(conn, reader) {
		return
	}
	if err := s.handleMonitorConfig(childCtx, conn, reader); err != nil {
		slog.Error("Handle monitor config failed", "err", err)
		return
	}
	conn.SetDeadline(time.Time{})

	// Keep using the same reader, including any bytes read ahead during metadata.
	go func() {
		if _, err := io.Copy(io.Discard, reader); err != nil {
			slog.Warn("Server connection read error, triggering reconnect", "err", err)
		}
		cancel()
	}()
	s.sendStatusLoop(childCtx, conn)
}

// readLine limits total consumed bytes, including discarded/malformed records.
// ReadSlice bounds each read; a partial line is never parsed as a full record.
func readLine(conn net.Conn, reader *bufio.Reader, remaining *int, idle time.Duration, overall time.Time) (string, error) {
	var line []byte
	for {
		now := time.Now()
		if !overall.IsZero() && !now.Before(overall) {
			return "", context.DeadlineExceeded
		}
		deadline := overall
		if idle > 0 {
			if idleDeadline := now.Add(idle); deadline.IsZero() || idleDeadline.Before(deadline) {
				deadline = idleDeadline
			}
		}
		if !deadline.IsZero() {
			if err := conn.SetReadDeadline(deadline); err != nil {
				return "", err
			}
		}
		fragment, err := reader.ReadSlice('\n')
		*remaining -= len(fragment)
		if *remaining < 0 {
			return "", fmt.Errorf("protocol metadata exceeds 1 MiB")
		}
		if !overall.IsZero() {
			var timeout net.Error
			if !time.Now().Before(overall) || (deadline.Equal(overall) && errors.As(err, &timeout) && timeout.Timeout()) {
				return "", context.DeadlineExceeded
			}
		}
		line = append(line, fragment...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return string(line), err
	}
}

func (s *Sender) handleAuth(conn net.Conn, reader *bufio.Reader) bool {
	remaining := maxMetadataBytes
	line, err := readLine(conn, reader, &remaining, 0, time.Time{})
	if err != nil || !strings.Contains(line, "Authentication required") {
		slog.Error("Auth requirement check failed", "err", err)
		return false
	}
	if _, err := io.WriteString(conn, s.cfg.User+":"+s.cfg.Password+"\n"); err != nil {
		slog.Error("Send auth failed", "err", err)
		return false
	}
	line, err = readLine(conn, reader, &remaining, 0, time.Time{})
	if err != nil || !strings.Contains(line, "Authentication successful") {
		slog.Error("Auth failed", "response", line, "err", err)
		return false
	}
	slog.Info("Authentication successful")
	return true
}

func (s *Sender) handleMonitorConfig(ctx context.Context, conn net.Conn, reader *bufio.Reader) error {
	return s.handleMonitorConfigWithTimeouts(ctx, conn, reader, connectionTimeout, metadataIdle)
}

type monitorConfig struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Host     string `json:"host"`
	Interval int    `json:"interval"`
}

// Reserve explicit names such as "web (2)" before numbering duplicate names.
func monitorServers(configs []monitorConfig) map[string]*common.MonitorServer {
	reserved := make(map[string]int, len(configs))
	for _, cfg := range configs {
		reserved[cfg.Name] = 0
	}
	servers := make(map[string]*common.MonitorServer, len(configs))
	for _, cfg := range configs {
		name := cfg.Name
		n := reserved[name] + 1
		for n > 1 {
			name = fmt.Sprintf("%s (%d)", cfg.Name, n)
			if _, exists := reserved[name]; !exists {
				reserved[name] = 1
				break
			}
			n++
		}
		reserved[cfg.Name] = n
		servers[name] = &common.MonitorServer{
			Type: cfg.Type, Host: cfg.Host, Interval: cfg.Interval, Stop: make(chan struct{}),
		}
	}
	return servers
}

func (s *Sender) handleMonitorConfigWithTimeouts(ctx context.Context, conn net.Conn, reader *bufio.Reader, total, idle time.Duration) error {
	defer conn.SetDeadline(time.Time{})
	overall := time.Now().Add(total)
	remaining := maxMetadataBytes
	mode, err := readLine(conn, reader, &remaining, 0, overall)
	if err != nil {
		return err
	}
	mode = strings.Trim(mode, "\x00\r\n")
	var checkIP int
	switch mode {
	case "You are connecting via: IPv4", "IPv4":
		checkIP = 6
	case "You are connecting via: IPv6", "IPv6":
		checkIP = 4
	default:
		return fmt.Errorf("unknown connection mode")
	}

	// Only the old abbreviated greeting lacks a list terminator. For the
	// standard greeting even an empty list needs an explicit acknowledgement.
	legacy := mode == "IPv4" || mode == "IPv6"
	if !legacy {
		idle = 0
		if err := conn.SetWriteDeadline(overall); err != nil {
			return err
		}
		if _, err := io.WriteString(conn, "pong on\nmonitors end\npong off\n"); err != nil {
			return err
		}
	}
	var configs []monitorConfig
	for {
		line, err := readLine(conn, reader, &remaining, idle, overall)
		if err != nil {
			var timeout net.Error
			if legacy && !errors.Is(err, context.DeadlineExceeded) && errors.As(err, &timeout) && timeout.Timeout() {
				break
			}
			return err
		}
		line = strings.Trim(line, "\x00\r\n")
		if line == "monitors end" || line == "1" {
			break
		}
		if legacy {
			line = strings.TrimPrefix(line, "monitor ")
		}
		var cfg monitorConfig
		if err := json.Unmarshal([]byte(line), &cfg); err != nil || cfg.Name == "" || (!legacy && (cfg.Host == "" || cfg.Type == "" || cfg.Interval <= 0)) {
			if legacy {
				continue
			}
			return fmt.Errorf("invalid monitor record %d", len(configs)+1)
		}
		configs = append(configs, cfg)
	}

	servers := monitorServers(configs)
	if !time.Now().Before(overall) {
		return context.DeadlineExceeded
	}
	s.store.Update(func(st *common.Store) {
		for _, ms := range st.MonitorServers {
			close(ms.Stop)
		}
		st.MonitorServers = servers
		st.Online4Ready, st.Online6Ready = false, false
	})
	if ctx.Err() != nil {
		return nil
	}
	go s.monitor.StartNetworkCheck(ctx, checkIP)
	for name, ms := range servers {
		go s.monitor.StartCustomMonitor(ctx, name, ms)
	}
	return nil
}

func (s *Sender) sendStatusLoop(ctx context.Context, conn net.Conn) {
	s.sendStatusLoopWithIntervals(ctx, conn, s.nextInterval, heartbeatInterval)
}

// Both protocol commands are emitted by this loop. Heartbeats reset on every
// successful write, while the status timer retains its independent cadence.
func (s *Sender) sendStatusLoopWithIntervals(ctx context.Context, conn net.Conn, nextInterval func() time.Duration, heartbeat time.Duration) {
	interval := nextInterval()
	collectionInterval, err := config.IntervalDuration(s.cfg.Interval)
	if err != nil || interval <= 0 || heartbeat <= 0 {
		slog.Error("Invalid sender interval")
		return
	}
	statusTimer := time.NewTimer(interval)
	defer statusTimer.Stop()
	heartbeatTimer := time.NewTimer(heartbeat)
	defer heartbeatTimer.Stop()
	for {
		var line string
		var statusTick time.Time
		select {
		case <-ctx.Done():
			return
		case statusTick = <-statusTimer.C:
		case <-heartbeatTimer.C:
		}
		ready, stalled := s.sampleState(collectionInterval)
		if stalled {
			slog.Warn("Collection stalled, closing connection")
			return
		}
		if !statusTick.IsZero() {
			if !ready {
				statusTimer.Reset(min(interval, time.Second))
				continue
			}
			data, err := json.Marshal(s.buildStatus())
			if err != nil {
				slog.Error("Marshal status failed", "err", err)
				statusTimer.Reset(time.Until(statusTick.Add(nextInterval())))
				continue
			}
			line = "update " + string(data) + "\n"
		} else {
			line = "pong off\n"
		}
		conn.SetWriteDeadline(time.Now().Add(connectionTimeout))
		n, err := io.WriteString(conn, line)
		if err == nil && n != len(line) {
			err = io.ErrShortWrite
		}
		if err != nil {
			slog.Error("Send failed", "err", err)
			return
		}
		if !statusTick.IsZero() {
			// The counter only tracks warmup; keep it bounded on 32-bit hosts.
			if s.sendCount < firstFastSendCount {
				s.sendCount++
			}
			statusTimer.Reset(time.Until(statusTick.Add(nextInterval())))
		}
		heartbeatTimer.Reset(heartbeat)
	}
}

// Return a copy, never a pointer into the mutable Store.
func optional[T any](v T, ready bool) *T {
	if !ready {
		return nil
	}
	return &v
}

func (s *Sender) buildStatus() common.ServerStatus {
	custom := s.monitor.GetCustomMonitorData()
	s.store.RLock()
	defer s.store.RUnlock()
	status := s.store
	report := common.ServerStatus{
		Uptime:      status.Uptime,
		Load1:       jsoniter.Number(fmt.Sprintf("%.2f", status.Load1)),
		Load5:       jsoniter.Number(fmt.Sprintf("%.2f", status.Load5)),
		Load15:      jsoniter.Number(fmt.Sprintf("%.2f", status.Load15)),
		MemoryTotal: status.MemoryTotal, MemoryUsed: status.MemoryUsed,
		SwapTotal: status.SwapTotal, SwapUsed: status.SwapUsed,
		HddTotal: status.HddTotal, HddUsed: status.HddUsed,
		HddIncomplete: status.HddIncomplete,
		CPU:           jsoniter.Number(fmt.Sprintf("%.1f", status.CPU)),
		CPUCores:      status.CPUCores, CPUModel: status.CPUModel, OS: status.OS,
		Online4: optional(status.Online4, status.Online4Ready),
		Online6: optional(status.Online6, status.Online6Ready),
		PingCU:  optional(status.PingCU, status.PingCUReady),
		PingCM:  optional(status.PingCM, status.PingCMReady),
		PingCT:  optional(status.PingCT, status.PingCTReady),
		TimeCU:  status.TimeCU, TimeCT: status.TimeCT, TimeCM: status.TimeCM,
		TCP: status.TCP, UDP: status.UDP, Process: status.Process, Thread: status.Thread,
		IoRead: status.IoRead, IoWrite: status.IoWrite, Custom: custom,
	}
	// The server accepts signed 64-bit byte counts. A bad traffic reading
	// must not cause the entire report to be rejected.
	if status.TrafficUnavailable || status.NetworkIn > math.MaxInt64 || status.NetworkOut > math.MaxInt64 {
		report.TrafficUnavailable = true
	} else {
		report.Traffic = status.Traffic
		report.NetworkStats = &common.NetworkStats{
			NetworkRx: status.NetworkRx, NetworkTx: status.NetworkTx,
			NetworkIn: status.NetworkIn, NetworkOut: status.NetworkOut,
		}
	}
	return report
}
