package collector

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"ServiceStatus/pkg/common"
	"ServiceStatus/pkg/config"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/disk"
	"github.com/shirou/gopsutil/v3/host"
)

var ValidFs = []string{"ext4", "ext3", "ext2", "reiserfs", "jfs", "btrfs", "fuseblk", "zfs", "simfs", "ntfs", "fat32", "exfat", "xfs", "apfs"}

type Collector struct {
	cfg              *config.Config
	store            *common.Store
	workers          sync.WaitGroup
	readNetBytes     func() (uint64, uint64, error)
	readCPUTime      func() (cpuTime, error)
	readDiskCounters func(context.Context) (map[string]disk.IOCountersStat, error)
	runVnstat        func(context.Context) ([]byte, error)
}

func NewCollector(cfg *config.Config, store *common.Store) *Collector {
	c := &Collector{cfg: cfg, store: store}
	c.readNetBytes = c.getNetBytes
	c.readCPUTime = c.getCPUTime
	c.readDiskCounters = func(ctx context.Context) (map[string]disk.IOCountersStat, error) {
		return disk.IOCountersWithContext(ctx)
	}
	c.runVnstat = func(ctx context.Context) ([]byte, error) {
		return exec.CommandContext(ctx, "vnstat", "--oneline", "b").Output()
	}
	return c
}

func (c *Collector) Start(ctx context.Context) {
	interval, err := config.IntervalDuration(c.cfg.Interval)
	if err != nil || ctx.Err() != nil {
		return
	}
	cores := c.getCPUCores()
	model := c.getCPUModel()
	osName := c.getOS()
	c.store.Update(func(s *common.Store) {
		s.CPUCores = cores
		s.CPUModel = model
		s.OS = osName
	})
	c.workers.Add(2)
	go func() {
		defer c.workers.Done()
		c.netSpeedMonitor(ctx, interval)
	}()
	go func() {
		defer c.workers.Done()
		c.diskIOMonitor(ctx, interval)
	}()
}

// Wait joins the sampling workers started by Start after their context is cancelled.
func (c *Collector) Wait() {
	c.workers.Wait()
}

func (c *Collector) CollectAll(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	uptime := c.getUptime()
	load1, load5, load15 := c.getLoad()
	memTotal, memUsed, swapTotal, swapUsed := c.getMemory()
	hddTotal, hddUsed := c.getDisk()
	cpu := c.getCPU(ctx)
	tcp, udp, process, thread := c.getTupd()

	var netIn, netOut uint64
	var vnstatErr error
	if c.cfg.IsVnstat {
		netIn, netOut, vnstatErr = c.trafficVnstat(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	c.store.Update(func(s *common.Store) {
		s.Uptime = uptime
		s.Load1 = load1
		s.Load5 = load5
		s.Load15 = load15
		s.MemoryTotal = memTotal
		s.MemoryUsed = memUsed
		s.SwapTotal = swapTotal
		s.SwapUsed = swapUsed
		s.HddTotal = hddTotal
		s.HddUsed = hddUsed
		s.CPU = cpu
		s.TCP = tcp
		s.UDP = udp
		s.Process = process
		s.Thread = thread
		if c.cfg.IsVnstat && vnstatErr == nil {
			s.NetworkIn = netIn
			s.NetworkOut = netOut
		}
	})
	return vnstatErr
}

func (c *Collector) getUptime() uint64 {
	data, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return 0
	}
	parts := strings.Split(string(data), ".")
	uptime, _ := strconv.ParseUint(parts[0], 10, 64)
	return uptime
}

func (c *Collector) getLoad() (l1, l5, l15 float64) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, 0, 0
	}
	parts := strings.Fields(string(data))
	if len(parts) >= 3 {
		l1, _ = strconv.ParseFloat(parts[0], 64)
		l5, _ = strconv.ParseFloat(parts[1], 64)
		l15, _ = strconv.ParseFloat(parts[2], 64)
	}
	return
}

func (c *Collector) getMemory() (total, used, swapTotal, swapUsed uint64) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return
	}
	memInfo := make(map[string]uint64)
	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		parts := strings.Fields(scanner.Text())
		if len(parts) >= 2 {
			val, _ := strconv.ParseUint(parts[1], 10, 64)
			memInfo[parts[0]] = val
		}
	}
	total = memInfo["MemTotal:"]
	if total == 0 {
		return
	}
	free := memInfo["MemFree:"]
	buffers := memInfo["Buffers:"]
	cached := memInfo["Cached:"]
	sreclaimable := memInfo["SReclaimable:"]

	// Defensive check to prevent underflow
	overhead := free + buffers + cached + sreclaimable
	if total > overhead {
		used = total - overhead
	} else {
		used = 0
	}

	swapTotal = memInfo["SwapTotal:"]
	swapUsed = 0
	if swapTotal > memInfo["SwapFree:"] {
		swapUsed = swapTotal - memInfo["SwapFree:"]
	}
	return
}

func (c *Collector) getDisk() (total, used uint64) {
	diskList, _ := disk.Partitions(false)
	return aggregateDiskUsage(ValidFs, diskList, disk.Usage)
}

func aggregateDiskUsage(validFilesystems []string, partitions []disk.PartitionStat, usageLookup func(string) (*disk.UsageStat, error)) (total, used uint64) {
	devices := make(map[string]struct{})
	for _, partition := range partitions {
		if _, seen := devices[partition.Device]; seen || !isValidFilesystem(partition.Fstype, validFilesystems) {
			continue
		}
		usage, err := usageLookup(partition.Mountpoint)
		if err != nil || usage == nil {
			continue
		}
		devices[partition.Device] = struct{}{}
		total += usage.Total / 1024 / 1024
		used += usage.Used / 1024 / 1024
	}
	return total, used
}

func isValidFilesystem(name string, validFilesystems []string) bool {
	for _, valid := range validFilesystems {
		if strings.ToLower(name) == valid {
			return true
		}
	}
	return false
}

func (c *Collector) getCPU(ctx context.Context) float64 {
	interval, err := config.IntervalDuration(c.cfg.Interval)
	if err != nil || ctx.Err() != nil {
		return 0
	}
	start, err := c.readCPUTime()
	if err != nil {
		return 0
	}
	if !waitForSample(ctx, interval) {
		return 0
	}
	end, err := c.readCPUTime()
	if err != nil {
		return 0
	}
	return cpuPercent(start, end)
}

func cpuPercent(start, end cpuTime) float64 {
	startBusy := [...]uint64{start.user, start.nice, start.system, start.irq, start.softirq, start.steal}
	endBusy := [...]uint64{end.user, end.nice, end.system, end.irq, end.softirq, end.steal}
	if end.idle < start.idle {
		return 0
	}
	var busy float64
	for i, after := range endBusy {
		before := startBusy[i]
		if after < before {
			return 0
		}
		// Subtract before conversion to retain small deltas at large counter values.
		busy += float64(after - before)
	}
	idle := float64(end.idle - start.idle)
	// Linux iowait can decrease; treat that as no iowait during this interval.
	if end.iowait > start.iowait {
		idle += float64(end.iowait - start.iowait)
	}
	total := busy + idle
	if total == 0 {
		return 0
	}
	return (busy / total) * 100
}

type cpuTime struct {
	user, nice, system, idle    uint64
	iowait, irq, softirq, steal uint64
}

func (c *Collector) getCPUTime() (cpuTime, error) {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return cpuTime{}, err
	}
	return parseCPUTime(data)
}

func parseCPUTime(data []byte) (cpuTime, error) {
	if newline := bytes.IndexByte(data, '\n'); newline >= 0 {
		data = data[:newline]
	}
	parts := bytes.Fields(data)
	if len(parts) < 5 || string(parts[0]) != "cpu" {
		return cpuTime{}, fmt.Errorf("invalid /proc/stat aggregate CPU row")
	}

	var sample cpuTime
	counters := [...]*uint64{
		&sample.user, &sample.nice, &sample.system, &sample.idle,
		&sample.iowait, &sample.irq, &sample.softirq, &sample.steal,
	}
	for i, field := range parts[1:] {
		value, err := strconv.ParseUint(string(field), 10, 64)
		if err != nil {
			return cpuTime{}, fmt.Errorf("/proc/stat CPU counter %d: %w", i+1, err)
		}
		// Guest counters are already included in user and nice.
		if i < len(counters) {
			*counters[i] = value
		}
	}
	return sample, nil
}

func (c *Collector) netSpeedMonitor(ctx context.Context, interval time.Duration) {
	var sample networkSample
	for ctx.Err() == nil {
		rx, tx, err := c.readNetBytes()
		if err == nil {
			now := time.Now()
			read, write, elapsed := sample.update(rx, tx, now)
			c.store.Update(func(s *common.Store) {
				s.NetworkRx, s.NetworkTx = read, write
				s.NetDiff = elapsed.Seconds()
				s.NetClock = float64(now.UnixNano()) / 1e9
				s.AvgRx, s.AvgTx = nonnegativeInt64(float64(rx)), nonnegativeInt64(float64(tx))
				// The speed sample also supplies cumulative bytes; vnstat retains
				// ownership of cumulative totals when explicitly enabled.
				if !c.cfg.IsVnstat {
					s.NetworkIn, s.NetworkOut = rx, tx
				}
			})
		}
		if !waitForSample(ctx, interval) {
			return
		}
	}
}

func waitForSample(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

func (c *Collector) getNetBytes() (rx, tx uint64, err error) {
	file, err := os.Open("/proc/net/dev")
	if err != nil {
		return 0, 0, err
	}
	defer file.Close()
	return parseNetDev(file)
}

func isIgnoredNetworkInterface(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || name == "lo" || strings.HasPrefix(name, "loopback") {
		return true
	}
	if strings.HasPrefix(name, "lo") {
		digits := true
		for _, r := range name[2:] {
			if r < '0' || r > '9' {
				digits = false
				break
			}
		}
		if digits {
			return true
		}
	}
	for _, prefix := range []string{"tun", "docker", "veth", "br-", "vmbr", "vnet", "kube"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func parseNetDev(reader io.Reader) (rx, tx uint64, err error) {
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		name, counters, ok := strings.Cut(scanner.Text(), ":")
		if !ok || isIgnoredNetworkInterface(name) {
			continue
		}
		parts := strings.Fields(counters)
		if len(parts) < 16 {
			continue
		}
		r, rxErr := strconv.ParseUint(parts[0], 10, 64)
		t, txErr := strconv.ParseUint(parts[8], 10, 64)
		if rxErr != nil || txErr != nil {
			continue
		}
		rx += r
		tx += t
	}
	return rx, tx, scanner.Err()
}

func counterDelta(current, previous uint64) uint64 {
	if current < previous {
		return 0
	}
	return current - previous
}

type networkSample struct {
	rx, tx      uint64
	at          time.Time
	initialized bool
}

func (s *networkSample) update(rx, tx uint64, now time.Time) (read, write int64, elapsed time.Duration) {
	if s.initialized {
		elapsed = now.Sub(s.at)
		if elapsed > 0 {
			read = nonnegativeInt64(float64(counterDelta(rx, s.rx)) / elapsed.Seconds())
			write = nonnegativeInt64(float64(counterDelta(tx, s.tx)) / elapsed.Seconds())
		} else {
			elapsed = 0
		}
	}
	s.rx, s.tx, s.at, s.initialized = rx, tx, now, true
	return
}

func nonnegativeInt64(value float64) int64 {
	if value >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(value)
}

func diskCounterDelta(first, second map[string]disk.IOCountersStat) (read, write int64) {
	for dev, before := range first {
		if after, ok := second[dev]; ok && before.Name == after.Name {
			read = addCounterDelta(read, counterDelta(after.ReadBytes, before.ReadBytes))
			write = addCounterDelta(write, counterDelta(after.WriteBytes, before.WriteBytes))
		}
	}
	return
}

func addCounterDelta(total int64, delta uint64) int64 {
	if delta > uint64(math.MaxInt64-total) {
		return math.MaxInt64
	}
	return total + int64(delta)
}

func (c *Collector) diskIOMonitor(ctx context.Context, interval time.Duration) {
	var previous map[string]disk.IOCountersStat
	for ctx.Err() == nil {
		current, err := c.readDiskCounters(ctx)
		if err != nil {
			previous = nil
		} else {
			read, write := diskCounterDelta(previous, current)
			c.store.Update(func(s *common.Store) {
				// Keep the existing unit: bytes transferred in this interval.
				s.IoRead, s.IoWrite = read, write
			})
			previous = current
		}
		if !waitForSample(ctx, interval) {
			return
		}
	}
}

func (c *Collector) trafficVnstat(ctx context.Context) (uint64, uint64, error) {
	buf, err := c.runVnstat(ctx)
	if err != nil {
		return 0, 0, err
	}
	return parseVnstatOutput(buf)
}

func parseVnstatOutput(data []byte) (rx, tx uint64, err error) {
	fields := strings.Split(string(data), ";")
	if len(fields) != 15 {
		return 0, 0, fmt.Errorf("invalid vnstat field count: got %d, want 15", len(fields))
	}
	rx, err = strconv.ParseUint(fields[12], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid vnstat receive total: %w", err)
	}
	tx, err = strconv.ParseUint(fields[13], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid vnstat transmit total: %w", err)
	}
	return rx, tx, nil
}

func (c *Collector) getTupd() (tcp, udp, process, thread int) {
	tcp = c.countProcNet("/proc/net/tcp") + c.countProcNet("/proc/net/tcp6")
	udp = c.countProcNet("/proc/net/udp") + c.countProcNet("/proc/net/udp6")
	process = c.countProcesses()
	thread = c.countThreads()
	return
}

// countProcNet 读取 /proc/net/* 文件统计连接数（跳过首行 header）
func (c *Collector) countProcNet(path string) int {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) <= 1 {
		return 0
	}
	return len(lines) - 1
}

// countProcesses 统计 /proc 下数字目录（即 PID）数量
func (c *Collector) countProcesses() int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	count := 0
	for _, entry := range entries {
		if entry.IsDir() {
			if _, err := strconv.Atoi(entry.Name()); err == nil {
				count++
			}
		}
	}
	return count
}

// countThreads 从 /proc/loadavg 第4字段获取系统总线程数
// 格式: "0.01 0.04 0.01 1/234 5678" → 234
func (c *Collector) countThreads() int {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0
	}
	parts := strings.Fields(string(data))
	if len(parts) < 4 {
		return 0
	}
	// 第4字段格式: "running/total"
	slash := strings.Split(parts[3], "/")
	if len(slash) != 2 {
		return 0
	}
	total, _ := strconv.Atoi(slash[1])
	return total
}

func (c *Collector) getCPUCores() int {
	count, err := cpu.Counts(true)
	if err != nil || count <= 0 {
		return 0
	}
	return count
}

func (c *Collector) getCPUModel() string {
	infos, err := cpu.Info()
	if err != nil || len(infos) == 0 {
		return c.getCPUModelFallback()
	}
	model := normalizeCPUModel(infos[0].ModelName)
	if isGenericCPUModel(model) {
		return c.getCPUModelFallback()
	}
	return model
}

func (c *Collector) getCPUModelFallback() string {
	info, err := host.Info()
	if err != nil {
		return ""
	}
	if info.PlatformFamily != "" {
		model := normalizeCPUModel(info.Platform + " " + info.KernelArch)
		if model != "" {
			return model
		}
	}
	return ""
}

func normalizeCPUModel(value string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(value)), " ")
}

func isGenericCPUModel(value string) bool {
	lower := strings.ToLower(value)
	if lower == "" || lower == "unknown" || lower == "not available" {
		return true
	}
	for _, generic := range []string{"x86_64", "amd64", "i386", "i686", "aarch64", "arm64", "armv7", "armv8", "x86-64", "x8664"} {
		if lower == generic {
			return true
		}
	}
	return false
}

func (c *Collector) getOS() string {
	if info, err := host.Info(); err == nil && info.Platform != "" {
		osName := strings.ToLower(info.Platform)
		if idx := strings.Index(osName, " "); idx > 0 {
			osName = osName[:idx]
		}
		return osName
	}
	data, err := os.ReadFile("/etc/os-release")
	if err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "ID=") {
				val := strings.SplitN(line, "=", 2)[1]
				val = strings.Trim(val, "\"'")
				if val != "" {
					return strings.ToLower(val)
				}
			}
		}
	}
	return "linux"
}
