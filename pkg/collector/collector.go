package collector

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"ServiceStatus/pkg/common"
	"ServiceStatus/pkg/config"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/disk"
	"github.com/shirou/gopsutil/v3/host"
	"github.com/shirou/gopsutil/v3/load"
	"github.com/shirou/gopsutil/v3/mem"
)

var ValidFs = []string{"ext4", "ext3", "ext2", "reiserfs", "jfs", "btrfs", "fuseblk", "zfs", "simfs", "ntfs", "ntfs3", "fat32", "vfat", "exfat", "xfs", "f2fs", "apfs", "ufs"}

type Collector struct {
	cfg              *config.Config
	store            *common.Store
	workers          sync.WaitGroup
	readNetwork      func() (networkReading, error)
	readCPUTime      func() (cpuTime, error)
	readDiskCounters func(context.Context) (map[string]disk.IOCountersStat, error)
	runVnstat        func(context.Context) ([]byte, error)
}

func NewCollector(cfg *config.Config, store *common.Store) *Collector {
	c := &Collector{cfg: cfg, store: store}
	c.readNetwork = networkReader(os.Getenv("TRAFFIC_INTERFACES"))
	c.readCPUTime = c.getCPUTime
	c.readDiskCounters = readDiskCounters
	c.runVnstat = func(ctx context.Context) ([]byte, error) {
		cmd := exec.CommandContext(ctx, "vnstat", "--oneline", "b")
		// Descendants may keep output pipes open after vnStat exits or is killed.
		cmd.WaitDelay = time.Second
		return cmd.Output()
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
	hddTotal, hddUsed, hddIncomplete := c.getDisk()
	cpu := c.getCPU(ctx)
	tcp, udp, process, thread := c.getTupd(ctx)

	var netIn, netOut uint64
	var vnstatErr error
	if c.cfg.IsVnstat {
		netIn, netOut, vnstatErr = c.trafficVnstat(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	c.store.Update(func(s *common.Store) {
		// Cancellation may happen while this publication waits for the lock.
		if err := ctx.Err(); err != nil {
			vnstatErr = err
			return
		}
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
		s.HddIncomplete = hddIncomplete
		s.LastCollected = time.Now()
		s.CPU = cpu
		s.TCP = tcp
		s.UDP = udp
		s.Process = process
		s.Thread = thread
		if c.cfg.IsVnstat {
			// vnStat totals cannot be reconciled with per-interface kernel counters.
			s.Traffic = common.Traffic{TrafficUnavailable: vnstatErr != nil}
			if vnstatErr == nil {
				s.NetworkIn, s.NetworkOut = netIn, netOut
			}
		}
	})
	return vnstatErr
}

func (c *Collector) getUptime() uint64 {
	if runtime.GOOS != "linux" {
		uptime, _ := host.Uptime()
		return uptime
	}
	data, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return 0
	}
	parts := strings.Split(string(data), ".")
	uptime, _ := strconv.ParseUint(parts[0], 10, 64)
	return uptime
}

func (c *Collector) getLoad() (l1, l5, l15 float64) {
	avg, err := load.Avg()
	if err != nil {
		return 0, 0, 0
	}
	return avg.Load1, avg.Load5, avg.Load15
}

func (c *Collector) getMemory() (total, used, swapTotal, swapUsed uint64) {
	if runtime.GOOS != "linux" {
		// gopsutil reports bytes, while the wire format uses KiB.
		if ram, err := mem.VirtualMemory(); err == nil {
			total, used = ram.Total>>10, ram.Used>>10
		}
		swapTotal, swapUsed = systemSwapMemory()
		swapTotal, swapUsed = swapTotal>>10, swapUsed>>10
		return
	}
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return
	}
	return parseMemory(data)
}

func parseMemory(data []byte) (total, used, swapTotal, swapUsed uint64) {
	memInfo := make(map[string]uint64)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		parts := strings.Fields(scanner.Text())
		if len(parts) >= 2 {
			if val, err := strconv.ParseUint(parts[1], 10, 64); err == nil {
				memInfo[parts[0]] = val
			}
		}
	}
	total = memInfo["MemTotal:"]
	if total == 0 {
		return
	}
	available, ok := memInfo["MemAvailable:"]
	if !ok {
		// Shared memory is included in Cached but cannot be reclaimed as page cache.
		cache := counterDelta(memInfo["Cached:"]+memInfo["SReclaimable:"], memInfo["Shmem:"])
		available = memInfo["MemFree:"] + memInfo["Buffers:"] + cache
	}
	used = counterDelta(total, available)
	swapTotal = memInfo["SwapTotal:"]
	swapUsed = counterDelta(swapTotal, memInfo["SwapFree:"])
	return
}

func localDiskUsage() (total, used uint64, incomplete bool) {
	diskList, err := disk.Partitions(false)
	total, used, incomplete = aggregateDiskUsage(ValidFs, diskList, disk.Usage)
	return total, used, incomplete || err != nil
}

func aggregateDiskUsage(validFilesystems []string, partitions []disk.PartitionStat, usageLookup func(string) (*disk.UsageStat, error)) (total, used uint64, incomplete bool) {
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
		total += usage.Total
		used += usage.Used
	}
	// A later mount alias may recover a failed lookup for the same device.
	for _, partition := range partitions {
		if _, seen := devices[partition.Device]; !seen && isValidFilesystem(partition.Fstype, validFilesystems) {
			incomplete = true
			break
		}
	}
	return total >> 20, used >> 20, incomplete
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
	if runtime.GOOS != "linux" {
		times, err := cpu.Times(false)
		if err != nil {
			return cpuTime{}, err
		}
		if len(times) == 0 {
			return cpuTime{}, fmt.Errorf("no aggregate CPU counters")
		}
		// Preserve sub-second precision when converting cumulative seconds.
		t := times[0]
		return cpuTime{
			user: uint64(t.User * 1e6), nice: uint64(t.Nice * 1e6),
			system: uint64(t.System * 1e6), idle: uint64(t.Idle * 1e6),
			iowait: uint64(t.Iowait * 1e6), irq: uint64(t.Irq * 1e6),
			softirq: uint64(t.Softirq * 1e6), steal: uint64(t.Steal * 1e6),
		}, nil
	}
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

func counterDelta(current, previous uint64) uint64 {
	if current < previous {
		return 0
	}
	return current - previous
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
			current = nil
		}
		read, write := diskCounterDelta(previous, current)
		c.store.Update(func(s *common.Store) {
			if ctx.Err() != nil {
				return
			}
			// Keep the existing unit: bytes transferred in this interval.
			s.IoRead, s.IoWrite = read, write
		})
		previous = current
		if !waitForSample(ctx, interval) {
			return
		}
	}
}

func (c *Collector) trafficVnstat(ctx context.Context) (uint64, uint64, error) {
	// A stalled vnStat command must not stop all subsequent metric samples.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	buf, err := c.runVnstat(ctx)
	if ctx.Err() != nil {
		return 0, 0, ctx.Err()
	}
	if err != nil {
		return 0, 0, err
	}
	rx, tx, err := parseVnstatOutput(buf)
	if rx > math.MaxInt64 || tx > math.MaxInt64 {
		return 0, 0, fmt.Errorf("vnstat totals exceed server counter range")
	}
	return rx, tx, err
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

func (c *Collector) getTupd(ctx context.Context) (tcp, udp, process, thread int) {
	if runtime.GOOS == "linux" {
		return linuxCounts(os.DirFS("/proc"))
	}
	return nonLinuxCounts(ctx)
}

func linuxCounts(proc fs.FS) (tcp, udp, processes, threads int) {
	tcp = connectedSockets(proc, "net/tcp") + connectedSockets(proc, "net/tcp6")
	udp = connectedSockets(proc, "net/udp") + connectedSockets(proc, "net/udp6")
	entries, _ := fs.ReadDir(proc, ".")
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if _, err := strconv.ParseUint(entry.Name(), 10, 32); err != nil {
			continue
		}
		processes++
		// A process may exit between listing its PID and reading its tasks.
		tasks, _ := fs.ReadDir(proc, entry.Name()+"/task")
		threads += len(tasks)
	}
	return
}

func connectedSockets(proc fs.FS, path string) int {
	file, err := proc.Open(path)
	if err != nil {
		return 0
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Scan() // column names
	count := 0
	for scanner.Scan() {
		fields := bytes.Fields(scanner.Bytes())
		// Match ss -Hntu by excluding LISTEN (0A) and CLOSE (07, including unconnected UDP).
		if len(fields) >= 4 && string(fields[3]) != "0A" && string(fields[3]) != "07" {
			count++
		}
	}
	return count
}

func (c *Collector) getCPUCores() int {
	count, err := cpu.Counts(true)
	if err != nil || count <= 0 {
		return 0
	}
	return count
}

func (c *Collector) getCPUModel() string {
	if runtime.GOOS == "linux" {
		data, _ := os.ReadFile("/proc/cpuinfo")
		if model := cpuFields(data)["model name"]; !isGenericCPUModel(model) {
			return model
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "lscpu")
		cmd.Env = append(os.Environ(), "LC_ALL=C")
		lscpu, _ := cmd.Output()
		if model := linuxCPUModel(data, lscpu); model != "" {
			return model
		}
	}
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
	model := []rune(strings.Join(strings.Fields(value), " "))
	return string(model[:min(160, len(model))])
}

func isGenericCPUModel(value string) bool {
	lower := strings.NewReplacer("-", "", "_", "", " ", "").Replace(strings.ToLower(value))
	if strings.HasPrefix(lower, "armv") || strings.Trim(lower, "0123456789") == "" {
		return true
	}
	switch lower {
	case "unknown", "notavailable", "amd64", "i386", "i686", "aarch64", "arm64", "x8664":
		return true
	}
	return false
}

func (c *Collector) getOS() string {
	switch runtime.GOOS {
	case "linux":
		return linuxOS(os.ReadFile)
	case "freebsd", "openbsd", "netbsd":
		return "bsd"
	}
	return runtime.GOOS
}

func linuxOS(read func(string) ([]byte, error)) string {
	for _, path := range []string{"/run/host/os-release", "/etc/os-release"} {
		data, err := read(path)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			if id, ok := strings.CutPrefix(strings.TrimSpace(line), "ID="); ok {
				id = strings.Trim(strings.TrimSpace(id), "\"'")
				if id != "" {
					return strings.ToLower(id)
				}
				break
			}
		}
	}
	return "linux"
}

func cpuFields(data []byte) map[string]string {
	fields := map[string]string{}
	for _, line := range strings.Split(string(data), "\n") {
		key, value, ok := strings.Cut(line, ":")
		key = strings.ToLower(strings.TrimSpace(key))
		if ok && fields[key] == "" {
			fields[key] = normalizeCPUModel(value)
		}
	}
	return fields
}

func linuxCPUModel(cpuinfo, lscpu []byte) string {
	p, l := cpuFields(cpuinfo), cpuFields(lscpu)
	for _, model := range []string{p["model name"], l["model name"], p["hardware"], p["processor"]} {
		if !isGenericCPUModel(model) {
			return model
		}
	}
	for _, model := range []string{l["vendor id"], p["vendor_id"], l["architecture"]} {
		if model != "" {
			return model
		}
	}
	return ""
}
