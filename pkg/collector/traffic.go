package collector

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"ServiceStatus/pkg/common"
	psnet "github.com/shirou/gopsutil/v3/net"
)

type networkReading struct {
	common.Traffic
	in, out uint64
}

func networkReader(scope string) func() (networkReading, error) {
	var linux fs.FS
	var bootID string
	if runtime.GOOS == "linux" {
		linux = os.DirFS("/")
		data, _ := fs.ReadFile(linux, "proc/sys/kernel/random/boot_id")
		bootID = strings.TrimSpace(string(data))
	}
	return func() (networkReading, error) {
		all, err := networkCounters(linux)
		if err != nil {
			return networkReading{}, err
		}
		r, err := selectTraffic(all, scope, linux)
		r.TrafficBootID = bootID
		return r, err
	}
}

func networkCounters(linux fs.FS) (map[string][2]uint64, error) {
	if linux != nil {
		file, err := linux.Open("proc/net/dev")
		if err != nil {
			return nil, err
		}
		defer file.Close()
		return parseNetDev(file)
	}
	devices, err := psnet.IOCounters(true)
	if err != nil {
		return nil, err
	}
	all := make(map[string][2]uint64, len(devices))
	for _, dev := range devices {
		all[dev.Name] = [2]uint64{dev.BytesRecv, dev.BytesSent}
	}
	return all, nil
}

func parseNetDev(reader io.Reader) (map[string][2]uint64, error) {
	all := make(map[string][2]uint64)
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		line := scanner.Text()
		sep := strings.LastIndexByte(line, ':')
		if sep < 0 {
			continue
		}
		name, fields := strings.TrimSpace(line[:sep]), strings.Fields(line[sep+1:])
		if name == "" || len(fields) < 9 {
			continue
		}
		rx, rxErr := strconv.ParseUint(fields[0], 10, 64)
		tx, txErr := strconv.ParseUint(fields[8], 10, 64)
		if rxErr == nil && txErr == nil {
			all[name] = [2]uint64{rx, tx}
		}
	}
	return all, scanner.Err()
}

func selectTraffic(all map[string][2]uint64, scope string, linux fs.FS) (networkReading, error) {
	var r networkReading
	selected := make(map[string]bool)
	var bridges map[string][]string
	if strings.TrimSpace(scope) != "" {
		r.TrafficExplicit = true
		for _, field := range strings.Split(scope, ",") {
			name := strings.TrimSpace(field)
			if _, ok := all[name]; !ok || name == "" {
				return networkReading{}, fmt.Errorf("missing TRAFFIC_INTERFACES entry %q", name)
			}
			selected[name] = true
		}
	} else {
		for name := range all {
			if !isIgnoredNetworkInterface(name) {
				selected[name] = true
			}
		}
		if linux != nil {
			bridges, r.TrafficOverlap = filterLinuxLayers(linux, all, selected)
		}
	}
	if len(selected) == 0 {
		return networkReading{}, fmt.Errorf("no eligible traffic interface, check TRAFFIC_INTERFACES")
	}
	ids := make(map[string]string, len(selected))
	r.TrafficCounters = make(map[string][2]uint64, len(selected))
	for name := range selected {
		id := interfaceID(linux, name)
		if _, exists := r.TrafficCounters[id]; exists {
			return networkReading{}, fmt.Errorf("duplicate interface ID %q", id)
		}
		pair := all[name]
		if pair[0] > math.MaxInt64-r.in || pair[1] > math.MaxInt64-r.out {
			return networkReading{}, fmt.Errorf("traffic totals exceed server counter range")
		}
		ids[name], r.TrafficCounters[id] = id, pair
		r.in += pair[0]
		r.out += pair[1]
	}
	for name, ports := range bridges {
		var portIDs []string
		for _, port := range ports {
			if selected[port] {
				portIDs = append(portIDs, ids[port])
			}
		}
		if selected[name] {
			continue
		}
		// Only directly measured ports can account for a bridge after a topology change.
		if len(portIDs) != len(ports) {
			continue
		}
		id := interfaceID(linux, name)
		_, counted := r.TrafficCounters[id]
		if _, exists := r.TrafficStandby[id]; counted || exists {
			return networkReading{}, fmt.Errorf("duplicate bridge ID %q", id)
		}
		if r.TrafficStandby == nil {
			r.TrafficStandby = make(map[string]common.Standby)
		}
		sort.Strings(portIDs)
		r.TrafficStandby[id] = common.Standby{Bytes: all[name], Ports: portIDs}
	}
	return r, nil
}

func interfaceID(linux fs.FS, name string) string {
	if linux != nil {
		data, _ := fs.ReadFile(linux, "sys/class/net/"+name+"/ifindex")
		if index, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil && index > 0 {
			return "i" + strconv.Itoa(index)
		}
	}
	return "n" + name
}

type networkSample struct {
	meters map[string][2]uint64
	at     time.Time
}

func (s *networkSample) update(meters map[string][2]uint64, now time.Time) (read, write int64, elapsed time.Duration) {
	prev, at := s.meters, s.at
	s.meters, s.at = meters, now
	if prev == nil || !now.After(at) {
		return 0, 0, 0
	}
	elapsed = now.Sub(at)
	var rx, tx uint64
	for id, current := range meters {
		if old, ok := prev[id]; ok {
			rx += counterDelta(current[0], old[0])
			tx += counterDelta(current[1], old[1])
		}
	}
	return nonnegativeInt64(float64(rx) / elapsed.Seconds()), nonnegativeInt64(float64(tx) / elapsed.Seconds()), elapsed
}

func (c *Collector) netSpeedMonitor(ctx context.Context, interval time.Duration) {
	var sample networkSample
	var warning string
	for ctx.Err() == nil {
		r, err := c.readNetwork()
		if err != nil {
			if warning != err.Error() {
				slog.Warn("Network sample unavailable", "err", err)
				warning = err.Error()
			}
			r = networkReading{Traffic: common.Traffic{TrafficUnavailable: true}}
			sample = networkSample{}
		} else {
			warning = ""
		}
		now := time.Now()
		rx, tx, elapsed := sample.update(r.TrafficCounters, now)
		c.store.Update(func(s *common.Store) {
			if ctx.Err() != nil {
				return
			}
			s.NetworkRx, s.NetworkTx = rx, tx
			s.NetDiff = elapsed.Seconds()
			s.NetClock = float64(now.UnixNano()) / 1e9
			s.AvgRx, s.AvgTx = int64(r.in), int64(r.out)
			// vnStat owns the cumulative totals and validity flag in its mode.
			if !c.cfg.IsVnstat {
				s.NetworkIn, s.NetworkOut, s.Traffic = r.in, r.out, r.Traffic
			}
		})
		if !waitForSample(ctx, interval) {
			return
		}
	}
}
