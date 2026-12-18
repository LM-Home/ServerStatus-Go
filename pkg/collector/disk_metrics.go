package collector

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/shirou/gopsutil/v3/disk"
)

type diskMount struct {
	device, source, path string
}

// Decode procfs escapes in one pass so a literal backslash followed by digits
// (e.g. \134040) does not turn into whitespace.
var unescapeMount = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

func parseMountInfo(data []byte) []diskMount {
	var mounts []diskMount
	for _, line := range strings.Split(string(data), "\n") {
		before, after, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		fields, fs := strings.Fields(before), strings.Fields(after)
		if len(fields) < 5 || len(fs) < 2 || !isValidFilesystem(fs[0], ValidFs) {
			continue
		}
		mounts = append(mounts, diskMount{fields[2], fs[1], unescapeMount.Replace(fields[4])})
	}
	return mounts
}

func mountUsage(mounts, local []diskMount, host bool, lookup func(string) (string, *disk.UsageStat, error)) (total, used uint64, incomplete bool) {
	aliases := make(map[string][]string)
	for _, alias := range local {
		aliases[alias.device] = append(aliases[alias.device], alias.path)
	}
	devices, sources := map[string]bool{}, map[string]bool{}
	for _, mount := range mounts {
		if devices[mount.device] || sources[mount.source] {
			continue
		}
		paths := []string{mount.path}
		if host {
			paths[0] = "/proc/1/root" + mount.path
			paths = append(paths, aliases[mount.device]...)
		}
		for _, path := range paths {
			device, usage, err := lookup(path)
			if err != nil || device != mount.device || usage == nil {
				continue
			}
			devices[mount.device], sources[mount.source] = true, true
			total += usage.Total
			used += usage.Used
			break
		}
	}
	// A later bind mount may have recovered an initially inaccessible device.
	for _, mount := range mounts {
		if !devices[mount.device] && !sources[mount.source] {
			incomplete = true
			break
		}
	}
	return total >> 20, used >> 20, incomplete
}

// gopsutil's Linux counters discard major/minor numbers and zero baselines.
// Retain both to distinguish device replacement from the first real IO.
func linuxDiskCounters(blockDir string, stats []byte) (map[string]disk.IOCountersStat, error) {
	entries, err := os.ReadDir(blockDir)
	if err != nil {
		return nil, err
	}
	devices := make(map[string]bool)
	for _, entry := range entries {
		name := entry.Name()
		if suffix, ok := strings.CutPrefix(name, "loop"); ok && suffix != "" && strings.Trim(suffix, "0123456789") == "" {
			continue
		}
		slaves, err := os.ReadDir(filepath.Join(blockDir, name, "slaves"))
		if err == nil && len(slaves) == 0 {
			devices[name] = true
		}
	}
	counters := make(map[string]disk.IOCountersStat)
	for _, line := range strings.Split(string(stats), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 14 || !devices[fields[2]] {
			continue
		}
		read, rerr := strconv.ParseUint(fields[5], 10, 64)
		write, werr := strconv.ParseUint(fields[9], 10, 64)
		if rerr != nil || werr != nil || read > math.MaxUint64/512 || write > math.MaxUint64/512 {
			continue
		}
		// diskstats counts 512-byte sectors independently of hardware block size.
		key := fields[0] + ":" + fields[1] + ":" + fields[2]
		counters[key] = disk.IOCountersStat{Name: fields[2], ReadBytes: read * 512, WriteBytes: write * 512}
	}
	return counters, nil
}
