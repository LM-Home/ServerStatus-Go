package collector

import (
	"io/fs"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// Read topology from the same network namespace as /proc/net/dev. Missing
// sysfs entries must not make an otherwise visible interface disappear.
func vlanParents(root fs.FS, all map[string][2]uint64) map[string]string {
	parents := make(map[string]string)
	if data, err := fs.ReadFile(root, "proc/net/vlan/config"); err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			parts := strings.Split(line, "|")
			if len(parts) == 3 {
				if _, err := strconv.ParseUint(strings.TrimSpace(parts[1]), 10, 16); err == nil {
					parents[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[2])
				}
			}
		}
		return parents
	}
	for name := range all {
		dir := "sys/class/net/" + name
		data, err := fs.ReadFile(root, dir+"/uevent")
		if err != nil || !slices.Contains(strings.Split(string(data), "\n"), "DEVTYPE=vlan") {
			continue
		}
		entries, _ := fs.ReadDir(root, dir)
		for _, entry := range entries {
			if parent, ok := strings.CutPrefix(entry.Name(), "lower_"); ok {
				parents[name] = parent
				break
			}
		}
	}
	return parents
}

func bondMembers(root fs.FS, name string) []string {
	if data, err := fs.ReadFile(root, "sys/class/net/"+name+"/bonding/slaves"); err == nil {
		return strings.Fields(string(data))
	}
	data, err := fs.ReadFile(root, "proc/net/bonding/"+name)
	if err != nil {
		return nil
	}
	var members []string
	for line := range strings.SplitSeq(string(data), "\n") {
		if member, ok := strings.CutPrefix(line, "Slave Interface:"); ok {
			members = append(members, strings.TrimSpace(member))
		}
	}
	return members
}

func filterLinuxLayers(root fs.FS, all map[string][2]uint64, selected map[string]bool) (map[string][]string, bool) {
	parents := vlanParents(root, all)
	lower := make(map[string][]string)
	check := slices.Collect(maps.Keys(selected))
	for name, parent := range parents {
		lower[name] = []string{parent}
		check = append(check, parent)
	}
	bridges := make(map[string][]string)
	bonds := make(map[string][]string)
	seen := make(map[string]bool)
	for i := 0; i < len(check); i++ {
		name := check[i]
		if seen[name] {
			continue
		}
		seen[name] = true
		// An ignored interface can still be a member of a counted layer. Read
		// its topology before expansion without selecting its counter here.
		if members := bondMembers(root, name); len(members) > 0 {
			bonds[name] = members
			check = append(check, members...)
		}
		entries, err := fs.ReadDir(root, "sys/class/net/"+name+"/brif")
		if err != nil || len(entries) == 0 {
			continue
		}
		ports := make([]string, 0, len(entries))
		for _, entry := range entries {
			ports = append(ports, entry.Name())
		}
		check = append(check, ports...)
		lower[name] = ports
		if selected[name] && parents[name] == "" {
			bridges[name] = ports
		}
	}
	filtered := expandCoveredBonds(all, selected, lower, bonds)
	clear(selected)
	maps.Copy(selected, filtered)
	for bridge := range bridges {
		if selected[bridge] && layerOverlaps(bridge, lower, bonds, selected, make(map[string]bool)) {
			return bridges, true
		}
	}
	return bridges, false
}

// Partial coverage can still duplicate traffic through a filtered VLAN or bond.
// Follow all paths to final counters, excluding the root bridge and cycles.
func layerOverlaps(name string, lower, bonds map[string][]string, selected, seen map[string]bool) bool {
	seen[name] = true
	for _, ports := range [][]string{lower[name], bonds[name]} {
		for _, port := range ports {
			if !seen[port] && (selected[port] || layerOverlaps(port, lower, bonds, selected, seen)) {
				return true
			}
		}
	}
	return false
}

func filterLayerCounters(candidates map[string]bool, lower, bonds map[string][]string) map[string]bool {
	// Check coverage against the same set, regardless of map iteration order.
	// A filtered bridge port may be the only route to another network.
	selected := maps.Clone(candidates)
	for name := range candidates {
		if layerCovered(name, lower, candidates, make(map[string]bool)) {
			delete(selected, name)
		}
	}
	var members []string
	for name := range selected {
		members = append(members, bonds[name]...)
	}
	for _, member := range members {
		delete(selected, member)
	}
	return selected
}

func layerCovered(name string, lower map[string][]string, included, path map[string]bool) bool {
	path[name] = true
	defer delete(path, name)
	for _, port := range lower[name] {
		if path[port] || (!included[port] && !layerCovered(port, lower, included, path)) {
			return false
		}
	}
	return len(lower[name]) > 0
}

// A selected counter above the bond cannot be used to justify replacing that
// same bond. Reject cycles as well, including ones hidden by a selected layer.
func layerDependsOn(name, bond string, lower, bonds map[string][]string, path map[string]bool) bool {
	if name == bond || path[name] {
		return true
	}
	path[name] = true
	defer delete(path, name)
	for _, ports := range [][]string{lower[name], bonds[name]} {
		for _, port := range ports {
			if layerDependsOn(port, bond, lower, bonds, path) {
				return true
			}
		}
	}
	return false
}

func expandCoveredBonds(all map[string][2]uint64, candidates map[string]bool, lower, bonds map[string][]string) map[string]bool {
	for {
		// Both lower-layer filtering and other bond masters may hide a proposed
		// backing counter. Only counters retained by the whole selection qualify.
		selected := filterLayerCounters(candidates, lower, bonds)
		var expand []string
		for bond, members := range bonds {
			if !selected[bond] {
				continue
			}
			complete, covered := true, false
			for _, member := range members {
				if _, ok := all[member]; !ok || layerDependsOn(member, bond, lower, bonds, make(map[string]bool)) {
					complete = false
					break
				}
				covered = covered || layerCovered(member, lower, selected, make(map[string]bool))
			}
			if complete && covered {
				expand = append(expand, bond)
			}
		}
		if len(expand) == 0 {
			return selected
		}
		for _, bond := range expand {
			members := bonds[bond]
			delete(candidates, bond)
			delete(bonds, bond)
			// Keep the replacement edges so VLANs over this master can still
			// resolve their coverage when a further bond is considered.
			lower[bond] = members
			for _, member := range members {
				candidates[member] = true
			}
		}
	}
}
