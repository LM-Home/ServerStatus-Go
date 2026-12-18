package collector

import (
	"strconv"
	"strings"
)

func parseBSDNetstat(data []byte) (tcp, udp int) {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 {
			continue
		}
		switch fields[0] {
		case "tcp4", "tcp6", "tcp46":
			if len(fields) >= 6 {
				tcp++
			}
		case "udp4", "udp6", "udp46":
			udp++
		}
	}
	return
}

func parseBSDProcesses(data []byte) (processes, threads int) {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		if _, err := strconv.ParseUint(fields[0], 10, 32); err != nil {
			continue
		}
		n, err := strconv.ParseUint(fields[1], 10, 32)
		if err != nil {
			continue
		}
		processes++
		threads += int(n)
	}
	return
}
