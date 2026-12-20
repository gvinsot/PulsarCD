// Package hostinfo reads host-level metrics that do not come from Docker.
package hostinfo

import (
	"math"
	"syscall"
)

// Disk is the usage of one filesystem, in GiB and percent (rounded like the UI expects).
type Disk struct {
	TotalGB float64
	UsedGB  float64
	Percent float64
}

func round(v float64, digits int) float64 {
	p := math.Pow(10, float64(digits))
	return math.Round(v*p) / p
}

// DiskUsage returns the usage of the filesystem holding path. In the agent
// container "/" is the overlay root, which lives on the host's Docker disk.
func DiskUsage(path string) (Disk, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return Disk{}, err
	}
	return diskFromStatfs(uint64(st.Blocks), uint64(st.Bfree), uint64(st.Frsize)), nil
}

// diskFromStatfs computes usage the way Python's shutil.disk_usage does:
// used = (blocks - free) * fragment size.
func diskFromStatfs(blocks, free, frsize uint64) Disk {
	total := float64(blocks * frsize)
	used := float64((blocks - free) * frsize)
	percent := 0.0
	if total > 0 {
		percent = used / total * 100
	}
	const gib = 1 << 30
	return Disk{TotalGB: round(total/gib, 2), UsedGB: round(used/gib, 2), Percent: round(percent, 1)}
}
