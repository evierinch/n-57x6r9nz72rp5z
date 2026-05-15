//go:build !windows

package collector

import "syscall"

func readResourceFSStats(path string) (resourceFSStats, error) {
	var fs syscall.Statfs_t
	if err := syscall.Statfs(path, &fs); err != nil {
		return resourceFSStats{}, err
	}

	total := int64(fs.Blocks) * int64(fs.Bsize)
	free := int64(fs.Bavail) * int64(fs.Bsize)
	used := total - free
	usedPct := 0
	if total > 0 {
		usedPct = int((used * 100) / total)
	}

	inodesTotal := int64(fs.Files)
	inodesFree := int64(fs.Ffree)
	inodesUsed := inodesTotal - inodesFree
	inodeUsedPct := 0
	if inodesTotal > 0 {
		inodeUsedPct = int((inodesUsed * 100) / inodesTotal)
	}

	return resourceFSStats{
		DiskSupported:  true,
		InodeSupported: true,
		TotalBytes:     total,
		FreeBytes:      free,
		UsedBytes:      used,
		UsedPct:        usedPct,
		InodesTotal:    inodesTotal,
		InodesFree:     inodesFree,
		InodesUsed:     inodesUsed,
		InodeUsedPct:   inodeUsedPct,
	}, nil
}
