//go:build !windows

package service

import (
	"strings"
	"syscall"
)

func fsUsedPct(path string) (diskUsedPct int, inodeUsedPct int, err error) {
	if strings.TrimSpace(path) == "" {
		path = "."
	}
	var fs syscall.Statfs_t
	if statErr := syscall.Statfs(path, &fs); statErr != nil {
		return 0, 0, statErr
	}
	total := int64(fs.Blocks) * int64(fs.Bsize)
	free := int64(fs.Bavail) * int64(fs.Bsize)
	used := total - free
	if total > 0 {
		diskUsedPct = int((used * 100) / total)
	}
	inodesTotal := int64(fs.Files)
	inodesFree := int64(fs.Ffree)
	inodesUsed := inodesTotal - inodesFree
	if inodesTotal > 0 {
		inodeUsedPct = int((inodesUsed * 100) / inodesTotal)
	}
	return diskUsedPct, inodeUsedPct, nil
}
