//go:build windows

package collector

func readResourceFSStats(path string) (resourceFSStats, error) {
	return resourceFSStats{
		DiskSupported:  false,
		InodeSupported: false,
	}, nil
}
