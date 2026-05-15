//go:build windows

package service

func fsUsedPct(path string) (diskUsedPct int, inodeUsedPct int, err error) {
	return 0, 0, nil
}
