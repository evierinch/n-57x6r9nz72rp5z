package collector

type resourceFSStats struct {
	DiskSupported  bool
	InodeSupported bool

	TotalBytes int64
	FreeBytes  int64
	UsedBytes  int64
	UsedPct    int

	InodesTotal  int64
	InodesFree   int64
	InodesUsed   int64
	InodeUsedPct int
}
