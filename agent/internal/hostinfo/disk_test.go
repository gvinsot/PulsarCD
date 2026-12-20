package hostinfo

import "testing"

func TestDiskFromStatfs(t *testing.T) {
	// 100 GiB filesystem, 25 GiB free, 4 KiB fragments.
	const block = 4096
	blocks := uint64(100<<30) / block
	free := uint64(25<<30) / block
	d := diskFromStatfs(blocks, free, block)
	if d.TotalGB != 100 || d.UsedGB != 75 || d.Percent != 75 {
		t.Fatalf("disk %+v", d)
	}
	if d := diskFromStatfs(0, 0, block); d.Percent != 0 {
		t.Fatalf("empty fs %+v", d)
	}
}

func TestDiskUsageRoot(t *testing.T) {
	d, err := DiskUsage("/")
	if err != nil {
		t.Fatal(err)
	}
	if d.TotalGB <= 0 || d.Percent < 0 || d.Percent > 100 {
		t.Fatalf("disk %+v", d)
	}
}
