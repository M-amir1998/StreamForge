//go:build unix

package storageguard

import "golang.org/x/sys/unix"

func diskFree(path string) (free, total uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	bs := uint64(st.Bsize) //nolint:gosec // block size is always positive
	return st.Bavail * bs, st.Blocks * bs, nil
}
