package recorder

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"

	"suika/internal/biz"
	"suika/internal/conf"

	"golang.org/x/sys/unix"
)

type storageRepo struct {
	recordRoot string
	statFS     func(path string) (totalBytes, availableBytes uint64, err error)
}

// NewStorageRepo 返回读取录制目录所在文件系统的容量仓储。
func NewStorageRepo(c *conf.Recorder) biz.StorageRepo {
	return &storageRepo{
		recordRoot: cmp.Or(c.GetRecordRoot(), defaultRecordRoot),
		statFS:     statFS,
	}
}

func (r *storageRepo) Usage(ctx context.Context) (biz.StorageUsage, error) {
	if err := ctx.Err(); err != nil {
		return biz.StorageUsage{}, err
	}
	target, err := existingAncestor(r.recordRoot)
	if err != nil {
		return biz.StorageUsage{}, fmt.Errorf("resolve record root %q: %w", r.recordRoot, err)
	}
	total, available, err := r.statFS(target)
	if err != nil {
		return biz.StorageUsage{}, fmt.Errorf("stat filesystem for %q: %w", target, err)
	}
	return biz.StorageUsage{TotalBytes: total, AvailableBytes: available}, nil
}

// existingAncestor 找到录制根目录最近的已存在祖先。录制根目录尚未创建时，
// 对父目录所在文件系统采样即可，无需为了检查而提前创建目录。
func existingAncestor(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(abs); err == nil {
			return abs, nil
		} else if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(abs)
		if parent == abs {
			return "", fmt.Errorf("no existing ancestor for %q", path)
		}
		abs = parent
	}
}

func statFS(path string) (totalBytes, availableBytes uint64, err error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return 0, 0, err
	}
	blockSize := uint64(stat.Bsize)
	return stat.Blocks * blockSize, stat.Bavail * blockSize, nil
}
