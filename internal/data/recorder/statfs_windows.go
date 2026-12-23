package recorder

import "golang.org/x/sys/windows"

func statFS(path string) (totalBytes, availableBytes uint64, err error) {
	dir, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, 0, err
	}
	err = windows.GetDiskFreeSpaceEx(dir, &availableBytes, &totalBytes, nil)
	return totalBytes, availableBytes, err
}
