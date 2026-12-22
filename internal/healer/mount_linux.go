//go:build linux

package healer

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"
)

// fsImmutableFL is FS_IMMUTABLE_FL from linux/fs.h, which x/sys does not export.
const fsImmutableFL = 0x10

// stat reports whether path is the root of a mount. STATX_ATTR_MOUNT_ROOT also
// catches bind mounts from the same filesystem, which comparing st_dev with the
// parent would miss.
func stat(path string) (mountRoot bool, err error) {
	return statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW)
}

// statx always asks the filesystem, as a dead FUSE mount answers from its cached
// attributes otherwise.

func statx(dirfd int, path string, flags int) (mountRoot bool, err error) {
	var st unix.Statx_t
	if err := unix.Statx(dirfd, path, flags|unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &st); err != nil {
		return false, err
	}
	if st.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT == 0 {
		return false, errors.New("kernel does not report STATX_ATTR_MOUNT_ROOT (needs 5.8+)")
	}
	return st.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0, nil
}

// statInRoot is stat for path as the process pid sees it. Symlinks resolve
// inside its root, so one in the image cannot lead out to the healer.
func statInRoot(pid int, path string) (mountRoot bool, err error) {
	root, err := unix.Open(fmt.Sprintf("/proc/%d/root", pid), unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return false, fmt.Errorf("%w: %w", errNoRoot, err)
	}
	defer unix.Close(root)
	// O_PATH does not call into the filesystem, so a dead mount only fails the statx.
	fd, err := unix.Openat2(root, path, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_CLOEXEC, Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return false, err
	}
	defer unix.Close(fd)
	return statx(fd, "", unix.AT_EMPTY_PATH)
}

// detach lazily unmounts everything stacked on path.
func detach(path string) error {
	for {
		err := unix.Unmount(path, unix.MNT_DETACH)
		if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// changeImmutable sets or clears FS_IMMUTABLE_FL on the directory underneath
// whatever is mounted on path. A non-recursive clone of the parent mount shows
// that directory without the mounts on top, and never touches a hung mount.
// A missing path is not an error: there is nothing left to guard. changed tells
// whether the flag was different before.
func changeImmutable(path string, on bool) (changed bool, err error) {
	tree, err := unix.OpenTree(unix.AT_FDCWD, filepath.Dir(path), unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer unix.Close(tree)
	fd, err := unix.Openat(tree, filepath.Base(path), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer unix.Close(fd)
	flags, err := unix.IoctlGetUint32(fd, unix.FS_IOC_GETFLAGS)
	if err != nil {
		return false, err
	}
	want := flags &^ fsImmutableFL
	if on {
		want |= fsImmutableFL
	}
	if want == flags {
		return false, nil
	}
	return true, unix.IoctlSetPointerInt(fd, unix.FS_IOC_SETFLAGS, int(want))
}

// setImmutable is changeImmutable without the report.
func setImmutable(path string, on bool) error {
	_, err := changeImmutable(path, on)
	return err
}

// mountPoints lists every mount point of the mount table, read without touching
// any mounted filesystem, so a hung mount cannot block it.
func mountPoints() (map[string]bool, error) {
	// thread-self for the same reason as in stagingBinds.
	infos, err := readMountinfo("/proc/thread-self")
	if err != nil {
		return nil, err
	}
	points := make(map[string]bool, len(infos))
	for _, m := range infos {
		points[m.point] = true
	}
	return points, nil
}

// stagingBinds lists the mount points whose top mount is a bind of a bare
// staging directory: published while the staging mount was gone, so what is
// written there lands on the node disk. A bind of a live staging mount shows
// the root of the staged filesystem instead.
func stagingBinds() (map[string]bool, error) {
	// Not /proc/self: that is the main thread, which swapMounts may have left in
	// the namespace of a container.
	infos, err := readMountinfo("/proc/thread-self")
	if err != nil {
		return nil, err
	}
	binds := map[string]bool{}
	for _, m := range infos {
		// The kernel marks the root of a bind of a directory that was removed.
		root := strings.TrimSuffix(m.root, "//deleted")
		binds[m.point] = strings.Contains(root, "/plugins/kubernetes.io/csi/") && strings.HasSuffix(root, "/globalmount")
	}
	return binds, nil
}

// watchMounts signals on the returned channel whenever the mount table changes,
// coalescing changes that arrive faster than they are received.
func watchMounts(ctx context.Context) <-chan struct{} {
	ch := make(chan struct{}, 1)
	// thread-self for the same reason as in stagingBinds.
	// A raw fd keeps the file out of the Go netpoller, whose epoll would
	// consume the POLLPRI edge before unix.Poll sees it.
	fd, err := unix.Open("/proc/thread-self/mountinfo", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		klog.Warningf("watching mounts, checking only every interval: %v", err)
		return nil
	}
	go func() {
		defer unix.Close(fd)
		buf := make([]byte, 64<<10)
		for ctx.Err() == nil {
			// Reading to the end arms the next POLLPRI.
			for {
				if n, err := unix.Read(fd, buf); n == 0 || err != nil {
					break
				}
			}
			if _, err := unix.Seek(fd, 0, 0); err != nil {
				klog.Warningf("watching mounts: %v", err)
				return
			}
			fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLPRI}}
			// The timeout only lets the loop notice ctx.
			if n, err := unix.Poll(fds, 1000); err != nil && !errors.Is(err, unix.EINTR) {
				klog.Warningf("watching mounts: %v", err)
				return
			} else if n > 0 && fds[0].Revents&unix.POLLPRI != 0 {
				select {
				case ch <- struct{}{}:
				default:
				}
			}
		}
	}()
	return ch
}
