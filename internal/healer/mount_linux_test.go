//go:build linux && mounttest

package healer

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	registerapi "k8s.io/kubelet/pkg/apis/pluginregistration/v1"
)

func mountTmpfs(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("tmpfs", path, "tmpfs", 0, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = detach(path) })
}

func mustStat(t *testing.T, path string) bool {
	t.Helper()
	mounted, err := stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return mounted
}

func TestStat(t *testing.T) {
	root := t.TempDir()
	plain := filepath.Join(root, "plain")
	if err := os.Mkdir(plain, 0o755); err != nil {
		t.Fatal(err)
	}
	if mustStat(t, plain) {
		t.Error("plain directory reported as mounted")
	}

	fsRoot := filepath.Join(root, "tmpfs")
	mountTmpfs(t, fsRoot)
	if !mustStat(t, fsRoot) {
		t.Error("tmpfs not reported as mounted")
	}

	// A bind from the same filesystem shares st_dev with its parent.
	bind := filepath.Join(fsRoot, "bind")
	src := filepath.Join(fsRoot, "src")
	for _, d := range []string{bind, src} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Mount(src, bind, "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	if !mustStat(t, bind) {
		t.Error("same-filesystem bind not reported as mounted")
	}

	// Stacked mounts all go.
	if err := unix.Mount("tmpfs", bind, "tmpfs", 0, ""); err != nil {
		t.Fatal(err)
	}
	if err := detach(bind); err != nil {
		t.Fatal(err)
	}
	if mustStat(t, bind) {
		t.Error("still mounted after detach")
	}
	if err := detach(filepath.Join(root, "missing")); err != nil {
		t.Errorf("detach of a missing path: %v", err)
	}
}

// mountFUSE mounts a FUSE filesystem that answers for its root, with attributes
// that stay valid for an hour, and never answers a lookup. The returned function
// ends the server, which leaves the mount dead.
func mountFUSE(t *testing.T, path string) (kill func()) {
	t.Helper()
	if err := os.MkdirAll(path, 0o750); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open("/dev/fuse", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("test", path, "fuse", 0, fmt.Sprintf("fd=%d,rootmode=40000,user_id=0,group_id=0", fd)); err != nil {
		t.Fatal(err)
	}
	var stop atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Closing the device aborts the connection, with its pending requests.
		defer unix.Close(fd)
		le, buf := binary.LittleEndian, make([]byte, 1<<20)
		for !stop.Load() {
			if n, _ := unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}, 20); n <= 0 {
				continue
			}
			// struct fuse_in_header: the opcode at 4, the request ID at 8.
			if n, err := unix.Read(fd, buf); err != nil || n < 40 {
				continue
			}
			var body []byte
			errno := int32(0)
			switch le.Uint32(buf[4:]) {
			case 1, 2, 36, 42: // LOOKUP hangs, FORGET and INTERRUPT have no reply
				continue
			case 26: // INIT
				body = make([]byte, 64)
				le.PutUint32(body[0:], 7)
				le.PutUint32(body[4:], 31)
				le.PutUint32(body[20:], 4096) // max_write
			case 3: // GETATTR
				body = make([]byte, 104)
				le.PutUint64(body[0:], 3600) // attr_valid
				le.PutUint64(body[16:], 1)   // inode
				le.PutUint32(body[76:], unix.S_IFDIR|0o755)
				le.PutUint32(body[80:], 2) // nlink
			default:
				errno = -int32(unix.ENOSYS)
			}
			out := make([]byte, 16, 16+len(body))
			le.PutUint32(out[0:], uint32(16+len(body)))
			le.PutUint32(out[4:], uint32(errno))
			copy(out[8:], buf[8:16])
			_, _ = unix.Write(fd, append(out, body...))
		}
	}()
	kill = sync.OnceFunc(func() { stop.Store(true); <-done })
	t.Cleanup(func() { kill(); _ = detach(path) })
	return kill
}

func TestStatDeadWithCachedAttributes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")
	kill := mountFUSE(t, path)
	if !mustStat(t, path) {
		t.Fatal("FUSE mount not reported as mounted")
	}
	kill()
	if mounted, err := stat(path); !errors.Is(err, unix.ENOTCONN) {
		t.Errorf("stat of the dead mount = %v, %v; want ENOTCONN", mounted, err)
	}
}

func TestGuard(t *testing.T) {
	target := filepath.Join(t.TempDir(), "mount")
	// No access for the healer without DAC capabilities, as a directory a container
	// chowned to its own user.
	if err := os.Mkdir(target, 0); err != nil {
		t.Fatal(err)
	}
	mountTmpfs(t, target)

	if err := setImmutable(target, true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = setImmutable(target, false) })
	if err := os.WriteFile(filepath.Join(target, "on-mount"), nil, 0o644); err != nil {
		t.Fatalf("the mount itself must stay writable: %v", err)
	}

	if err := detach(target); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "on-disk"), nil, 0o644); !errors.Is(err, unix.EPERM) {
		t.Fatalf("write underneath a guarded mount: got %v, want EPERM", err)
	}
	if err := os.Remove(target); !errors.Is(err, unix.EPERM) {
		t.Fatalf("removing a guarded directory: got %v, want EPERM", err)
	}

	if err := setImmutable(target, false); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "on-disk"), nil, 0o644); err != nil {
		t.Fatalf("write after release: %v", err)
	}
	if err := setImmutable(filepath.Join(target, "missing", "mount"), true); err != nil {
		t.Errorf("guarding a missing path: %v", err)
	}
}

// fakeDriver stages a tmpfs and publishes it by bind mount, removing the target
// on unpublish as real drivers do.
type fakeDriver struct {
	csi.UnimplementedNodeServer
	registerapi.UnimplementedRegistrationServer
	name, endpoint string
	published      *csi.NodePublishVolumeRequest
	// publishErr fails the publish when set.
	publishErr error
	// below is the directory in the staging directory the volume is staged on.
	below      string
	unstaged   int
	unstageErr error
	// unpublishing runs as an unpublish begins.
	unpublishing func()
	// publishHangs makes a publish wait until the caller gives up.
	publishHangs bool
	// publishing runs as a publish begins, which then gives the caller time to
	// give up on it.
	publishing func()
}

func (d *fakeDriver) GetInfo(context.Context, *registerapi.InfoRequest) (*registerapi.PluginInfo, error) {
	return &registerapi.PluginInfo{Type: registerapi.CSIPlugin, Name: d.name, Endpoint: d.endpoint}, nil
}

func (d *fakeDriver) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{Capabilities: []*csi.NodeServiceCapability{{
		Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME}},
	}}}, nil
}

func (d *fakeDriver) NodeStageVolume(_ context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	dir := filepath.Join(req.StagingTargetPath, d.below)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	return &csi.NodeStageVolumeResponse{}, unix.Mount("tmpfs", dir, "tmpfs", 0, "")
}

func (d *fakeDriver) NodeUnstageVolume(_ context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	d.unstaged++
	if d.unstageErr != nil {
		return nil, d.unstageErr
	}
	return &csi.NodeUnstageVolumeResponse{}, unix.Unmount(filepath.Join(req.StagingTargetPath, d.below), 0)
}

func (d *fakeDriver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	d.published = req
	if d.publishing != nil {
		d.publishing()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	if d.publishHangs {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if d.publishErr != nil {
		return nil, d.publishErr
	}
	if err := os.MkdirAll(req.TargetPath, 0o750); err != nil {
		return nil, err
	}
	return &csi.NodePublishVolumeResponse{}, unix.Mount(filepath.Join(req.StagingTargetPath, d.below), req.TargetPath, "", unix.MS_BIND, "")
}

func (d *fakeDriver) NodeUnpublishVolume(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if d.unpublishing != nil {
		d.unpublishing()
	}
	_ = unix.Unmount(req.TargetPath, 0)
	return &csi.NodeUnpublishVolumeResponse{}, os.Remove(req.TargetPath)
}

func serve(t *testing.T, sock string, register func(*grpc.Server)) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(sock), 0o755); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	register(s)
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
}

// remountTest is a publish whose mount is gone, with a subPath bind into it and
// a fake driver to mount it again.
type remountTest struct {
	h                *Healer
	d                *fakeDriver
	pod              *corev1.Pod
	v                volume
	staging, subpath string
}

func newRemountTest(t *testing.T, guard GuardMode) *remountTest {
	root := t.TempDir()
	pod := testPod()
	pod.Spec.RestartPolicy = corev1.RestartPolicyAlways
	pv := testPV("data-app-0", corev1.ReadWriteOnce)
	dir := filepath.Join(root, "pods", string(pod.UID), "volumes", "kubernetes.io~csi", pv.Name)
	v := volume{podUID: pod.UID, dir: dir, target: filepath.Join(dir, "mount")}

	// A publish whose mount is gone, and a subPath bind into it.
	if err := os.MkdirAll(v.target, 0o750); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(volData{SpecVolID: pv.Name, VolumeHandle: "h", DriverName: "d", NodeName: "n", LifecycleMode: "Persistent"})
	if err := os.WriteFile(filepath.Join(dir, "vol_data.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	subpath := filepath.Join(root, "pods", string(pod.UID), "volume-subpaths", pv.Name, "app", "0")
	mountTmpfs(t, subpath)
	staging := stagingPath(root, "d", "h")
	if err := os.MkdirAll(staging, 0o750); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = setImmutable(v.target, false)
		_ = setImmutable(staging, false)
		_ = detach(v.target)
		_ = detach(staging)
	})

	d := &fakeDriver{name: "d", endpoint: filepath.Join(root, "plugins", "d", "csi.sock")}
	serve(t, d.endpoint, func(s *grpc.Server) { csi.RegisterNodeServer(s, d) })
	serve(t, filepath.Join(root, "plugins_registry", "d-reg.sock"), func(s *grpc.Server) { registerapi.RegisterRegistrationServer(s, d) })

	client := fake.NewClientset(pv, &storagev1.CSIDriver{
		ObjectMeta: metav1.ObjectMeta{Name: "d"},
		Spec:       storagev1.CSIDriverSpec{AttachRequired: ptr(false)},
	})
	h, err := New(Config{NodeName: "n", KubeletRoot: root, Strikes: 1, StatTimeout: 5 * time.Second, Guard: guard, GuardStage: true, KubeClient: client})
	if err != nil {
		t.Fatal(err)
	}
	return &remountTest{h: h, d: d, pod: pod, v: v, staging: staging, subpath: subpath}
}

func TestRemount(t *testing.T) {
	r := newRemountTest(t, GuardAlways)
	h, d, pod, v, staging, subpath := r.h, r.d, r.pod, r.v, r.staging, r.subpath

	name, err := h.remount(context.Background(), pod, v)
	if err != nil {
		t.Fatal(err)
	}
	if name != "data" {
		t.Errorf("pod volume = %q, want data", name)
	}
	if !mustStat(t, staging) || !mustStat(t, v.target) {
		t.Fatal("staging or target not mounted after remount")
	}
	if d.published.StagingTargetPath != staging || !d.published.Readonly {
		t.Errorf("publish request = %+v", d.published)
	}
	if mustStat(t, subpath) {
		t.Error("stale subPath bind still mounted")
	}

	// The guard is in place underneath the new mount.
	if err := detach(v.target); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(v.target, "x"), nil, 0o644); !errors.Is(err, unix.EPERM) {
		t.Errorf("write underneath the remounted volume: got %v, want EPERM", err)
	}
	if err := detach(staging); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "x"), nil, 0o644); !errors.Is(err, unix.EPERM) {
		t.Errorf("write underneath the restaged volume: got %v, want EPERM", err)
	}

	// Both guards go once the pod stops.
	pod.DeletionTimestamp = &metav1.Time{}
	h.pods = cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{uidIndex: indexByUID})
	if err := h.pods.Add(pod); err != nil {
		t.Fatal(err)
	}
	h.sweep(context.Background(), string(pod.UID))
	for _, p := range []string{v.target, staging} {
		if err := os.WriteFile(filepath.Join(p, "x"), nil, 0o644); err != nil {
			t.Errorf("write underneath %s after the pod stopped: %v", p, err)
		}
	}
}

// A container is healed for the volume remounted before another one failed,
// whose dead mount it still holds.
func TestHealPartialRemount(t *testing.T) {
	r := newRemountTest(t, GuardOff)
	r.h.cfg.GuardStage = false
	r.pod.Status = runningPod().Status
	r.pod.Spec.Containers = []corev1.Container{{Name: "app", VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}}}
	cri := &fakeCRI{}
	cri.containers = []*runtimeapi.Container{cri.container("app-1", string(r.pod.UID), "app")}
	r.h.cfg.CRIEndpoint = serveCRI(t, cri)
	if err := r.h.cfg.Tiers.Set("restart"); err != nil {
		t.Fatal(err)
	}
	r.h.events = record.NewFakeRecorder(100)
	bad := volume{podUID: r.pod.UID, dir: filepath.Join(filepath.Dir(r.v.dir), "bad")}
	bad.target = filepath.Join(bad.dir, "mount")

	if r.h.heal(context.Background(), r.pod, &podDue{dead: []volume{r.v, bad}, containers: containerVolumes{}}) {
		t.Error("healed though a remount failed")
	}
	if want := []string{"app-1"}; !slices.Equal(cri.stopped, want) {
		t.Errorf("stopped containers %v, want %v", cri.stopped, want)
	}
}

// With the guards off no flag is touched, which some filesystems do not support.
func TestRemountGuardsOff(t *testing.T) {
	r := newRemountTest(t, GuardOff)
	r.h.cfg.GuardStage = false
	r.h.changeGuard = func(path string, on bool) (bool, error) {
		t.Errorf("guard of %s set to %v", path, on)
		return false, nil
	}
	if _, err := r.h.remount(context.Background(), r.pod, r.v); err != nil {
		t.Fatal(err)
	}
}

// A volume staged below the staging directory is live for other pods, so it is
// published from as it is.
func TestRemountStagedBelow(t *testing.T) {
	r := newRemountTest(t, GuardAlways)
	r.d.below = "h"
	mountTmpfs(t, filepath.Join(r.staging, "h"))

	if _, err := r.h.remount(context.Background(), r.pod, r.v); err != nil {
		t.Fatal(err)
	}
	if r.d.unstaged != 0 {
		t.Errorf("live staging unstaged %d times", r.d.unstaged)
	}
	if !mustStat(t, r.v.target) {
		t.Error("target not mounted after remount")
	}
}

// A dead mount below the staging directory that the driver cannot unstage is
// detached before the volume is staged again.
func TestRemountRestagesBelow(t *testing.T) {
	r := newRemountTest(t, GuardAlways)
	r.d.below, r.d.unstageErr = "h", errors.New("driver broke")
	sub := filepath.Join(r.staging, "h")
	mountFUSE(t, sub)()

	if _, err := r.h.remount(context.Background(), r.pod, r.v); err != nil {
		t.Fatal(err)
	}
	if !mustStat(t, sub) || !mustStat(t, r.v.target) {
		t.Error("staging or target not mounted after remount")
	}
}

// deadlineNode records the deadlines of the staging calls and fails the stage.
type deadlineNode struct {
	csi.NodeClient
	unstage, stage time.Time
}

func (n *deadlineNode) NodeUnstageVolume(ctx context.Context, _ *csi.NodeUnstageVolumeRequest, _ ...grpc.CallOption) (*csi.NodeUnstageVolumeResponse, error) {
	n.unstage, _ = ctx.Deadline()
	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (n *deadlineNode) NodeStageVolume(ctx context.Context, _ *csi.NodeStageVolumeRequest, _ ...grpc.CallOption) (*csi.NodeStageVolumeResponse, error) {
	n.stage, _ = ctx.Deadline()
	return nil, errors.New("driver broke")
}

// An unstage that takes long leaves the stage its full time.
func TestRestageTimeouts(t *testing.T) {
	h := &Healer{prober: newProber(time.Second), mountPoints: mountPoints}
	node := &deadlineNode{}
	req := &csi.NodeStageVolumeRequest{StagingTargetPath: filepath.Join(t.TempDir(), "globalmount")}
	if err := h.restage(context.Background(), node, req); err == nil {
		t.Fatal("restage succeeded though the stage failed")
	}
	if !node.stage.After(node.unstage) {
		t.Errorf("stage deadline %v, want its own, after the unstage deadline %v", node.stage, node.unstage)
	}
}

// A publish that fails leaves the torn down target guarded, marked for the
// sweep to keep guarded, and counted. The next remount publishes onto the guarded
// directory, which an immutable directory allows as a mount point.
func TestRemountPublishFails(t *testing.T) {
	for _, guard := range []GuardMode{GuardAlways, GuardRemount} {
		t.Run(string(guard), func(t *testing.T) {
			r := newRemountTest(t, guard)
			h, v := r.h, r.v
			r.pod.Status = runningPod().Status
			h.pods = cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{uidIndex: indexByUID})
			if err := h.pods.Add(r.pod); err != nil {
				t.Fatal(err)
			}
			writable := func() error {
				err := os.WriteFile(filepath.Join(v.target, "x"), nil, 0o644)
				_ = os.Remove(filepath.Join(v.target, "x"))
				return err
			}

			r.d.publishErr = errors.New("driver broke")
			if _, err := h.remount(context.Background(), r.pod, v); err == nil {
				t.Fatal("remount succeeded though the publish failed")
			}
			if mustStat(t, v.target) {
				t.Fatal("target mounted after the failed publish")
			}
			if err := writable(); !errors.Is(err, unix.EPERM) {
				t.Errorf("write to the target after the failed publish: got %v, want EPERM", err)
			}
			if !h.unmounted[v.target] {
				t.Error("target not marked unmounted")
			}
			if got := h.metrics.remountFailed.Load(); got != 1 {
				t.Errorf("failed remounts = %d, want 1", got)
			}

			// The sweep keeps it guarded, whatever the mode, and finds nothing unguarded.
			h.sweep(context.Background(), "*")
			if err := writable(); !errors.Is(err, unix.EPERM) {
				t.Errorf("write to the target after a sweep: got %v, want EPERM", err)
			}
			if got := h.metrics.unguarded.Load(); got != 0 {
				t.Errorf("unguarded targets found = %d, want 0", got)
			}

			// A guard lost since is set again and counted.
			if err := setImmutable(v.target, false); err != nil {
				t.Fatal(err)
			}
			h.sweep(context.Background(), "*")
			if err := writable(); !errors.Is(err, unix.EPERM) {
				t.Errorf("write to the target after the guard was lost: got %v, want EPERM", err)
			}
			if got := h.metrics.unguarded.Load(); got != 1 {
				t.Errorf("unguarded targets found = %d, want 1", got)
			}

			// A running pod's target with nothing mounted is guarded without any failed remount.
			delete(h.unmounted, v.target)
			if err := setImmutable(v.target, false); err != nil {
				t.Fatal(err)
			}
			h.sweep(context.Background(), "*")
			if err := writable(); !errors.Is(err, unix.EPERM) {
				t.Errorf("write to a target of a running pod with nothing mounted: got %v, want EPERM", err)
			}
			if got := h.metrics.unguarded.Load(); got != 2 {
				t.Errorf("unguarded targets found = %d, want 2", got)
			}

			r.d.publishErr = nil
			if _, err := h.remount(context.Background(), r.pod, v); err != nil {
				t.Fatal(err)
			}
			if !mustStat(t, v.target) || h.unmounted[v.target] {
				t.Error("target not mounted or still marked unmounted after the retry")
			}
			if err := detach(v.target); err != nil {
				t.Fatal(err)
			}
			if err := writable(); errors.Is(err, unix.EPERM) != (guard == GuardAlways) {
				t.Errorf("write underneath the remounted volume in guard %s: %v", guard, err)
			}
		})
	}
}

// The subPath binds of a volume that is dead in one container only are detached
// for that container, as kubelet would reuse them on its restart.
func TestHealContainerDetachesSubpaths(t *testing.T) {
	c := newCopiesTest(t)
	if err := c.h.cfg.Tiers.Set("restart"); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(c.h.cfg.KubeletRoot, "pods", string(c.pod.UID), "volume-subpaths")
	gone := filepath.Join(base, "inline", "sidecar", "0")
	kept := []string{filepath.Join(base, "inline", "app", "0"), filepath.Join(base, "pv-1", "sidecar", "0")}
	for _, p := range append(kept, gone) {
		mountTmpfs(t, p)
	}

	d := &podDue{containers: containerVolumes{"sidecar": {"inline": c.inline.target}}}
	if !c.h.heal(context.Background(), c.pod, d) {
		t.Error("heal asks for another try")
	}
	if mustStat(t, gone) {
		t.Error("subPath bind of the container still mounted")
	}
	for _, p := range kept {
		if !mustStat(t, p) {
			t.Errorf("subPath bind %s detached", p)
		}
	}
	if want := []string{"side-1"}; !slices.Equal(c.cri.stopped, want) {
		t.Errorf("stopped %v, want %v", c.cri.stopped, want)
	}
}

// The kernel escapes only some white space in the mount table.
func TestMountPointsNonBreakingSpace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a\u00a0b")
	mountTmpfs(t, path)
	points, err := mountPoints()
	if err != nil {
		t.Fatal(err)
	}
	if !points[path] {
		t.Errorf("mount point %q not listed", path)
	}
}

func TestStagingBinds(t *testing.T) {
	root := t.TempDir()
	staging := stagingPath(root, "d", "h")
	bare, live := filepath.Join(root, "bare"), filepath.Join(root, "live")
	for _, d := range []string{staging, bare, live} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	// What a driver publishes while the staging mount is gone.
	if err := unix.Mount(staging, bare, "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = detach(bare) })
	mountTmpfs(t, staging)
	if err := unix.Mount(staging, live, "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = detach(live) })
	// A bind of a staging directory that was removed since, where writes fail.
	gone, removed := stagingPath(root, "d", "gone"), filepath.Join(root, "removed")
	for _, d := range []string{gone, removed} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Mount(gone, removed, "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = detach(removed) })
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}

	binds, err := stagingBinds()
	if err != nil {
		t.Fatal(err)
	}
	if !binds[bare] {
		t.Error("bind of the bare staging directory not found")
	}
	if !binds[removed] {
		t.Error("bind of the removed staging directory not found")
	}
	if binds[live] || binds[staging] {
		t.Error("bind of the live staging mount reported as bare")
	}
}

func TestWatchMounts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := watchMounts(ctx)
	expect := func(what string) {
		t.Helper()
		select {
		case <-wake:
		case <-time.After(3 * time.Second):
			t.Fatalf("no wake on %s", what)
		}
	}
	path := filepath.Join(t.TempDir(), "m")
	mountTmpfs(t, path)
	expect("mount")
	if err := detach(path); err != nil {
		t.Fatal(err)
	}
	expect("unmount")
}

// newShutdownTest is a remountTest set up for Run: a running pod whose publish
// path holds a dead FUSE mount, with a map in place of the immutable flags.
func newShutdownTest(t *testing.T) (*remountTest, map[string]bool) {
	r := newRemountTest(t, GuardAlways)
	mountTmpfs(t, r.staging)
	mountFUSE(t, r.v.target)()
	r.pod.Status, r.pod.Spec.NodeName = runningPod().Status, "n"
	r.pod.Spec.Containers = []corev1.Container{{Name: "app", VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}}}
	if _, err := r.h.cfg.KubeClient.CoreV1().Pods(r.pod.Namespace).Create(context.Background(), r.pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	r.h.cfg.GuardStage, r.h.cfg.Interval = false, 100*time.Millisecond
	if err := r.h.cfg.Tiers.Set("restart"); err != nil {
		t.Fatal(err)
	}
	guarded := map[string]bool{}
	stubNode(r.h, r.pod.UID, guarded)
	return r, guarded
}

func stubNode(h *Healer, uid types.UID, guarded map[string]bool) {
	h.readySandboxes = func(context.Context) (map[types.UID]bool, error) { return map[types.UID]bool{uid: true}, nil }
	h.changeGuard = func(path string, on bool) (bool, error) {
		changed := guarded[path] != on
		guarded[path] = on
		return changed, nil
	}
}

// runUntilDone runs h until ctx is done, and fails if Run does not return.
func runUntilDone(t *testing.T, h *Healer, ctx context.Context) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return")
	}
}

// A remount under way at shutdown finishes within its grace time. One that does
// not leaves its target guarded, though the shutdown releases every guard.
func TestShutdownDuringRemount(t *testing.T) {
	for _, hangs := range []bool{false, true} {
		t.Run(fmt.Sprintf("publish hangs %v", hangs), func(t *testing.T) {
			r, guarded := newShutdownTest(t)
			r.h.cfg.CheckContainers = true
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r.d.unpublishing, r.d.publishHangs = cancel, hangs
			if hangs {
				r.h.remountGrace = 100 * time.Millisecond
			}

			runUntilDone(t, r.h, ctx)
			if mounted, err := stat(r.v.target); mounted == hangs {
				t.Errorf("target mounted = %v, err %v", mounted, err)
			}
			if guarded[r.v.target] != hangs {
				t.Errorf("target guarded = %v after the shutdown", guarded[r.v.target])
			}
		})
	}
}

// A target that a remount tore down and could not mount again keeps its guard at
// shutdown, also when the remount failed well before it.
func TestShutdownKeepsGuardAfterFailedRemount(t *testing.T) {
	r, guarded := newShutdownTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// One attempt, so none is under way at the signal.
	r.h.cfg.RemountAttempts = 1
	r.d.publishErr = errors.New("broken")
	r.d.publishing = func() { time.AfterFunc(time.Second, cancel) }

	runUntilDone(t, r.h, ctx)
	if mustStat(t, r.v.target) || !guarded[r.v.target] {
		t.Errorf("target mounted = %v, guarded = %v", mustStat(t, r.v.target), guarded[r.v.target])
	}
}

// Without the container checks, the next run finds the containers left on a dead
// mount only while the publish path is dead or empty, so shutdown cuts a remount
// short.
func TestShutdownDuringRemountWithoutContainerChecks(t *testing.T) {
	r, guarded := newShutdownTest(t)
	cri := &fakeCRI{}
	cri.containers = []*runtimeapi.Container{cri.container("app-1", string(r.pod.UID), "app")}
	r.h.cfg.CRIEndpoint = serveCRI(t, cri)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.d.publishing = cancel

	runUntilDone(t, r.h, ctx)
	if mustStat(t, r.v.target) || !guarded[r.v.target] || len(cri.stopped) != 0 {
		t.Fatalf("target mounted = %v, guarded = %v, stopped %v", mustStat(t, r.v.target), guarded[r.v.target], cri.stopped)
	}

	next, err := New(r.h.cfg)
	if err != nil {
		t.Fatal(err)
	}
	stubNode(next, r.pod.UID, guarded)
	r.d.publishing = nil
	ctx, cancel = context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	stopped := func() []string {
		cri.mu.Lock()
		defer cri.mu.Unlock()
		return slices.Clone(cri.stopped)
	}
	go func() {
		for len(stopped()) == 0 && ctx.Err() == nil {
			time.Sleep(100 * time.Millisecond)
		}
		cancel()
	}()

	runUntilDone(t, next, ctx)
	if want := []string{"app-1"}; !slices.Equal(stopped(), want) {
		t.Errorf("stopped containers %v after the next run, want %v", stopped(), want)
	}
}

// A shutdown that begins before a remount touches anything stops it there.
func TestNoRemountAfterShutdown(t *testing.T) {
	r := newRemountTest(t, GuardAlways)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Shutdown begins while the remount looks up what it needs.
	r.h.cfg.KubeClient.(*fake.Clientset).PrependReactor("get", "csidrivers", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		cancel()
		return false, nil, nil
	})
	r.d.unpublishing = func() { t.Error("unpublished") }
	r.h.changeGuard = func(path string, on bool) (bool, error) {
		t.Errorf("guard on %s set to %v", path, on)
		return false, nil
	}
	if _, err := r.h.remount(ctx, r.pod, r.v); !errors.Is(err, context.Canceled) {
		t.Errorf("remount: %v, want it canceled", err)
	}
}
