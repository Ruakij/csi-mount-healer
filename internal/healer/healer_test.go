package healer

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
)

func TestDeadReason(t *testing.T) {
	running := corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{
		{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	}}
	creating := corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{
		{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}},
	}}
	crashing := corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{
		{RestartCount: 3, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerError"}}},
	}}
	terminating := metav1.Now()

	tests := []struct {
		name     string
		status   corev1.PodStatus
		deleting bool
		mounted  bool
		err      error
		dead     bool
	}{
		{name: "healthy", status: running, mounted: true},
		{name: "transport endpoint not connected", status: running, err: syscall.ENOTCONN, dead: true},
		{name: "hung", status: running, err: errHung, dead: true},
		{name: "unmounted while running", status: running, dead: true},
		{name: "unmounted after restarts", status: crashing, dead: true},
		{name: "unmounted before containers start", status: creating},
		{name: "unmounted while terminating", status: running, deleting: true},
		{name: "unmounted after success", status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
		{name: "broken while terminating", status: running, deleting: true, err: syscall.ESTALE, dead: true},
		{name: "missing", status: running, err: fs.ErrNotExist},
		{name: "missing, wrapped", status: running, err: &fs.PathError{Op: "statx", Err: syscall.ENOENT}},
		{name: "other error", status: creating, err: errors.New("boom"), dead: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &corev1.Pod{Status: tt.status}
			if tt.deleting {
				pod.DeletionTimestamp = &terminating
			}
			if got := deadReason(pod, tt.mounted, tt.err); (got != "") != tt.dead {
				t.Errorf("deadReason = %q, want dead %v", got, tt.dead)
			}
		})
	}
}

func TestSelected(t *testing.T) {
	dir := t.TempDir()
	data, _ := json.Marshal(volData{DriverName: "csi.moosefs.com"})
	if err := os.WriteFile(filepath.Join(dir, "vol_data.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	v := volume{dir: dir}
	pod := testPod()
	pod.Labels = map[string]string{"app": "db", "namespace": "shadowed"}

	tests := []struct {
		selector string
		want     bool
	}{
		{"", true},
		{"driver=csi.moosefs.com", true},
		{"driver in (seaweedfs-csi-driver)", false},
		{"namespace=ns", true},
		{"namespace notin (ns)", false},
		{"app=db,driver=csi.moosefs.com,namespace=ns", true},
		{"app=db,driver=other", false},
		{"!csi-mount-healer/skip", true},
	}
	for _, tt := range tests {
		sel, err := labels.Parse(tt.selector)
		if err != nil {
			t.Fatal(err)
		}
		h, err := New(Config{NodeName: "n", Strikes: 1, Guard: GuardOff, Selector: sel})
		if err != nil {
			t.Fatal(err)
		}
		if got := h.selected(pod, v); got != tt.want {
			t.Errorf("%q: selected = %v, want %v", tt.selector, got, tt.want)
		}
	}

	// Without vol_data.json the driver is unknown.
	sel, _ := labels.Parse("driver")
	h, _ := New(Config{NodeName: "n", Strikes: 1, Guard: GuardOff, Selector: sel})
	if h.selected(pod, volume{dir: t.TempDir()}) {
		t.Error("volume without vol_data.json matched a driver selector")
	}
}

// A failed remount heals again at the next check until its attempts are used
// up, counted per class: a driver that is not registered, and one reached that
// cannot remount, here for want of vol_data.json.
func TestHealAttempts(t *testing.T) {
	tests := []struct {
		name     string
		down     bool
		attempts int
		// heals is how many heals fail before the pod is deleted, 0 for never.
		heals int
	}{
		{name: "driver down, never escalated", down: true, attempts: 0},
		{name: "driver down, escalated at once", down: true, attempts: 1, heals: 1},
		{name: "driver down, escalated at the second heal", down: true, attempts: 2, heals: 2},
		{name: "remount failed, never escalated", attempts: 0},
		{name: "remount failed, escalated at the third heal", attempts: 3, heals: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			pod := testPod()
			pod.Spec.RestartPolicy = corev1.RestartPolicyAlways
			pod.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "app"}}
			dir := filepath.Join(root, "pods", string(pod.UID), "volumes", "kubernetes.io~csi", "pv-1")
			if err := os.MkdirAll(dir, 0o750); err != nil {
				t.Fatal(err)
			}
			if tt.down {
				data, _ := json.Marshal(volData{SpecVolID: "pv-1", VolumeHandle: "h", DriverName: "d"})
				if err := os.WriteFile(filepath.Join(dir, "vol_data.json"), data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			client := fake.NewClientset(pod)
			events := record.NewFakeRecorder(20)
			cfg := Config{KubeletRoot: root, KubeClient: client, RemountAttempts: tt.attempts, DriverDownAttempts: tt.attempts}
			h := &Healer{cfg: cfg, events: events, failed: map[types.UID]int{}}
			if err := h.cfg.Tiers.Set("live,restart,delete"); err != nil {
				t.Fatal(err)
			}

			retry, want := "RemountFailed", []string{}
			if tt.down {
				retry = "DriverDown"
			}
			for i := 1; i <= 4; i++ {
				h.down = map[string]error{}
				healed := h.heal(context.Background(), pod, &podDue{dead: []volume{{podUID: pod.UID, dir: dir, target: filepath.Join(dir, "mount")}}})
				if escalated := i == tt.heals; healed != escalated {
					t.Fatalf("heal %d: healed = %v, want %v", i, healed, escalated)
				}
				if i == tt.heals {
					// The live and restart tiers both need the remount.
					want = append(want, "TierFailed", "TierFailed", "DeletingPod")
					break
				}
				want = append(want, retry)
			}
			close(events.Events)
			var got []string
			for e := range events.Events {
				got = append(got, strings.Fields(e)[1])
			}
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Errorf("events %v, want %v", got, want)
			}
			_, err := client.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
			if deleted := err != nil; deleted != (tt.heals > 0) {
				t.Errorf("pod deleted = %v, want %v", deleted, tt.heals > 0)
			}
		})
	}
}

// deadHealer is a healer with one volume of pod, which is dead and one strike
// short of a heal. Its remount fails for lack of a vol_data.json.
func deadHealer(t *testing.T, pod *corev1.Pod, cfg Config) (*Healer, *fake.Clientset, volume) {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "pods", string(pod.UID), "volumes", "kubernetes.io~csi", "pv-1")
	v := volume{podUID: pod.UID, dir: dir, target: filepath.Join(dir, "mount")}
	if err := os.MkdirAll(v.target, 0o750); err != nil {
		t.Fatal(err)
	}
	client := fake.NewClientset(pod)
	cfg.NodeName, cfg.KubeletRoot, cfg.KubeClient, cfg.Guard = "n", root, client, GuardOff
	cfg.Interval, cfg.Strikes, cfg.StatTimeout = time.Minute, 3, time.Second
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.cfg.Tiers.Set("live,restart,delete"); err != nil {
		t.Fatal(err)
	}
	h.events = record.NewFakeRecorder(100)
	h.pods = cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{uidIndex: indexByUID})
	if err := h.pods.Add(pod); err != nil {
		t.Fatal(err)
	}
	h.prober.stat = func(string) (bool, error) { return false, syscall.ENOTCONN }
	h.strikes[v.target] = strike{n: 2, first: time.Now().Add(-time.Hour), at: time.Now().Add(-time.Minute)}
	return h, client, v
}

// ownedPod is a running pod that the restart and delete tiers apply to.
func ownedPod() *corev1.Pod {
	pod := runningPod()
	pod.Spec.RestartPolicy = corev1.RestartPolicyAlways
	pod.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "app"}}
	return pod
}

func podDeletes(c *fake.Clientset) (opts []metav1.DeleteOptions) {
	for _, a := range c.Actions() {
		if d, ok := a.(k8stesting.DeleteAction); ok {
			opts = append(opts, d.GetDeleteOptions())
		}
	}
	return opts
}

// A check between two heals, as a change of the mount table triggers one, leaves
// the count of failed remounts.
func TestRemountAttemptsSurviveExtraChecks(t *testing.T) {
	h, client, v := deadHealer(t, ownedPod(), Config{RemountAttempts: 3})
	for heal := 1; heal <= 3; heal++ {
		if n := len(podDeletes(client)); n != 0 {
			t.Fatalf("pod deleted before heal %d", heal)
		}
		h.scan(context.Background())
		h.scan(context.Background())
		s := h.strikes[v.target]
		s.at = s.at.Add(-time.Minute)
		h.strikes[v.target] = s
	}
	if len(podDeletes(client)) == 0 {
		t.Error("pod not deleted after 3 failed remounts")
	}
}

// A terminating pod is only force deleted once its grace period is over, with a
// margin for a node clock ahead of the API server.
func TestForceDeleteAfterGracePeriod(t *testing.T) {
	for _, tt := range []struct {
		left    time.Duration
		deletes int
	}{{time.Hour, 0}, {-time.Second, 0}, {-20 * time.Second, 0}, {-time.Minute, 1}} {
		pod := ownedPod()
		end := metav1.NewTime(time.Now().Add(tt.left))
		pod.DeletionTimestamp = &end
		h, client, _ := deadHealer(t, pod, Config{ForceDelete: true})
		h.scan(context.Background())
		deletes := podDeletes(client)
		if len(deletes) != tt.deletes {
			t.Errorf("%v of the grace period left: %d deletes, want %d", tt.left, len(deletes), tt.deletes)
		}
		for _, d := range deletes {
			if d.GracePeriodSeconds == nil || *d.GracePeriodSeconds != 0 {
				t.Errorf("not force deleted: %v", d)
			}
		}
	}
}

// The dead mount of a finished pod is left alone, unless the pod is terminating.
func TestScanFinishedPods(t *testing.T) {
	for _, tt := range []struct {
		name           string
		phase          corev1.PodPhase
		terminating    bool
		remounts, dels int
	}{
		{name: "running", phase: corev1.PodRunning, remounts: 1, dels: 1},
		{name: "succeeded", phase: corev1.PodSucceeded},
		{name: "failed", phase: corev1.PodFailed},
		{name: "succeeded and terminating", phase: corev1.PodSucceeded, terminating: true, dels: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pod := ownedPod()
			pod.Status.Phase = tt.phase
			if tt.terminating {
				end := metav1.NewTime(time.Now().Add(-time.Minute))
				pod.DeletionTimestamp = &end
			}
			h, client, _ := deadHealer(t, pod, Config{ForceDelete: true, RemountAttempts: 1})
			h.scan(context.Background())
			if got := int(h.metrics.remountFailed.Load()); got != tt.remounts {
				t.Errorf("remounts = %d, want %d", got, tt.remounts)
			}
			if got := len(podDeletes(client)); got != tt.dels {
				t.Errorf("deletes = %d, want %d", got, tt.dels)
			}
			if tt.remounts+tt.dels == 0 && len(h.strikes)+len(h.failed) != 0 {
				t.Errorf("strikes %v and failed remounts %v kept", h.strikes, h.failed)
			}
		})
	}
}

// A scan cut short by the shutdown probes no further mount, so the guards are
// released in time.
func TestScanStopsAtShutdown(t *testing.T) {
	h, _, v := deadHealer(t, ownedPod(), Config{})
	if err := os.MkdirAll(filepath.Join(filepath.Dir(filepath.Dir(v.target)), "pv-2", "mount"), 0o750); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	probes := 0
	h.prober.stat = func(string) (bool, error) {
		probes++
		cancel()
		return false, syscall.ENOTCONN
	}
	h.scan(ctx)
	if probes != 1 {
		t.Errorf("%d probes after the shutdown began, want the one under way only", probes)
	}
}

// A target that is missing after a failed remount is healed again, which without
// that mark counts as not published.
func TestScanTargetRemovedAfterFailedRemount(t *testing.T) {
	for _, torn := range []bool{false, true} {
		h, _, v := deadHealer(t, ownedPod(), Config{})
		h.prober.stat = func(string) (bool, error) { return false, fs.ErrNotExist }
		h.unmounted[v.target] = torn
		h.scan(context.Background())
		if healed := h.metrics.remountFailed.Load() == 1; healed != torn {
			t.Errorf("torn down %v: remounted %v", torn, healed)
		}
	}
}

func TestEveryRechecks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := make(chan struct{})
	runs := make(chan bool, 10)
	recheck := true
	go every(ctx, time.Hour, 50*time.Millisecond, wake, func() bool {
		runs <- recheck
		r := recheck
		recheck = false
		return r
	})
	wake <- struct{}{}
	if r := <-runs; !r {
		t.Fatal("first run did not ask for a recheck")
	}
	select {
	case <-runs:
	case <-time.After(time.Second):
		t.Fatal("no recheck after settle")
	}
	time.Sleep(200 * time.Millisecond)
	if len(runs) != 0 {
		t.Fatalf("%d runs without a wake or recheck", len(runs))
	}
}

func TestStrikeSpacing(t *testing.T) {
	h := &Healer{cfg: Config{Interval: time.Minute}, strikes: map[string]strike{}}
	now := time.Now()
	steps := []struct {
		after time.Duration
		want  int
	}{
		{0, 0},
		{time.Second, 0},
		{settle, 1},
		{20 * time.Second, 1},
		{time.Minute + settle, 2},
		{time.Minute + 29*time.Second, 2},
		{2*time.Minute + settle, 3},
	}
	for _, s := range steps {
		if got := h.strike("t", now.Add(s.after)); got != s.want {
			t.Errorf("after %v: %d strikes, want %d", s.after, got, s.want)
		}
	}
}
