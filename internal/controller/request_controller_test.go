package controller

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
	"github.com/chrisyifanjin/wsnap/internal/workspace"
)

func requestEnv(t *testing.T, objs ...client.Object) (*RequestReconciler, client.Client) {
	t.Helper()
	volumes := map[string]*corev1.PersistentVolume{}
	for _, o := range objs {
		if pv, ok := o.(*corev1.PersistentVolume); ok {
			volumes[pv.Name] = pv
		}
	}
	for _, o := range objs {
		pvc, ok := o.(*corev1.PersistentVolumeClaim)
		if !ok || pvc.Spec.VolumeName == "" {
			continue
		}
		if pvc.UID == "" {
			pvc.UID = types.UID("uid-" + pvc.Name)
		}
		pv := volumes[pvc.Spec.VolumeName]
		if pv == nil {
			pv = &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: pvc.Spec.VolumeName}}
			volumes[pv.Name] = pv
			objs = append(objs, pv)
		}
		if pv.UID == "" {
			pv.UID = types.UID("uid-" + pv.Name)
		}
		if pv.Spec.ClaimRef == nil {
			pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name, UID: pvc.UID}
		} else if pv.Spec.ClaimRef.Namespace == pvc.Namespace && pv.Spec.ClaimRef.Name == pvc.Name && pv.Spec.ClaimRef.UID == "" {
			pv.Spec.ClaimRef.UID = pvc.UID
		}
	}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = wsnapv1.AddToScheme(scheme)
	repo := &wsnapv1.SnapshotRepository{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "repo"}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(objs, repo)...).
		WithStatusSubresource(&wsnapv1.WorkspaceSnapshot{}, &wsnapv1.WorkspaceRestore{}, &batchv1.Job{}, &wsnapv1.Workspace{}).Build()
	return &RequestReconciler{Client: c, Reader: c, Jobs: JobConfig{AgentImage: "agent:test", BrokerURL: "http://b", Audience: "wsnap"}}, c
}

func snapReq(created time.Time, phase, executor string) *wsnapv1.WorkspaceSnapshot {
	return &wsnapv1.WorkspaceSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "req", UID: "req-uid", CreationTimestamp: metav1.NewTime(created)},
		Spec:       wsnapv1.WorkspaceSnapshotSpec{WorkspaceName: "ws1"},
		Status:     wsnapv1.WorkspaceSnapshotStatus{Phase: phase, Executor: executor},
	}
}

func wsWith(volume *wsnapv1.VolumeRef, writer *wsnapv1.PodRef) *wsnapv1.Workspace {
	return &wsnapv1.Workspace{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "ws1"},
		Spec:   wsnapv1.WorkspaceSpec{RepositoryName: "repo"},
		Status: wsnapv1.WorkspaceStatus{Volume: volume, WriterPod: writer}}
}

func runningPod(name, uid string, claim string) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: name, UID: types.UID(uid)},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if claim != "" {
		p.Spec.Volumes = []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}}}
	}
	return p
}

func reconcileReq(t *testing.T, r *RequestReconciler, c client.Client) *wsnapv1.WorkspaceSnapshot {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var out wsnapv1.WorkspaceSnapshot
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "req"}, &out)
	return &out
}

var pvcVol = &wsnapv1.VolumeRef{Kind: workspace.KindPVC, ClaimName: "data", ClaimUID: "uid-data", VolumeName: "pv-1", VolumeUID: "uid-pv-1"}

func boundClaim() *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "data", UID: "uid-data"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"}}
}

func TestIdleRequestRejectsReplacedClaim(t *testing.T) {
	claim := boundClaim()
	claim.UID = "replacement-uid" // same name and PV, different object
	r, c := requestEnv(t, wsWith(pvcVol, nil), claim, snapReq(time.Now(), "", ""))
	got := reconcileReq(t, r, c)
	if got.Status.Phase != wsnapv1.SnapshotFailed {
		t.Fatalf("request phase %q: replaced claim was accepted", got.Status.Phase)
	}
	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs); err != nil || len(jobs.Items) != 0 {
		t.Fatalf("started a Job on a replacement claim: %v, %d Jobs", err, len(jobs.Items))
	}
}

func TestRequestRouting(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name      string
		objs      []client.Object
		req       *wsnapv1.WorkspaceSnapshot
		phase     string
		executor  string
		wantMover bool
	}{
		{"live writer: left for the sidecar", []client.Object{wsWith(pvcVol, &wsnapv1.PodRef{Name: "p", UID: "u"}), runningPod("p", "u", "data"), boundClaim()},
			snapReq(now, "", ""), wsnapv1.SnapshotPending, "", false},
		{"idle PVC: mover", []client.Object{wsWith(pvcVol, &wsnapv1.PodRef{Name: "gone", UID: "x"}), boundClaim()},
			snapReq(now, "", ""), wsnapv1.SnapshotRunning, "mover", true},
		{"emptyDir and no pod: nothing to snapshot", []client.Object{wsWith(&wsnapv1.VolumeRef{Kind: workspace.KindEmptyDir}, nil)},
			snapReq(now, "", ""), wsnapv1.SnapshotFailed, "", false},
		{"claim mounted by a pod without a sidecar", []client.Object{wsWith(pvcVol, nil), boundClaim(), runningPod("intruder", "i", "data")},
			snapReq(now, "", ""), wsnapv1.SnapshotFailed, "", false},
		{"claim deleted", []client.Object{wsWith(pvcVol, nil)},
			snapReq(now, "", ""), wsnapv1.SnapshotFailed, "", false},
		{"claimed by a sidecar whose pod stopped: routed again", []client.Object{wsWith(pvcVol, &wsnapv1.PodRef{Name: "gone", UID: "x"}), boundClaim()},
			snapReq(now, wsnapv1.SnapshotRunning, "sidecar"), wsnapv1.SnapshotPending, "", false},
		{"timed out", []client.Object{wsWith(pvcVol, &wsnapv1.PodRef{Name: "p", UID: "u"}), runningPod("p", "u", "data")},
			snapReq(now.Add(-RequestTimeout-time.Minute), wsnapv1.SnapshotPending, ""), wsnapv1.SnapshotFailed, "", false},
		{"workspace missing", nil, snapReq(now, "", ""), wsnapv1.SnapshotFailed, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, c := requestEnv(t, append(tc.objs, tc.req)...)
			got := reconcileReq(t, r, c)
			if got.Status.Phase != tc.phase || got.Status.Executor != tc.executor {
				t.Fatalf("phase %q executor %q (%s), want %q %q", got.Status.Phase, got.Status.Executor, got.Status.Message, tc.phase, tc.executor)
			}
			var job batchv1.Job
			err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{tc.req})}, &job)
			if tc.wantMover != (err == nil) {
				t.Fatalf("mover job exists = %v, want %v", err == nil, tc.wantMover)
			}
			if tc.wantMover {
				if job.Annotations[wsnapv1.AnnotationRequest] != "req" || job.Annotations[wsnapv1.AnnotationVolumeName] != "pv-1" {
					t.Errorf("mover annotations = %v", job.Annotations)
				}
				args := job.Spec.Template.Spec.Containers[0].Args
				if args[0] != "mover" || args[2] != "--request=req" {
					t.Errorf("mover args = %v", args)
				}
				if v := job.Spec.Template.Spec.Volumes; v[len(v)-1].PersistentVolumeClaim == nil || v[len(v)-1].PersistentVolumeClaim.ClaimName != "data" {
					t.Errorf("mover does not mount the workspace claim: %+v", v)
				}
			}
		})
	}
}

func TestRequestMoverFailure(t *testing.T) {
	sr := snapReq(time.Now(), wsnapv1.SnapshotRunning, "mover")
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{sr}), UID: "job-uid",
		Labels: map[string]string{wsnapv1.LabelJob: wsnapv1.JobMover},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: wsnapv1.GroupVersion.String(), Kind: "WorkspaceSnapshot",
			Name: sr.Name, UID: sr.UID, Controller: ptr.To(true)}},
	},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "BackoffLimitExceeded"}}}}
	ws := wsWith(pvcVol, nil)
	ws.Status.Jobs = []wsnapv1.JobRef{workspace.JobRef(job)}
	r, c := requestEnv(t, sr, ws, job)
	if got := reconcileReq(t, r, c); got.Status.Phase != wsnapv1.SnapshotFailed {
		t.Fatalf("phase %q after the mover failed", got.Status.Phase)
	}
}

func TestRunningRequestRejectsUnregisteredFailedJob(t *testing.T) {
	sr := snapReq(time.Now(), wsnapv1.SnapshotRunning, wsnapv1.JobMover)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{sr}), UID: "unregistered",
		Labels:      map[string]string{wsnapv1.LabelJob: wsnapv1.JobMover},
		Annotations: map[string]string{wsnapv1.AnnotationRequest: sr.Name}},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "forged failure"}}}}
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), boundClaim(), job)
	got := reconcileReq(t, r, c)
	if got.Status.Phase != wsnapv1.SnapshotRunning {
		t.Fatalf("unregistered Job changed request phase to %q: %s", got.Status.Phase, got.Status.Message)
	}
	var current batchv1.Job
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(job), &current); err == nil {
		t.Fatalf("unregistered Job still blocks request: %+v", current.Status)
	}
}

func TestTerminalRequestIsLeftAlone(t *testing.T) {
	sr := snapReq(time.Now().Add(-time.Hour), wsnapv1.SnapshotSucceeded, "sidecar")
	sr.Status.SnapshotID = "s1"
	r, c := requestEnv(t, sr)
	if got := reconcileReq(t, r, c); got.Status.Phase != wsnapv1.SnapshotSucceeded || got.Status.SnapshotID != "s1" {
		t.Fatalf("terminal request changed: %+v", got.Status)
	}
}

func TestTerminalRequestPreservesUnregisteredSameNameJob(t *testing.T) {
	sr := snapReq(time.Now(), wsnapv1.SnapshotSucceeded, wsnapv1.JobMover)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{sr}), UID: "unregistered",
		Labels:      map[string]string{wsnapv1.LabelJob: wsnapv1.JobMover},
		Annotations: map[string]string{wsnapv1.AnnotationRequest: sr.Name}},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}}}
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), job)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: sr.Name}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(job), &batchv1.Job{}); err != nil {
		t.Fatalf("unregistered Job was deleted: %v", err)
	}
}

func TestTerminalRequestReleasesFinishedJobPVC(t *testing.T) {
	for _, restore := range []bool{false, true} {
		name := "snapshot"
		var obj requestObj = snapReq(time.Now(), wsnapv1.SnapshotSucceeded, "mover")
		if restore {
			name = "restore"
			obj = &wsnapv1.WorkspaceRestore{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "req", UID: "req-uid", CreationTimestamp: metav1.Now()},
				Spec:   wsnapv1.WorkspaceRestoreSpec{WorkspaceName: "ws1"},
				Status: wsnapv1.WorkspaceSnapshotStatus{Phase: wsnapv1.SnapshotSucceeded, Executor: "restorer"}}
		}
		t.Run(name, func(t *testing.T) {
			kind := "mover"
			if restore {
				kind = "restorer"
			}
			ownerKind := "WorkspaceSnapshot"
			if restore {
				ownerKind = "WorkspaceRestore"
			}
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{obj}), UID: "job-uid",
				Labels:      map[string]string{wsnapv1.LabelJob: kind},
				Annotations: map[string]string{wsnapv1.AnnotationRequest: "req"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: wsnapv1.GroupVersion.String(), Kind: ownerKind,
					Name: obj.GetName(), UID: obj.GetUID(), Controller: ptr.To(true)}}}}
			ws := wsWith(pvcVol, nil)
			ws.Status.Jobs = []wsnapv1.JobRef{workspace.JobRef(job)}
			r, c := requestEnv(t, obj, ws, job)
			r.Restore = restore
			if result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}}); err != nil || result.RequeueAfter == 0 {
				t.Fatalf("running job must stay until its agent exits: result=%+v err=%v", result, err)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(job), &batchv1.Job{}); err != nil {
				t.Fatalf("job removed before it completed: %v", err)
			}
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
			if err := c.Status().Update(context.Background(), job); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}}); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(job), &batchv1.Job{}); err == nil {
				t.Fatal("finished job still holds the PVC")
			}
		})
	}
}

func TestRestoreRouting(t *testing.T) {
	newReq := func() *wsnapv1.WorkspaceRestore {
		return &wsnapv1.WorkspaceRestore{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "req", UID: "rq", CreationTimestamp: metav1.Now()},
			Spec: wsnapv1.WorkspaceRestoreSpec{WorkspaceName: "ws1", SnapshotID: "s1"}}
	}
	// Live writer: left for the sidecar to claim.
	live := newReq()
	r, c := requestEnv(t, live, wsWith(pvcVol, &wsnapv1.PodRef{Name: "p", UID: "u"}), runningPod("p", "u", "data"), boundClaim())
	r.Restore = true
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}}); err != nil {
		t.Fatal(err)
	}
	var got wsnapv1.WorkspaceRestore
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "req"}, &got)
	if got.Status.Phase != wsnapv1.SnapshotPending {
		t.Fatalf("live: phase %q", got.Status.Phase)
	}
	// Idle PVC: a restorer Job.
	idle := newReq()
	r, c = requestEnv(t, idle, wsWith(pvcVol, nil), boundClaim())
	r.Restore = true
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}}); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "req"}, &got)
	if got.Status.Phase != wsnapv1.SnapshotRunning || got.Status.Executor != "restorer" {
		t.Fatalf("idle: %+v", got.Status)
	}
	var job batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{idle})}, &job); err != nil {
		t.Fatalf("restorer job: %v", err)
	}
	if args := job.Spec.Template.Spec.Containers[0].Args; args[0] != "restorer" || args[2] != "--request=req" || job.Labels[wsnapv1.LabelJob] != "restorer" {
		t.Errorf("restorer job args %v labels %v", args, job.Labels)
	}
	if requestJobName(request{idle}) == requestJobName(request{snapReq(time.Now(), "", "")}) {
		t.Error("snapshot and restore requests with the same name share a job name")
	}
}

// TestRequestJobRecreatedAfterFailedCreate: the request was marked Running
// but the Job create failed (or the Job vanished). The next reconcile must
// create the Job, not fail the request.
func TestRequestJobRecreatedAfterFailedCreate(t *testing.T) {
	sr := snapReq(time.Now(), wsnapv1.SnapshotRunning, "mover")
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), boundClaim())
	got := reconcileReq(t, r, c)
	if got.Status.Phase != wsnapv1.SnapshotRunning {
		t.Fatalf("phase %q (%s), want Running", got.Status.Phase, got.Status.Message)
	}
	var job batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{sr})}, &job); err != nil {
		t.Fatalf("job not recreated: %v", err)
	}
}

// TestRequestMarkedRunningBeforeJobExists checks the order of writes that
// lets a fast Job Pod find its request already Running.
func TestRequestMarkedRunningBeforeJobExists(t *testing.T) {
	sr := snapReq(time.Now(), "", "")
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), boundClaim())
	r.Client = &createSpy{Client: c, onCreate: func() {
		var cur wsnapv1.WorkspaceSnapshot
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "req"}, &cur)
		if cur.Status.Phase != wsnapv1.SnapshotRunning {
			t.Errorf("job created while the request is %q; a fast job would be refused", cur.Status.Phase)
		}
	}}
	reconcileReq(t, r, c)
}

type createSpy struct {
	client.Client
	onCreate func()
}

func (s *createSpy) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*batchv1.Job); ok {
		s.onCreate()
	}
	return s.Client.Create(ctx, obj, opts...)
}

// A Pod can copy wsnap's Job label. It must not make a volume appear idle
// while it still mounts the claim, including on the Job recreation path.
func TestJobLabeledPodCannotBypassClaimMountCheck(t *testing.T) {
	sr := snapReq(time.Now(), wsnapv1.SnapshotRunning, "mover")
	pod := runningPod("other-pod", "m", "data")
	pod.Labels = map[string]string{wsnapv1.LabelJob: wsnapv1.JobMover}
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), boundClaim(), pod)
	if got := reconcileReq(t, r, c); got.Status.Phase != wsnapv1.SnapshotPending || got.Status.Message != "waiting for pod other-pod" {
		t.Fatalf("phase %q message %q; want Pending while the labeled Pod mounts the claim", got.Status.Phase, got.Status.Message)
	}
	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs); err != nil || len(jobs.Items) != 0 {
		t.Fatalf("started a mover beside the labeled Pod: %v, %d Jobs", err, len(jobs.Items))
	}
	if err := c.Delete(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if got := reconcileReq(t, r, c); got.Status.Phase != wsnapv1.SnapshotRunning || got.Status.Executor != wsnapv1.JobMover {
		t.Fatalf("phase %q executor %q after Pod stopped; want Running mover", got.Status.Phase, got.Status.Executor)
	}
}

// TestDeadClaimantIsRerouted: the request goes back to Pending, and the
// next reconcile hands it to a mover because no Pod runs.
func TestDeadClaimantIsRerouted(t *testing.T) {
	sr := snapReq(time.Now(), wsnapv1.SnapshotRunning, "sidecar")
	sr.Status.ClaimedBy = "x"
	r, c := requestEnv(t, sr, wsWith(pvcVol, &wsnapv1.PodRef{Name: "gone", UID: "x"}), boundClaim())
	reconcileReq(t, r, c)
	got := reconcileReq(t, r, c)
	if got.Status.Phase != wsnapv1.SnapshotRunning || got.Status.Executor != "mover" {
		t.Fatalf("after a dead claimant: %+v, want Running by a mover", got.Status)
	}
}

// TestOneJobPerVolume (finding R5): a second request waits while another
// wsnap Job works on the same volume.
func TestOneJobPerVolume(t *testing.T) {
	busy := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "wsnap-reqr-other",
		Labels:      map[string]string{wsnapv1.LabelManagedBy: wsnapv1.ManagedByValue, wsnapv1.LabelJob: "restorer"},
		Annotations: map[string]string{wsnapv1.AnnotationVolumeName: "pv-1"}}}
	sr := snapReq(time.Now(), "", "")
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), boundClaim(), busy)
	got := reconcileReq(t, r, c)
	var job batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{sr})}, &job); err == nil {
		t.Fatal("a second job started on a busy volume")
	}
	if got.Status.Phase != wsnapv1.SnapshotPending {
		t.Fatalf("phase %q, want Pending while waiting", got.Status.Phase)
	}
}

func TestRequestWaitsForRegisteredJobDespiteMetadataEdits(t *testing.T) {
	busy := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "busy-job", UID: "busy-uid"}}
	ws := wsWith(pvcVol, nil)
	ws.Status.Jobs = []wsnapv1.JobRef{{Name: busy.Name, UID: string(busy.UID), Kind: wsnapv1.JobRestorer,
		ClaimName: "data", ClaimUID: "uid-data", VolumeName: "pv-1", VolumeUID: "uid-pv-1"}}
	sr := snapReq(time.Now(), "", "")
	r, c := requestEnv(t, sr, ws, boundClaim(), busy)
	got := reconcileReq(t, r, c)
	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 || got.Status.Phase != wsnapv1.SnapshotPending {
		t.Fatalf("started another Job beside a registered restorer after its metadata changed: %d Jobs, phase %q", len(jobs.Items), got.Status.Phase)
	}
}

// TestTimeoutDeletesTheJob (finding R5): a request still waiting at the
// timeout fails, and any Job created for it is removed.
func TestTimeoutDeletesTheJob(t *testing.T) {
	sr := snapReq(time.Now().Add(-RequestTimeout-time.Minute), wsnapv1.SnapshotPending, "")
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{sr}), UID: "job-uid",
		Labels: map[string]string{wsnapv1.LabelJob: wsnapv1.JobMover},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: wsnapv1.GroupVersion.String(), Kind: "WorkspaceSnapshot",
			Name: sr.Name, UID: sr.UID, Controller: ptr.To(true)}}}}
	ws := wsWith(pvcVol, nil)
	ws.Status.Jobs = []wsnapv1.JobRef{workspace.JobRef(job)}
	r, c := requestEnv(t, sr, job, ws)
	if got := reconcileReq(t, r, c); got.Status.Phase != wsnapv1.SnapshotFailed {
		t.Fatalf("phase %q", got.Status.Phase)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: job.Name}, &batchv1.Job{}); err == nil {
		t.Fatal("the job of a timed-out request still exists and may keep writing")
	}
}

func TestTimeoutPreservesUnregisteredSameNameJob(t *testing.T) {
	sr := snapReq(time.Now().Add(-RequestTimeout-time.Minute), wsnapv1.SnapshotPending, "")
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{sr}), UID: "unregistered"}}
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), job)
	if got := reconcileReq(t, r, c); got.Status.Phase != wsnapv1.SnapshotFailed {
		t.Fatalf("timed-out request phase %q", got.Status.Phase)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(job), &batchv1.Job{}); err != nil {
		t.Fatalf("timeout deleted another actor's Job: %v", err)
	}
}

// TestRunningJobIsNotCutOffByTheWaitTimeout (reviewer #2 finding 6): a
// large first snapshot can run longer than the 10-minute wait timeout.
func TestRunningJobIsNotCutOffByTheWaitTimeout(t *testing.T) {
	sr := snapReq(time.Now().Add(-RequestTimeout-time.Minute), wsnapv1.SnapshotRunning, "mover")
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{sr}), UID: "job-uid",
		Labels: map[string]string{wsnapv1.LabelJob: wsnapv1.JobMover},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: wsnapv1.GroupVersion.String(), Kind: "WorkspaceSnapshot",
			Name: sr.Name, UID: sr.UID, Controller: ptr.To(true)}}}}
	ws := wsWith(pvcVol, nil)
	ws.Status.Jobs = []wsnapv1.JobRef{workspace.JobRef(job)}
	r, c := requestEnv(t, sr, job, ws, boundClaim())
	if got := reconcileReq(t, r, c); got.Status.Phase != wsnapv1.SnapshotRunning {
		t.Fatalf("a running job was failed by the wait timeout: %+v", got.Status)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: job.Name}, &batchv1.Job{}); err != nil {
		t.Fatal("the running job was deleted")
	}
}

// TestJobsAreRegisteredInWorkspaceStatus (reviewer #2 finding 4).
func TestJobsAreRegisteredInWorkspaceStatus(t *testing.T) {
	sr := snapReq(time.Now(), "", "")
	r, c := requestEnv(t, sr, wsWith(pvcVol, nil), boundClaim())
	reconcileReq(t, r, c)
	var ws wsnapv1.Workspace
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "ws1"}, &ws)
	var job batchv1.Job
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{sr})}, &job)
	if len(ws.Status.Jobs) != 1 || ws.Status.Jobs[0].UID != string(job.UID) || ws.Status.Jobs[0].Kind != "mover" {
		t.Fatalf("job not registered: %+v (job uid %s)", ws.Status.Jobs, job.UID)
	}
}

func TestRequestJobIsOwnedByRequestUID(t *testing.T) {
	for _, restore := range []bool{false, true} {
		name := "snapshot"
		var obj requestObj = snapReq(time.Now(), "", "")
		kind := "WorkspaceSnapshot"
		if restore {
			name, kind = "restore", "WorkspaceRestore"
			obj = &wsnapv1.WorkspaceRestore{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "req", UID: "req-uid", CreationTimestamp: metav1.Now()},
				Spec: wsnapv1.WorkspaceRestoreSpec{WorkspaceName: "ws1", SnapshotID: "s1"}}
		}
		t.Run(name, func(t *testing.T) {
			r, c := requestEnv(t, obj, wsWith(pvcVol, nil), boundClaim())
			r.Restore = restore
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}}); err != nil {
				t.Fatal(err)
			}
			var job batchv1.Job
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{obj})}, &job); err != nil {
				t.Fatal(err)
			}
			owner := metav1.GetControllerOf(&job)
			if owner == nil || owner.APIVersion != wsnapv1.GroupVersion.String() || owner.Kind != kind || owner.Name != "req" || owner.UID != obj.GetUID() {
				t.Fatalf("Job owner = %+v, want %s req UID %s", owner, kind, obj.GetUID())
			}
		})
	}
}

// TestTerminatingClaimantKeepsItsClaim (reviewer #3 finding 6): a sidecar
// that is shutting down still finishes and reports what it claimed; the
// controller must not fail or reroute the request meanwhile.
func TestTerminatingClaimantKeepsItsClaim(t *testing.T) {
	sr := snapReq(time.Now(), wsnapv1.SnapshotRunning, "sidecar")
	sr.Status.ClaimedBy = "u1"
	pod := runningPod("w1", "u1", "data")
	pod.Labels = map[string]string{wsnapv1.LabelWorkspace: "ws1"}
	pod.DeletionTimestamp = ptr.To(metav1.Now())
	pod.Finalizers = []string{"test/keep"}
	r, c := requestEnv(t, sr, pod, wsWith(pvcVol, &wsnapv1.PodRef{Name: "w1", UID: "u1"}), boundClaim())
	got := reconcileReq(t, r, c)
	if got.Status.Phase != wsnapv1.SnapshotRunning || got.Status.ClaimedBy != "u1" || got.Status.Executor != "sidecar" {
		t.Fatalf("claim taken from a terminating sidecar: %+v", got.Status)
	}
	var jobs batchv1.JobList
	_ = c.List(context.Background(), &jobs)
	if len(jobs.Items) != 0 {
		t.Fatal("a Job was started beside the terminating sidecar")
	}
}

// TestUnregisteredJobWithOurNameIsReplaced (reviewer #3 finding 3): a Job
// a namespace user created under wsnap's predictable name must never be
// registered, so its Pods never get credentials.
func TestUnregisteredJobWithOurNameIsReplaced(t *testing.T) {
	sr := snapReq(time.Now(), "", "")
	squatter := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: requestJobName(request{sr}), UID: "evil",
		Labels: map[string]string{wsnapv1.LabelManagedBy: wsnapv1.ManagedByValue, wsnapv1.LabelJob: "mover", wsnapv1.LabelJobWorkspace: "ws1"}}}
	r, c := requestEnv(t, sr, squatter, wsWith(pvcVol, nil), boundClaim())
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}}); err == nil {
		t.Fatal("reconcile accepted an unregistered Job")
	}
	var ws wsnapv1.Workspace
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "ws1"}, &ws)
	if len(ws.Status.Jobs) != 0 {
		t.Fatalf("squatter registered: %+v", ws.Status.Jobs)
	}
	// The squatter is deleted; the next reconcile creates and registers wsnap's own Job.
	got := reconcileReq(t, r, c)
	var job batchv1.Job
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{sr})}, &job)
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "ws1"}, &ws)
	if job.UID == "evil" || len(ws.Status.Jobs) != 1 || ws.Status.Jobs[0].UID != string(job.UID) || got.Status.Phase != wsnapv1.SnapshotRunning {
		t.Fatalf("job %s, registered %+v, phase %s", job.UID, ws.Status.Jobs, got.Status.Phase)
	}
}

// TestSnapshotAndRestoreNeverStartTwoJobsOnOneVolume: the snapshot and
// restore reconcilers run concurrently in the leader. A slow Create widens
// the window between "no other Job on the volume" and "create mine".
func TestSnapshotAndRestoreNeverStartTwoJobsOnOneVolume(t *testing.T) {
	snap := snapReq(time.Now(), "", "")
	restore := &wsnapv1.WorkspaceRestore{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "req", UID: "rq", CreationTimestamp: metav1.Now()},
		Spec: wsnapv1.WorkspaceRestoreSpec{WorkspaceName: "ws1", SnapshotID: "s1"}}
	snapR, c := requestEnv(t, snap, restore, wsWith(pvcVol, nil), boundClaim())
	slow := &createSpy{Client: c, onCreate: func() { time.Sleep(100 * time.Millisecond) }}
	snapR.Client = slow
	restoreR := &RequestReconciler{Client: slow, Reader: c, Restore: true, Jobs: snapR.Jobs}
	var wg sync.WaitGroup
	for _, r := range []*RequestReconciler{snapR, restoreR} {
		wg.Go(func() {
			_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "req"}})
		})
	}
	wg.Wait()
	var jobs batchv1.JobList
	_ = c.List(context.Background(), &jobs)
	if len(jobs.Items) != 1 {
		names := []string{}
		for _, j := range jobs.Items {
			names = append(names, j.Name)
		}
		t.Fatalf("%d Jobs on one volume: %v", len(jobs.Items), names)
	}
}

// TestJobWaitsForAStartingOrStoppingWriter (reviewer #4 finding 2): the
// writer Pod's sidecar may be restoring (Pending) or taking its final
// snapshot (terminating) on a generic ephemeral volume. No Job may start
// on that volume until the Pod is gone.
func TestJobWaitsForAStartingOrStoppingWriter(t *testing.T) {
	ephemeralVol := &wsnapv1.VolumeRef{Kind: workspace.KindEphemeral, ClaimName: "p-workspace", ClaimUID: "uid-p-workspace", VolumeName: "pv-1", VolumeUID: "uid-pv-1"}
	for name, mutate := range map[string]func(*corev1.Pod){
		"pending":     func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending },
		"terminating": func(p *corev1.Pod) { p.DeletionTimestamp = ptr.To(metav1.Now()); p.Finalizers = []string{"test/keep"} },
	} {
		t.Run(name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "p", UID: "u", Labels: map[string]string{wsnapv1.LabelWorkspace: "ws1"}},
				Spec:   corev1.PodSpec{Volumes: []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}}}}},
				Status: corev1.PodStatus{Phase: corev1.PodRunning}}
			mutate(pod)
			claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "p-workspace"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"}}
			r, c := requestEnv(t, snapReq(time.Now(), "", ""), pod, claim, wsWith(ephemeralVol, &wsnapv1.PodRef{Name: "p", UID: "u"}))
			got := reconcileReq(t, r, c)
			var jobs batchv1.JobList
			_ = c.List(context.Background(), &jobs)
			if len(jobs.Items) != 0 || got.Status.Phase != wsnapv1.SnapshotPending {
				t.Fatalf("%d Jobs, phase %q (%s); want none while the writer's sidecar uses the volume", len(jobs.Items), got.Status.Phase, got.Status.Message)
			}
		})
	}
}

// TestMaintenanceRunsAtMostHourly (reviewer #4 finding 3): the workload
// can drive the snapshot count, so the count alone must not schedule
// maintenance.
func TestMaintenanceRunsAtMostHourly(t *testing.T) {
	ws := wsWith(pvcVol, nil)
	ws.Status.LastSnapshot = &wsnapv1.SnapshotRecord{ID: "s"}
	ws.Status.SnapshotsSinceMaintenance = 50
	ws.Status.LastMaintenance = ptr.To(metav1.NewTime(time.Now().Add(-10 * time.Minute)))
	r, c := requestEnv(t, ws)
	repo := &wsnapv1.SnapshotRepository{}
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "repo"}, repo)
	repo.Spec.Retention.MaintenanceEvery = 20
	_ = c.Update(context.Background(), repo)
	wr := &WorkspaceReconciler{Client: c, Reader: c, Jobs: r.Jobs}
	res, err := wr.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "ws1"}})
	if err != nil {
		t.Fatal(err)
	}
	var jobs batchv1.JobList
	_ = c.List(context.Background(), &jobs)
	if len(jobs.Items) != 0 || res.RequeueAfter < 45*time.Minute {
		t.Fatalf("%d maintenance Jobs 10 minutes after the last run, requeue %s", len(jobs.Items), res.RequeueAfter)
	}
}

// A snapshot can change the generated maintenance Job name before the cache
// observes the previous Job. The live list must still find that running Job.
func TestMaintenanceSeesRecentlyCreatedJob(t *testing.T) {
	ctx := context.Background()
	ws := wsWith(pvcVol, nil)
	ws.Status.LastSnapshot = &wsnapv1.SnapshotRecord{ID: "new-snapshot"}
	ws.Status.SnapshotsSinceMaintenance = 50
	r, c := requestEnv(t, ws)
	var repo wsnapv1.SnapshotRepository
	if err := c.Get(ctx, types.NamespacedName{Namespace: testNS, Name: "repo"}, &repo); err != nil {
		t.Fatal(err)
	}
	repo.Spec.Retention.MaintenanceEvery = 20
	if err := c.Update(ctx, &repo); err != nil {
		t.Fatal(err)
	}
	previous := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "wsnap-maint-previous", UID: "previous",
		Labels: map[string]string{wsnapv1.LabelJob: wsnapv1.JobMaintenance, wsnapv1.LabelJobWorkspace: "ws1"}}}
	if err := c.Create(ctx, previous); err != nil {
		t.Fatal(err)
	}
	wr := &WorkspaceReconciler{Client: staleMaintenanceJobClient{Client: c}, Reader: c, Jobs: r.Jobs}
	if _, err := wr.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "ws1"}}); err != nil {
		t.Fatal(err)
	}
	var jobs batchv1.JobList
	if err := c.List(ctx, &jobs); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 || jobs.Items[0].Name != previous.Name {
		t.Fatalf("created concurrent maintenance Job while the first was live: %+v", jobs.Items)
	}
}

type staleMaintenanceJobClient struct{ client.Client }

func (c staleMaintenanceJobClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if jobs, ok := list.(*batchv1.JobList); ok {
		jobs.Items = nil
		return nil
	}
	return c.Client.List(ctx, list, opts...)
}

// TestTargetedRequestSnapshotsThatVolume (reviewer #4 finding 5): the
// broker's rescue request names a stopped writer's PV; the mover must run
// on that PV's claim, not on status.volume.
func TestTargetedRequestSnapshotsThatVolume(t *testing.T) {
	sr := snapReq(time.Now(), "", "")
	sr.Annotations = map[string]string{wsnapv1.AnnotationVolumeName: "pv-a"}
	pvA := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-a", Annotations: map[string]string{
		wsnapv1.AnnotationWorkspaceRef: testNS + "/ws1", workspace.AnnotationWriterPod: "uA"}},
		Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: testNS, Name: "a-workspace"}}}
	failedA := runningPod("a", "uA", "a-workspace")
	failedA.Status.Phase = corev1.PodFailed
	claimA := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "a-workspace"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-a"}}
	r, c := requestEnv(t, sr, pvA, claimA, failedA, wsWith(pvcVol, &wsnapv1.PodRef{Name: "b", UID: "uB"}), runningPod("b", "uB", "data"), boundClaim())
	got := reconcileReq(t, r, c)
	var job batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: requestJobName(request{sr})}, &job); err != nil {
		t.Fatalf("no mover job (%s: %s): %v", got.Status.Phase, got.Status.Message, err)
	}
	if got := job.Spec.Template.Spec.Volumes[2].PersistentVolumeClaim.ClaimName; got != "a-workspace" || job.Annotations[workspace.AnnotationWriterPod] != "uA" {
		t.Fatalf("mover mounts %q (writer %q); want the stopped writer's claim a-workspace", got, job.Annotations[workspace.AnnotationWriterPod])
	}
}

// TestJobRegistryKeepsRunningJobs (reviewer #4 suspicion): when the list
// is full, entries of Jobs that are gone go first, never a running Job's.
func TestJobRegistryKeepsRunningJobs(t *testing.T) {
	running := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "running", UID: "run-uid"}}
	ws := wsWith(pvcVol, nil)
	ws.Status.Jobs = []wsnapv1.JobRef{{Name: "running", UID: "run-uid", Kind: "maintenance"}}
	for i := range maxRecordedJobs - 1 {
		ws.Status.Jobs = append(ws.Status.Jobs, wsnapv1.JobRef{Name: fmt.Sprintf("gone-%d", i), UID: fmt.Sprintf("g%d", i), Kind: "mover"})
	}
	r, c := requestEnv(t, running, ws)
	job := r.Jobs.newAgentJob("mover", "new-job", ws, &wsnapv1.SnapshotRepository{}, nil, nil, nil)
	if err := createJob(context.Background(), c, c, job, "ws1"); err != nil {
		t.Fatal(err)
	}
	var got wsnapv1.Workspace
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "ws1"}, &got)
	if !slices.ContainsFunc(got.Status.Jobs, func(j wsnapv1.JobRef) bool { return j.UID == "run-uid" }) {
		t.Fatalf("the running Job's entry was dropped: %+v", got.Status.Jobs)
	}
}

func TestJobRegistryKeepsMoreThanTwentyActiveJobs(t *testing.T) {
	ws := wsWith(pvcVol, nil)
	objs := []client.Object{ws}
	for i := range maxRecordedJobs {
		name := fmt.Sprintf("running-%d", i)
		uid := types.UID(fmt.Sprintf("run-uid-%d", i))
		objs = append(objs, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: name, UID: uid}})
		ws.Status.Jobs = append(ws.Status.Jobs, wsnapv1.JobRef{Name: name, UID: string(uid), Kind: wsnapv1.JobMover, VolumeName: fmt.Sprintf("pv-%d", i)})
	}
	r, c := requestEnv(t, objs...)
	job := r.Jobs.newAgentJob("mover", "new-job", ws, &wsnapv1.SnapshotRepository{}, nil, nil, nil)
	if err := createJob(context.Background(), c, c, job, "ws1"); err != nil {
		t.Fatal(err)
	}
	var got wsnapv1.Workspace
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "ws1"}, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.Jobs) != maxRecordedJobs+1 {
		t.Fatalf("dropped an active Job registration: got %d entries, want %d", len(got.Status.Jobs), maxRecordedJobs+1)
	}
}
