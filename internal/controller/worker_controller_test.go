package controller

import (
	"context"
	"fmt"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
	"github.com/chrisyifanjin/wsnap/internal/workspace"
)

func workerReconciler(t *testing.T, claim *corev1.PersistentVolumeClaim) (*WorkerReconciler, *corev1.Pod, func() *wsnapv1.Workspace) {
	t.Helper()
	ws := wsWith(nil, nil)
	ws.Spec.Execution.Mode = wsnapv1.ExecutionWorker
	pod := runningPod("app", "app-uid", claim.Name)
	pod.Labels = map[string]string{wsnapv1.LabelWorkspace: "ws1", wsnapv1.LabelRepository: "repo"}
	pod.Spec.NodeName = "node-a"
	rr, c := requestEnv(t, ws, pod, claim)
	r := &WorkerReconciler{Client: c, Reader: c, Jobs: rr.Jobs}
	get := func() *wsnapv1.Workspace {
		var out wsnapv1.Workspace
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "ws1"}, &out)
		return &out
	}
	return r, pod, get
}

func TestWorkerReplacesJobAfterItsIdentityIsEdited(t *testing.T) {
	r, pod, ws := workerReconciler(t, boundClaim())
	r.Client = &workerJobUIDClient{Client: r.Client}
	key := types.NamespacedName{Namespace: testNS, Name: pod.Name}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	jobKey := types.NamespacedName{Namespace: testNS, Name: workerJobName(testNS, pod)}
	var job batchv1.Job
	if err := r.Get(context.Background(), jobKey, &job); err != nil {
		t.Fatal(err)
	}
	job.Annotations[wsnapv1.AnnotationTargetPodUID] = "wrong-pod"
	if err := r.Update(context.Background(), &job); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("worker did not recover from edited Job identity: %v", err)
	}
	if err := r.Get(context.Background(), jobKey, &batchv1.Job{}); err == nil {
		t.Fatal("worker kept a Job with a changed target Pod UID")
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(context.Background(), jobKey, &job); err != nil {
		t.Fatal(err)
	}
	if job.Annotations[wsnapv1.AnnotationTargetPodUID] != string(pod.UID) || len(ws().Status.Jobs) < 2 ||
		ws().Status.Jobs[len(ws().Status.Jobs)-1].UID != string(job.UID) {
		t.Fatalf("replacement worker identity was not registered: Job %v, registrations %+v", job.Annotations, ws().Status.Jobs)
	}
}

type workerJobUIDClient struct {
	client.Client
	next int
}

func (c *workerJobUIDClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if job, ok := obj.(*batchv1.Job); ok {
		c.next++
		job.UID = types.UID(fmt.Sprintf("worker-%d", c.next))
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestWorkerJobSharesTheWorkloadsNodeAndClaim(t *testing.T) {
	r, pod, ws := workerReconciler(t, boundClaim())
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "app"}}); err != nil {
		t.Fatal(err)
	}
	var job batchv1.Job
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: workerJobName(testNS, pod)}, &job); err != nil {
		t.Fatal(err)
	}
	spec := job.Spec.Template.Spec
	terms := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if spec.NodeName != "" || len(terms) != 1 || terms[0].MatchFields[0].Values[0] != "node-a" {
		t.Errorf("worker must be scheduled (not pinned) to the workload's node: nodeName %q, affinity %+v", spec.NodeName, terms)
	}
	if job.Spec.TTLSecondsAfterFinished == nil || *job.Spec.TTLSecondsAfterFinished != 0 {
		t.Error("a finished worker would keep the workload's claim in use")
	}
	if spec.Containers[0].Resources.Requests.Memory().IsZero() {
		t.Error("worker has no resource requests (BestEffort, evicted first)")
	}
	ref := workspace.JobRef(&job)
	if ref.ClaimName != "data" || ref.ClaimUID != "uid-data" || ref.VolumeName != "pv-1" || ref.VolumeUID != "uid-pv-1" ||
		ref.TargetPodName != "app" || ref.TargetPodUID != "app-uid" {
		t.Fatalf("incomplete worker identity: %+v", ref)
	}
	if jobs := ws().Status.Jobs; len(jobs) != 1 || jobs[0] != ref {
		t.Fatalf("worker Job not registered with its identity: %+v", jobs)
	}
}

func TestWorkerRefusesReadWriteOncePodClaim(t *testing.T) {
	claim := boundClaim()
	claim.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod}
	r, _, _ := workerReconciler(t, claim)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNS, Name: "app"}}); err == nil {
		t.Fatal("a ReadWriteOncePod claim got a worker")
	}
	var jobs batchv1.JobList
	_ = r.List(context.Background(), &jobs)
	if len(jobs.Items) != 0 {
		t.Fatalf("created %d Jobs", len(jobs.Items))
	}
}
