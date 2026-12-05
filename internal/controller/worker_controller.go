package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
	"github.com/chrisyifanjin/wsnap/internal/workspace"
)

// WorkerReconciler runs one separate snapshot worker beside a PVC-backed
// workload Pod. The Pod is scheduled first; the worker is pinned to that
// node, so a ReadWriteOnce claim can be mounted by both Pods.
type WorkerReconciler struct {
	client.Client
	Reader client.Reader
	Jobs   JobConfig
}

func workerJobName(namespace string, pod *corev1.Pod) string {
	return "wsnap-worker-" + shortHash(namespace, string(pod.UID))
}

func (r *WorkerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pod corev1.Pod
	if err := r.Reader.Get(ctx, req.NamespacedName, &pod); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if pod.Labels[wsnapv1.LabelWorkspace] == "" || pod.Spec.NodeName == "" ||
		pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return ctrl.Result{}, nil
	}
	var ws wsnapv1.Workspace
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: pod.Labels[wsnapv1.LabelWorkspace]}, &ws); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	if ws.Spec.ExecutionMode() != wsnapv1.ExecutionWorker {
		return ctrl.Result{}, nil
	}
	if ws.Spec.RepositoryName != pod.Labels[wsnapv1.LabelRepository] {
		return ctrl.Result{}, fmt.Errorf("workspace %s repository does not match pod %s", ws.Name, pod.Name)
	}
	vol, err := workspace.ResolveVolume(ctx, r.Reader, &pod)
	if err != nil {
		return ctrl.Result{}, err
	}
	if vol.ClaimName == "" {
		return ctrl.Result{}, fmt.Errorf("workspace %s uses worker mode but pod %s has no PVC", ws.Name, pod.Name)
	}
	if vol.VolumeName == "" {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	var claim corev1.PersistentVolumeClaim
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: vol.ClaimName}, &claim); err != nil {
		return ctrl.Result{}, err
	}
	for _, mode := range claim.Spec.AccessModes {
		if mode == corev1.ReadWriteOncePod {
			return ctrl.Result{}, fmt.Errorf("workspace %s cannot use worker mode with ReadWriteOncePod claim %s", ws.Name, claim.Name)
		}
	}
	name := workerJobName(pod.Namespace, &pod)
	var existing batchv1.Job
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: name}, &existing); err == nil {
		registered := slices.ContainsFunc(ws.Status.Jobs, func(ref wsnapv1.JobRef) bool {
			return ref.Kind == wsnapv1.JobWorker && workspace.JobRefMatches(ref, &existing) &&
				ref.TargetPodName == pod.Name && ref.TargetPodUID == string(pod.UID) &&
				ref.ClaimName == vol.ClaimName && ref.ClaimUID == vol.ClaimUID &&
				ref.VolumeName == vol.VolumeName && ref.VolumeUID == vol.VolumeUID
		})
		if !registered || jobFinished(&existing) {
			// A finished worker needs replacing while the workload runs.
			// A same-name Job whose registered identity or metadata changed
			// cannot receive broker credentials. Foreground deletion releases
			// its PVC mount before a new worker is created.
			fg, uid := metav1.DeletePropagationForeground, existing.UID
			if err := r.Delete(ctx, &existing, &client.DeleteOptions{PropagationPolicy: &fg,
				Preconditions: &metav1.Preconditions{UID: &uid}}); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		// createJob checks the same registration again before reusing it.
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	var repo wsnapv1.SnapshotRepository
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: ws.Namespace, Name: ws.Spec.RepositoryName}, &repo); err != nil {
		return ctrl.Result{}, err
	}
	grace := workloadGrace(&pod)
	job := r.Jobs.newAgentJob(wsnapv1.JobWorker, name, &ws, &repo,
		[]string{"worker", "--dir=" + dataMountPath, "--pod-uid=" + string(pod.UID),
			"--final-timeout=" + workerFinalTimeout.String(), "--workload-grace=" + grace.String()},
		[]corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: vol.ClaimName}}}},
		[]corev1.VolumeMount{{Name: "workspace", MountPath: dataMountPath}})
	job.Annotations = map[string]string{
		wsnapv1.AnnotationTargetPodName: pod.Name,
		wsnapv1.AnnotationTargetPodUID:  string(pod.UID),
		wsnapv1.AnnotationVolumeName:    vol.VolumeName,
		workspace.AnnotationClaimUID:    vol.ClaimUID,
		workspace.AnnotationPVUID:       vol.VolumeUID,
		workspace.AnnotationWriterPod:   string(pod.UID),
	}
	job.Spec.ActiveDeadlineSeconds = nil // a live worker may outlive a two-hour one-shot Job
	// A finished worker Pod still counts as a user of the claim, which
	// would keep a deleted workload's PVC (and PV) for the default TTL.
	job.Spec.TTLSecondsAfterFinished = ptr.To[int32](0)
	spec := &job.Spec.Template.Spec
	// Scheduled (not pinned with nodeName) to the workload's node, so the
	// scheduler checks capacity and taints, with the workload's
	// tolerations and priority. A ReadWriteOnce claim allows both Pods on
	// one node.
	spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchFields: []corev1.NodeSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{pod.Spec.NodeName}}},
		}}}}}
	spec.Tolerations = pod.Spec.Tolerations
	spec.PriorityClassName = pod.Spec.PriorityClassName
	spec.Containers[0].Resources = corev1.ResourceRequirements{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("64Mi")}}
	// On SIGTERM the worker waits up to the workload's grace for it to
	// stop, then takes the final snapshot.
	spec.TerminationGracePeriodSeconds = ptr.To(int64((grace + workerFinalTimeout + 10*time.Second) / time.Second))
	if err := createJob(ctx, r.Client, r.Reader, job, ws.Name); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// workerFinalTimeout bounds the worker's final snapshot.
const workerFinalTimeout = 50 * time.Second

// workloadGrace is how long the workload's containers may run after its
// Pod is deleted; capped so a huge grace cannot keep a worker forever.
func workloadGrace(pod *corev1.Pod) time.Duration {
	g := 30 * time.Second
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		g = time.Duration(*pod.Spec.TerminationGracePeriodSeconds) * time.Second
	}
	return min(g, 10*time.Minute)
}

func (r *WorkerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("workspace-worker").
		For(&corev1.Pod{}, builder.WithPredicates(podRelevant)).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
			if o.GetLabels()[wsnapv1.LabelJob] != wsnapv1.JobWorker {
				return nil
			}
			name := o.GetAnnotations()[wsnapv1.AnnotationTargetPodName]
			if name == "" {
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: name}}}
		})).Complete(r)
}
