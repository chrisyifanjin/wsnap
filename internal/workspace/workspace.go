// Package workspace holds the logic the broker and the controllers share:
// finding a Pod's workspace and volume, protecting the volume's data, and
// turning a SnapshotRepository into a per-workspace backend.
package workspace

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
	"github.com/chrisyifanjin/wsnap/internal/credentials"
	"github.com/chrisyifanjin/wsnap/internal/protocol"
)

// Volume kinds recorded in Workspace.status.volume.kind.
const (
	KindPVC       = "persistentVolumeClaim"
	KindEphemeral = "ephemeral"
	KindEmptyDir  = "emptyDir"
)

// Identity is the workspace a Pod belongs to.
type Identity struct {
	Namespace  string
	Name       string
	Repository string
}

// FromPod reads the workspace labels of a workload Pod.
func FromPod(pod *corev1.Pod) (Identity, error) {
	id := Identity{
		Namespace:  pod.Namespace,
		Name:       pod.Labels[wsnapv1.LabelWorkspace],
		Repository: pod.Labels[wsnapv1.LabelRepository],
	}
	if id.Name == "" {
		return id, fmt.Errorf("pod %s/%s has no %s label", pod.Namespace, pod.Name, wsnapv1.LabelWorkspace)
	}
	if errs := validation.IsDNS1123Label(id.Name); len(errs) > 0 {
		return id, fmt.Errorf("label %s=%q: %s", wsnapv1.LabelWorkspace, id.Name, strings.Join(errs, "; "))
	}
	if id.Repository == "" {
		return id, fmt.Errorf("pod %s/%s has no %s label", pod.Namespace, pod.Name, wsnapv1.LabelRepository)
	}
	return id, nil
}

// SidecarName returns the name of the container that runs the agent.
func SidecarName(pod *corev1.Pod) string {
	if n := pod.Annotations[wsnapv1.AnnotationSidecar]; n != "" {
		return n
	}
	return wsnapv1.DefaultSidecarName
}

// ResolveVolume finds the volume that holds the workspace data. For
// PVC-backed volumes it reads the claim to learn the bound PV, if any.
func ResolveVolume(ctx context.Context, r client.Reader, pod *corev1.Pod) (wsnapv1.VolumeRef, error) {
	name := pod.Annotations[wsnapv1.AnnotationVolume]
	if name == "" {
		name = wsnapv1.DefaultVolumeName
	}
	var vol *corev1.Volume
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == name {
			vol = &pod.Spec.Volumes[i]
		}
	}
	if vol == nil {
		return wsnapv1.VolumeRef{}, fmt.Errorf("%w: pod %s/%s has no volume %q (set annotation %s)", ErrBadVolume, pod.Namespace, pod.Name, name, wsnapv1.AnnotationVolume)
	}
	var ref wsnapv1.VolumeRef
	switch {
	case vol.PersistentVolumeClaim != nil:
		ref = wsnapv1.VolumeRef{Kind: KindPVC, ClaimName: vol.PersistentVolumeClaim.ClaimName}
	case vol.Ephemeral != nil:
		// Kubernetes names generic ephemeral volume claims <pod>-<volume>.
		ref = wsnapv1.VolumeRef{Kind: KindEphemeral, ClaimName: pod.Name + "-" + vol.Name}
		if vol.Ephemeral.VolumeClaimTemplate != nil && !FilesystemVolumeMode(vol.Ephemeral.VolumeClaimTemplate.Spec.VolumeMode) {
			return ref, fmt.Errorf("%w: workspace claim %s uses Block volume mode; wsnap requires a filesystem mount", ErrBadVolume, ref.ClaimName)
		}
	case vol.EmptyDir != nil:
		return wsnapv1.VolumeRef{Kind: KindEmptyDir}, nil
	default:
		return wsnapv1.VolumeRef{}, fmt.Errorf("%w: volume %q must be a persistentVolumeClaim, ephemeral or emptyDir volume", ErrBadVolume, name)
	}
	var pvc corev1.PersistentVolumeClaim
	err := r.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: ref.ClaimName}, &pvc)
	if apierrors.IsNotFound(err) {
		return ref, nil
	}
	if err != nil {
		return ref, err
	}
	if ref.Kind == KindEphemeral {
		// The generic ephemeral volume controller creates this claim for
		// the Pod. A same-name PVC belonging to another Pod must never make
		// wsnap protect or snapshot that PVC's PV.
		owner := metav1.GetControllerOf(&pvc)
		if pod.UID == "" || owner == nil || owner.APIVersion != "v1" || owner.Kind != "Pod" ||
			owner.Name != pod.Name || owner.UID != pod.UID {
			return ref, fmt.Errorf("%w: ephemeral claim %s/%s is not owned by pod %s (UID %s)",
				ErrBadVolume, pod.Namespace, ref.ClaimName, pod.Name, pod.UID)
		}
	}
	if !FilesystemVolumeMode(pvc.Spec.VolumeMode) {
		return ref, fmt.Errorf("%w: workspace claim %s uses Block volume mode; wsnap requires a filesystem mount", ErrBadVolume, ref.ClaimName)
	}
	ref.ClaimUID = string(pvc.UID)
	ref.VolumeName = pvc.Spec.VolumeName
	if ref.VolumeName == "" {
		return ref, nil // WaitForFirstConsumer has not bound the claim yet.
	}
	var pv corev1.PersistentVolume
	if err := r.Get(ctx, client.ObjectKey{Name: ref.VolumeName}, &pv); err != nil {
		return ref, fmt.Errorf("%w: get volume %s: %v", ErrBadVolume, ref.VolumeName, err)
	}
	if !FilesystemVolumeMode(pv.Spec.VolumeMode) {
		return ref, fmt.Errorf("%w: workspace volume %s uses Block volume mode; wsnap requires a filesystem mount", ErrBadVolume, ref.VolumeName)
	}
	if err := CheckBinding(pod.Namespace, ref, &pvc, &pv); err != nil {
		return ref, err
	}
	ref.VolumeUID = string(pv.UID)
	return ref, nil
}

// MountsClaim reports whether a Pod uses a PVC, including the claim that
// Kubernetes creates for a generic ephemeral volume. A Pod may name the
// volume anything, so checking only the workspace volume name is unsafe.
func MountsClaim(p *corev1.Pod, claim string) bool {
	for _, v := range p.Spec.Volumes {
		if (v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim) ||
			(v.Ephemeral != nil && p.Name+"-"+v.Name == claim) {
			return true
		}
	}
	return false
}

// FilesystemVolumeMode accepts Kubernetes' nil default and explicit Filesystem.
// Agent sidecars and Jobs use volumeMounts; they cannot read a raw block device.
func FilesystemVolumeMode(mode *corev1.PersistentVolumeMode) bool {
	return mode == nil || *mode == corev1.PersistentVolumeFilesystem
}

// CheckBinding rejects a stale or pre-bound claim before its PV can be
// protected or used by a writer or maintenance Job. In particular, a claim
// with the same name but a new UID is a different volume owner.
func CheckBinding(namespace string, ref wsnapv1.VolumeRef, pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) error {
	if ref.ClaimName == "" || ref.ClaimUID == "" || ref.VolumeName == "" ||
		pvc.Namespace != namespace || pvc.Name != ref.ClaimName || string(pvc.UID) != ref.ClaimUID ||
		pvc.Spec.VolumeName != ref.VolumeName ||
		pv.Name != ref.VolumeName || (ref.VolumeUID != "" && string(pv.UID) != ref.VolumeUID) ||
		pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != namespace ||
		pv.Spec.ClaimRef.Name != pvc.Name || pv.Spec.ClaimRef.UID != pvc.UID {
		return fmt.Errorf("%w: claim %s/%s is not bound to volume %s with the recorded identity", ErrBadVolume, namespace, ref.ClaimName, ref.VolumeName)
	}
	return nil
}

// ValidateBinding reads both objects live to check a recorded VolumeRef.
// It also rejects legacy records without a claim UID: a same-name claim
// could have replaced them while no Pod was running.
func ValidateBinding(ctx context.Context, r client.Reader, namespace string, ref wsnapv1.VolumeRef) error {
	if ref.Kind == KindEmptyDir {
		return nil
	}
	if ref.ClaimUID == "" || ref.VolumeUID == "" || ref.VolumeName == "" {
		return fmt.Errorf("%w: workspace volume has no complete claim and PV identity", ErrBadVolume)
	}
	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.ClaimName}, &pvc); err != nil {
		return err
	}
	var pv corev1.PersistentVolume
	if err := r.Get(ctx, client.ObjectKey{Name: ref.VolumeName}, &pv); err != nil {
		return err
	}
	return CheckBinding(namespace, ref, &pvc, &pv)
}

// JobRef records the controller's intended volume identity in Workspace
// status, outside mutable Job metadata.
func JobRef(job *batchv1.Job) wsnapv1.JobRef {
	ref := wsnapv1.JobRef{Name: job.Name, UID: string(job.UID), Kind: job.Labels[wsnapv1.LabelJob],
		ClaimUID: job.Annotations[AnnotationClaimUID], VolumeName: job.Annotations[wsnapv1.AnnotationVolumeName],
		VolumeUID:    job.Annotations[AnnotationPVUID],
		TargetPodUID: job.Annotations[wsnapv1.AnnotationTargetPodUID], TargetPodName: job.Annotations[wsnapv1.AnnotationTargetPodName]}
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name == "workspace" && v.PersistentVolumeClaim != nil {
			ref.ClaimName = v.PersistentVolumeClaim.ClaimName
			break
		}
	}
	return ref
}

// JobRefMatches reports whether job still matches its registration. The
// writer epoch is recorded later by the broker and is not part of the Job.
func JobRefMatches(recorded wsnapv1.JobRef, job *batchv1.Job) bool {
	recorded.WriterEpoch = 0
	return recorded == JobRef(job)
}

// Protect switches the PV behind ref to the Retain reclaim policy, so its
// data survives the deletion of the claim until wsnap has a final snapshot.
// It records the original policy and the workspace on the PV. Protect is
// idempotent.
func Protect(ctx context.Context, c client.Client, r client.Reader, id Identity, ref wsnapv1.VolumeRef) error {
	return ProtectAndMark(ctx, c, r, id, ref, nil)
}

// ProtectAndMark makes protection and writer identity one optimistic patch.
// An uninstall command cannot release a PV between these two changes and
// mistake the previous writer's final snapshot for the new writer's data.
func ProtectAndMark(ctx context.Context, c client.Client, r client.Reader, id Identity, ref wsnapv1.VolumeRef, marks map[string]string) error {
	if ref.VolumeName == "" {
		return nil
	}
	if ref.ClaimUID == "" || ref.VolumeUID == "" {
		return fmt.Errorf("%w: volume %s has no complete claim and PV identity", ErrBadVolume, ref.VolumeName)
	}
	var pv corev1.PersistentVolume
	if err := r.Get(ctx, client.ObjectKey{Name: ref.VolumeName}, &pv); err != nil {
		return err
	}
	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, client.ObjectKey{Namespace: id.Namespace, Name: ref.ClaimName}, &pvc); err != nil {
		return err
	}
	if err := CheckBinding(id.Namespace, ref, &pvc, &pv); err != nil {
		return err
	}
	wsRef := id.Namespace + "/" + id.Name
	if owner := pv.Annotations[wsnapv1.AnnotationWorkspaceRef]; owner != "" && owner != wsRef {
		return fmt.Errorf("%w: volume %s belongs to workspace %s", ErrBadVolume, pv.Name, owner)
	}
	// Another controller or operator may have changed the policy after the
	// previous protection. A label alone does not keep a deleted claim's
	// volume from being reclaimed.
	protected := pv.Labels[wsnapv1.LabelProtected] == "true" && pv.Annotations[wsnapv1.AnnotationWorkspaceRef] == wsRef &&
		pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain
	for key, value := range marks {
		protected = protected && pv.Annotations[key] == value
	}
	if protected {
		return nil
	}
	patch := client.MergeFromWithOptions(pv.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if pv.Labels == nil {
		pv.Labels = map[string]string{}
	}
	if pv.Annotations == nil {
		pv.Annotations = map[string]string{}
	}
	pv.Labels[wsnapv1.LabelProtected] = "true"
	pv.Annotations[wsnapv1.AnnotationWorkspaceRef] = wsRef
	if _, ok := pv.Annotations[wsnapv1.AnnotationOriginalReclaimPolicy]; !ok {
		pv.Annotations[wsnapv1.AnnotationOriginalReclaimPolicy] = string(pv.Spec.PersistentVolumeReclaimPolicy)
	}
	for key, value := range marks {
		pv.Annotations[key] = value
	}
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	return c.Patch(ctx, &pv, patch)
}

// HasFinalSnapshot reports whether the last Pod that wrote to a PV also
// took a final snapshot of it: only then is a released PV safe to reclaim
// without a rescue. a is the PV's annotations.
func HasFinalSnapshot(a map[string]string) bool {
	return a[AnnotationWriterPod] != "" && a[AnnotationWriterPod] == a[AnnotationFinalPod]
}

// Per-PV bookkeeping. A released PV is safe to reclaim only when the last
// Pod that wrote to it also took a final snapshot of it (HasFinalSnapshot).
const (
	AnnotationWriterPod = "wsnap.dev/writer-pod-uid"
	AnnotationFinalPod  = "wsnap.dev/final-pod-uid"
	// Job volume identities are checked again when a mover or restorer asks
	// for credentials, after the Job Pod has mounted its PVC by name.
	AnnotationClaimUID = "wsnap.dev/claim-uid"
	AnnotationPVUID    = "wsnap.dev/pv-uid"
	// AnnotationWriterEpoch is the Workspace writerEpoch of the last Pod
	// that the broker admitted as writer on this volume.
	AnnotationWriterEpoch = "wsnap.dev/writer-epoch"
	// FinalByMover is AnnotationWriterPod and AnnotationFinalPod's value
	// when no workspace Pod wrote the volume before a mover Job saved it.
	FinalByMover = "mover"
)

// ErrBadVolume marks a Pod whose workspace volume wsnap cannot use, as
// opposed to an API error while resolving it.
var ErrBadVolume = errors.New("unusable workspace volume")

// MarkPV sets a bookkeeping annotation only on the exact PV whose data was
// saved. A Job can outlive its workload and the PV name can be reused.
func MarkPV(ctx context.Context, c client.Client, r client.Reader, volumeName, volumeUID, workspaceRef, key, value string) error {
	if volumeName == "" {
		return nil
	}
	if volumeUID == "" {
		return fmt.Errorf("%w: volume %s has no recorded UID", ErrBadVolume, volumeName)
	}
	var pv corev1.PersistentVolume
	if err := r.Get(ctx, client.ObjectKey{Name: volumeName}, &pv); err != nil {
		return client.IgnoreNotFound(err)
	}
	if string(pv.UID) != volumeUID || pv.Annotations[wsnapv1.AnnotationWorkspaceRef] != workspaceRef {
		return fmt.Errorf("%w: volume %s changed identity or workspace before its final mark", ErrBadVolume, volumeName)
	}
	if pv.Annotations[key] == value {
		return nil
	}
	patch := client.MergeFromWithOptions(pv.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if pv.Annotations == nil {
		pv.Annotations = map[string]string{}
	}
	pv.Annotations[key] = value
	return c.Patch(ctx, &pv, patch)
}

// Epoch parses a writer epoch annotation; a missing or invalid one is 0.
func Epoch(annotations map[string]string) int64 {
	n, err := strconv.ParseInt(annotations[AnnotationWriterEpoch], 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// Backend resolves the repository backend for one workspace. Every
// workspace gets its own path (or Azure container), which is what lets a
// credential provider scope a credential to one workspace.
func Backend(repo *wsnapv1.SnapshotRepository, namespace, name string) (protocol.Backend, error) {
	b := repo.Spec.Backend
	wsPath := func(prefix string) string { return strings.Trim(path.Join(prefix, namespace, name), "/") }
	switch {
	case b.S3 != nil:
		endpoint := b.S3.Endpoint
		if endpoint == "" {
			endpoint = "s3.amazonaws.com"
		}
		return protocol.Backend{S3: &protocol.S3Backend{
			Endpoint: endpoint, Bucket: b.S3.Bucket, Prefix: wsPath(b.S3.Prefix), Region: b.S3.Region, Insecure: b.S3.Insecure,
		}}, nil
	case b.GCS != nil:
		return protocol.Backend{GCS: &protocol.GCSBackend{Bucket: b.GCS.Bucket, Prefix: wsPath(b.GCS.Prefix)}}, nil
	case b.Azure != nil:
		az := &protocol.AzureBackend{Account: b.Azure.Account, Container: b.Azure.Container, EndpointSuffix: b.Azure.EndpointSuffix, AccessTier: b.Azure.AccessTier}
		if repo.Spec.Credentials.Provider == string(credentials.ProviderAzureSAS) {
			az.Container = credentials.AzureWorkspaceContainer(b.Azure.Container, namespace, name)
			az.Prefix = strings.Trim(b.Azure.Prefix, "/")
		} else {
			az.Prefix = wsPath(b.Azure.Prefix)
		}
		return protocol.Backend{Azure: az}, nil
	case b.Filesystem != nil:
		return protocol.Backend{Filesystem: &protocol.FilesystemBackend{Path: "/" + wsPath(b.Filesystem.Path)}}, nil
	}
	return protocol.Backend{}, fmt.Errorf("snapshot repository %s/%s has no backend", repo.Namespace, repo.Name)
}

// Provider returns the credential provider of a repository.
func Provider(repo *wsnapv1.SnapshotRepository) (credentials.Provider, error) {
	spec := repo.Spec.Credentials
	switch credentials.ProviderType(spec.Provider) {
	case "", credentials.ProviderStatic:
		return credentials.Static{}, nil
	case credentials.ProviderS3STS:
		p := credentials.S3STS{}
		if spec.STS != nil {
			p.Endpoint, p.RoleARN, p.Region = spec.STS.Endpoint, spec.STS.RoleARN, spec.STS.Region
		}
		if p.Endpoint == "" && repo.Spec.Backend.S3 != nil && repo.Spec.Backend.S3.Endpoint != "" &&
			repo.Spec.Backend.S3.Endpoint != "s3.amazonaws.com" {
			// S3-compatible stores serve STS on the S3 endpoint.
			scheme := "https://"
			if repo.Spec.Backend.S3.Insecure {
				scheme = "http://"
			}
			p.Endpoint = scheme + repo.Spec.Backend.S3.Endpoint
		}
		return p, nil
	case credentials.ProviderGCSDownscoped:
		return credentials.GCSDownscoped{}, nil
	case credentials.ProviderAzureSAS:
		p := credentials.AzureSAS{}
		if spec.AzureSAS != nil {
			p.ServiceURL = spec.AzureSAS.ServiceURL
		}
		return p, nil
	}
	return nil, fmt.Errorf("unknown credential provider %q", spec.Provider)
}

// Engine returns the protocol engine of a repository.
func Engine(repo *wsnapv1.SnapshotRepository) protocol.Engine {
	return protocol.Engine{Type: protocol.EngineType(repo.Spec.Engine.Type), Command: repo.Spec.Engine.Command}
}

// Interval returns the snapshot interval with its default.
func Interval(repo *wsnapv1.SnapshotRepository) time.Duration {
	if d := repo.Spec.Schedule.Interval.Duration; d > 0 {
		return d
	}
	return 15 * time.Minute
}

// KeepLast returns the retention with its default.
func KeepLast(repo *wsnapv1.SnapshotRepository) int {
	if n := repo.Spec.Retention.KeepLast; n > 0 {
		return int(n)
	}
	return 10
}

// KeepDaily returns retention.keepDaily with its default (7).
func KeepDaily(repo *wsnapv1.SnapshotRepository) int {
	if n := repo.Spec.Retention.KeepDaily; n != nil {
		return int(*n)
	}
	return 7
}

// OperationTimeout returns spec.operationTimeout with its default (30m).
func OperationTimeout(repo *wsnapv1.SnapshotRepository) time.Duration {
	if d := repo.Spec.OperationTimeout.Duration; d > 0 {
		return d
	}
	return 30 * time.Minute
}

// TTL returns the credential lifetime with its default.
func TTL(repo *wsnapv1.SnapshotRepository) time.Duration {
	if d := repo.Spec.Credentials.TTL.Duration; d > 0 {
		return d
	}
	return time.Hour
}
