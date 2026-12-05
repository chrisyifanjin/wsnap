package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
	"github.com/chrisyifanjin/wsnap/internal/workspace"
)

// Handler is the Pod mutating webhook.
type Handler struct {
	Config  Config
	Reader  client.Reader
	Decoder admission.Decoder
}

func (h *Handler) Handle(ctx context.Context, req admission.Request) admission.Response {
	var pod corev1.Pod
	if err := h.Decoder.Decode(req, &pod); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	if pod.Namespace == "" {
		pod.Namespace = req.Namespace // generateName Pods have no namespace yet
	}
	if req.Operation == admissionv1.Update && req.SubResource == "" {
		var old corev1.Pod
		if err := h.Decoder.DecodeRaw(req.OldObject, &old); err != nil {
			return admission.Errored(http.StatusBadRequest, err)
		}
		_, wasWorkspace := old.Labels[wsnapv1.LabelWorkspace]
		_, isWorkspace := pod.Labels[wsnapv1.LabelWorkspace]
		if wasWorkspace || isWorkspace {
			if key := changedPodIdentity(&old, &pod); key != "" {
				return admission.Denied(fmt.Sprintf("wsnap: %s is immutable after Pod creation", key))
			}
		}
		return admission.Allowed("")
	}
	cfg := h.Config
	if name := pod.Labels[wsnapv1.LabelWorkspace]; name != "" && h.Reader != nil {
		var ws wsnapv1.Workspace
		if err := h.Reader.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: name}, &ws); err == nil {
			if ws.Spec.RepositoryName != pod.Labels[wsnapv1.LabelRepository] {
				return admission.Denied(fmt.Sprintf("wsnap: workspace %s uses repository %s, but pod asks for %s",
					name, ws.Spec.RepositoryName, pod.Labels[wsnapv1.LabelRepository]))
			}
			cfg.ExecutionMode = ws.Spec.ExecutionMode()
		} else if !apierrors.IsNotFound(err) {
			return admission.Errored(http.StatusServiceUnavailable, err)
		}
	}
	if req.SubResource == "ephemeralcontainers" {
		var err error
		if cfg.ExecutionMode == wsnapv1.ExecutionWorker {
			err = workspace.CheckWorkerIsolation(&pod, cfg.Audience, cfg.AllowAPIToken)
		} else {
			err = ValidateEphemeral(&pod, cfg.Audience, cfg.AllowAPIToken)
		}
		if err != nil {
			return admission.Denied("wsnap: " + err.Error())
		}
		return admission.Allowed("")
	}
	if h.Reader != nil {
		reason, err := h.unsupportedClaim(ctx, &pod, cfg.ExecutionMode)
		if err != nil {
			return admission.Errored(http.StatusServiceUnavailable, err)
		}
		if reason != "" {
			return admission.Denied("wsnap: " + reason)
		}
	}
	if err := Mutate(&pod, cfg); err != nil {
		return admission.Denied("wsnap: " + err.Error())
	}
	raw, err := json.Marshal(&pod)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, raw)
}

func changedPodIdentity(old, current *corev1.Pod) string {
	for _, key := range []string{wsnapv1.LabelWorkspace, wsnapv1.LabelRepository, wsnapv1.LabelJob,
		wsnapv1.LabelJobWorkspace, wsnapv1.LabelManagedBy} {
		if old.Labels[key] != current.Labels[key] {
			return key
		}
	}
	for _, key := range []string{wsnapv1.AnnotationVolume, wsnapv1.AnnotationSidecar} {
		if old.Annotations[key] != current.Annotations[key] {
			return key
		}
	}
	return ""
}

// unsupportedClaim rejects standalone PVC modes that cannot supply the
// filesystem mount used by every wsnap agent. Worker mode also rejects
// ReadWriteOncePod, which cannot be mounted by the worker Pod. A claim that
// does not exist yet is checked by the controller when the Pod is scheduled.
func (h *Handler) unsupportedClaim(ctx context.Context, pod *corev1.Pod, executionMode string) (string, error) {
	volName := pod.Annotations[wsnapv1.AnnotationVolume]
	if volName == "" {
		volName = wsnapv1.DefaultVolumeName
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name != volName || v.PersistentVolumeClaim == nil {
			continue
		}
		var claim corev1.PersistentVolumeClaim
		err := h.Reader.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: v.PersistentVolumeClaim.ClaimName}, &claim)
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		if !workspace.FilesystemVolumeMode(claim.Spec.VolumeMode) {
			return fmt.Sprintf("workspace claim %s uses Block volume mode; wsnap requires a filesystem mount", claim.Name), nil
		}
		if executionMode == wsnapv1.ExecutionWorker && slices.Contains(claim.Spec.AccessModes, corev1.ReadWriteOncePod) {
			return fmt.Sprintf("worker mode cannot share ReadWriteOncePod claim %s with a worker Pod", claim.Name), nil
		}
	}
	return "", nil
}
