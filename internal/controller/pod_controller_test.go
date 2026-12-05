package controller

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
)

func TestPodWithDifferentRepositoryCannotProtectWorkspaceVolume(t *testing.T) {
	const namespace = "team-a"
	ws := &wsnapv1.Workspace{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "ws1"},
		Spec: wsnapv1.WorkspaceSpec{RepositoryName: "original-repo"}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "other-repo-pod", UID: "pod-uid",
		Labels: map[string]string{wsnapv1.LabelWorkspace: "ws1", wsnapv1.LabelRepository: "other-repo"}},
		Spec: corev1.PodSpec{NodeName: "node-1", Volumes: []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "data", UID: "claim-uid"},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"}}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-1", UID: "pv-uid"},
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			ClaimRef: &corev1.ObjectReference{Namespace: namespace, Name: claim.Name, UID: claim.UID}}}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = wsnapv1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ws, pod, claim, pv).
		WithStatusSubresource(&wsnapv1.Workspace{}, &corev1.PersistentVolume{}).Build()
	r := &PodReconciler{Client: c, Reader: c}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: pod.Name}})
	if err == nil || !strings.Contains(err.Error(), "workspace team-a/ws1 uses repository original-repo, but pod asks for other-repo") {
		t.Fatalf("pod with a different repository was accepted for the existing workspace: %v", err)
	}
	var got corev1.PersistentVolume
	if err := c.Get(context.Background(), client.ObjectKey{Name: pv.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || got.Labels[wsnapv1.LabelProtected] != "" {
		t.Fatalf("mismatched pod protected the PV: policy %s, labels %v", got.Spec.PersistentVolumeReclaimPolicy, got.Labels)
	}
	var current wsnapv1.Workspace
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ws), &current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Volume != nil {
		t.Fatalf("mismatched pod set workspace volume: %+v", current.Status.Volume)
	}
}
