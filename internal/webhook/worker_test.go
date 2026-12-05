package webhook

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
)

func pvcPod(claim string) *corev1.Pod {
	return labeledPod(func(p *corev1.Pod) {
		p.Spec.Volumes[0].VolumeSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}
	})
}

func TestWorkerModeAddsOnlyAGate(t *testing.T) {
	p := pvcPod("data")
	wcfg := cfg
	wcfg.ExecutionMode = wsnapv1.ExecutionWorker
	if err := Mutate(p, wcfg); err != nil {
		t.Fatal(err)
	}
	if len(p.Spec.InitContainers) != 1 || p.Spec.InitContainers[0].Name != "wsnap-gate" || p.Spec.InitContainers[0].RestartPolicy != nil {
		t.Fatalf("want one plain gate init container, got %+v", p.Spec.InitContainers)
	}
	for _, v := range p.Spec.Volumes {
		if v.Projected != nil {
			t.Fatalf("worker-mode workload got a token volume: %+v", v)
		}
	}
	if m := p.Spec.InitContainers[0].VolumeMounts; len(m) != 1 || !m[0].ReadOnly {
		t.Errorf("gate must mount only the workspace, read-only: %+v", m)
	}
}

func TestWorkerModeRefusesUnsharableVolumes(t *testing.T) {
	wcfg := cfg
	wcfg.ExecutionMode = wsnapv1.ExecutionWorker
	if err := Mutate(labeledPod(), wcfg); err == nil {
		t.Error("an emptyDir workspace was admitted in worker mode")
	}
	rwop := labeledPod(func(p *corev1.Pod) {
		p.Spec.Volumes[0].VolumeSource = corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{
			VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod}}}}}
	})
	if err := Mutate(rwop, wcfg); err == nil {
		t.Error("a ReadWriteOncePod ephemeral claim was admitted in worker mode")
	}
}

func TestEphemeralBlockClaimDeniedInBothModes(t *testing.T) {
	block := corev1.PersistentVolumeBlock
	for _, mode := range []string{"sidecar", wsnapv1.ExecutionWorker} {
		t.Run(mode, func(t *testing.T) {
			p := labeledPod(func(p *corev1.Pod) {
				p.Spec.Volumes[0].VolumeSource = corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{
					VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{Spec: corev1.PersistentVolumeClaimSpec{VolumeMode: &block}}}}
			})
			config := cfg
			config.ExecutionMode = mode
			if err := Mutate(p, config); err == nil || !strings.Contains(err.Error(), "filesystem mount") {
				t.Fatalf("Block template mutation error = %v, want filesystem mount refusal", err)
			}
		})
	}
}

func handle(t *testing.T, h *Handler, p *corev1.Pod) admission.Response {
	t.Helper()
	raw, _ := json.Marshal(p)
	return h.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: p.Namespace, Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}}})
}

func TestPodUpdateCannotChangeWorkspaceIdentity(t *testing.T) {
	h := &Handler{Config: cfg, Decoder: admission.NewDecoder(clientgoscheme.Scheme)}
	cases := []struct {
		name   string
		change func(*corev1.Pod)
	}{
		{"workspace label", func(p *corev1.Pod) { p.Labels[wsnapv1.LabelWorkspace] = "other" }},
		{"remove workspace label", func(p *corev1.Pod) { delete(p.Labels, wsnapv1.LabelWorkspace) }},
		{"repository label", func(p *corev1.Pod) { p.Labels[wsnapv1.LabelRepository] = "other" }},
		{"volume annotation", func(p *corev1.Pod) { p.Annotations = map[string]string{wsnapv1.AnnotationVolume: "other"} }},
		{"sidecar annotation", func(p *corev1.Pod) { p.Annotations = map[string]string{wsnapv1.AnnotationSidecar: "other"} }},
		{"job label", func(p *corev1.Pod) { p.Labels[wsnapv1.LabelJob] = wsnapv1.JobWorker }},
		{"job workspace label", func(p *corev1.Pod) { p.Labels[wsnapv1.LabelJobWorkspace] = "other" }},
		{"managed by label", func(p *corev1.Pod) { p.Labels[wsnapv1.LabelManagedBy] = wsnapv1.ManagedByValue }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := labeledPod()
			updated := old.DeepCopy()
			tc.change(updated)
			before, _ := json.Marshal(old)
			after, _ := json.Marshal(updated)
			res := h.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
				Namespace: updated.Namespace, Operation: admissionv1.Update,
				OldObject: runtime.RawExtension{Raw: before}, Object: runtime.RawExtension{Raw: after}}})
			if res.Allowed || !strings.Contains(res.Result.Message, "immutable after Pod creation") {
				t.Fatalf("identity update allowed=%v, message=%q", res.Allowed, res.Result.Message)
			}
		})
	}
	old := labeledPod()
	updated := old.DeepCopy()
	updated.Labels["example.com/ordinary"] = "new"
	before, _ := json.Marshal(old)
	after, _ := json.Marshal(updated)
	res := h.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: updated.Namespace, Operation: admissionv1.Update,
		OldObject: runtime.RawExtension{Raw: before}, Object: runtime.RawExtension{Raw: after}}})
	if !res.Allowed {
		t.Fatalf("unrelated metadata update denied: %s", res.Result.Message)
	}
	old = labeledPod(func(p *corev1.Pod) { delete(p.Labels, wsnapv1.LabelWorkspace) })
	updated = old.DeepCopy()
	updated.Labels[wsnapv1.LabelWorkspace] = "ws"
	before, _ = json.Marshal(old)
	after, _ = json.Marshal(updated)
	res = h.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: updated.Namespace, Operation: admissionv1.Update,
		OldObject: runtime.RawExtension{Raw: before}, Object: runtime.RawExtension{Raw: after}}})
	if res.Allowed || !strings.Contains(res.Result.Message, "wsnap.dev/workspace is immutable") {
		t.Fatalf("adding workspace label after creation allowed=%v, message=%q", res.Allowed, res.Result.Message)
	}
}

func TestExistingWorkspaceRejectsDifferentPodRepository(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := wsnapv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	ws := &wsnapv1.Workspace{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "ws"},
		Spec: wsnapv1.WorkspaceSpec{RepositoryName: "repo"}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ws).Build()
	h := &Handler{Config: cfg, Reader: c, Decoder: admission.NewDecoder(scheme)}
	p := labeledPod(func(p *corev1.Pod) { p.Labels[wsnapv1.LabelRepository] = "other-repo" })
	if r := handle(t, h, p); r.Allowed || !strings.Contains(r.Result.Message, "workspace ws uses repository repo, but pod asks for other-repo") {
		t.Fatalf("mismatched Pod admission = allowed %v, message %q", r.Allowed, r.Result.Message)
	}
	p.Labels[wsnapv1.LabelRepository] = "repo"
	if r := handle(t, h, p); !r.Allowed {
		t.Fatalf("matching Pod was refused: %s", r.Result.Message)
	}
}

func TestWorkerModeRefusesReadWriteOncePodClaims(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = wsnapv1.AddToScheme(scheme)
	claim := func(name string, mode corev1.PersistentVolumeAccessMode) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name},
			Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{mode}}}
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&wsnapv1.Workspace{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "ws"},
			Spec: wsnapv1.WorkspaceSpec{RepositoryName: "repo", Execution: wsnapv1.WorkspaceExecutionSpec{Mode: wsnapv1.ExecutionWorker}}},
		claim("rwop", corev1.ReadWriteOncePod), claim("rwo", corev1.ReadWriteOnce)).Build()
	h := &Handler{Config: cfg, Reader: c, Decoder: admission.NewDecoder(scheme)}
	if r := handle(t, h, pvcPod("rwop")); r.Allowed || !strings.Contains(r.Result.Message, "ReadWriteOncePod") {
		t.Errorf("ReadWriteOncePod claim: allowed=%v %s", r.Allowed, r.Result.Message)
	}
	if r := handle(t, h, pvcPod("rwo")); !r.Allowed {
		t.Errorf("ReadWriteOnce claim refused: %s", r.Result.Message)
	}
	if r := handle(t, h, pvcPod("not-created-yet")); !r.Allowed {
		t.Errorf("a claim created after the Pod was refused: %s", r.Result.Message)
	}
}

func TestStandaloneBlockClaimDeniedInBothModes(t *testing.T) {
	block := corev1.PersistentVolumeBlock
	for _, mode := range []string{"sidecar", wsnapv1.ExecutionWorker} {
		t.Run(mode, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := clientgoscheme.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := wsnapv1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "data"},
				Spec: corev1.PersistentVolumeClaimSpec{VolumeMode: &block}}
			ws := &wsnapv1.Workspace{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "ws"},
				Spec: wsnapv1.WorkspaceSpec{RepositoryName: "repo", Execution: wsnapv1.WorkspaceExecutionSpec{Mode: mode}}}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(claim, ws).Build()
			h := &Handler{Config: cfg, Reader: c, Decoder: admission.NewDecoder(scheme)}
			if r := handle(t, h, pvcPod("data")); r.Allowed || !strings.Contains(r.Result.Message, "filesystem mount") {
				t.Fatalf("Block claim admission = allowed %v, message %q", r.Allowed, r.Result.Message)
			}
		})
	}
}

func TestWorkerModeReplacesABroughtGate(t *testing.T) {
	p := pvcPod("data")
	p.Spec.InitContainers = []corev1.Container{{Name: "wsnap-gate", Image: "busybox", Command: []string{"true"}}}
	wcfg := cfg
	wcfg.ExecutionMode = wsnapv1.ExecutionWorker
	if err := Mutate(p, wcfg); err != nil {
		t.Fatal(err)
	}
	if len(p.Spec.InitContainers) != 1 || p.Spec.InitContainers[0].Image != cfg.AgentImage || p.Spec.InitContainers[0].Command != nil {
		t.Fatalf("a gate the Pod brought was kept: %+v", p.Spec.InitContainers)
	}
}
