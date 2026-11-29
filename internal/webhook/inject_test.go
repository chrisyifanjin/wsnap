package webhook

import (
	"strings"
	"testing"
	"time"

	"github.com/chrisyifanjin/wsnap/internal/agentpod"
	"github.com/chrisyifanjin/wsnap/internal/workspace"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
)

var cfg = Config{AgentImage: "agent:1", BrokerURL: "http://b", Audience: "wsnap"}

func labeledPod(mutate ...func(*corev1.Pod)) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns",
			Labels: map[string]string{wsnapv1.LabelWorkspace: "ws", wsnapv1.LabelRepository: "repo"}},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "agent", Image: "any/agent:latest",
				VolumeMounts: []corev1.VolumeMount{{Name: "workspace", MountPath: "/home/agent"}}}},
			Volumes: []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
		},
	}
	for _, m := range mutate {
		m(p)
	}
	return p
}

func TestInjectsSidecarIntoAnyAgentImage(t *testing.T) {
	p := labeledPod(func(p *corev1.Pod) {
		p.Spec.InitContainers = []corev1.Container{{Name: "setup", Image: "busybox"}}
		p.Annotations = map[string]string{AnnotationQuiesceTimeout: "5s"}
	})
	if err := Mutate(p, cfg); err != nil {
		t.Fatal(err)
	}
	sc := p.Spec.InitContainers[0]
	if sc.Name != "wsnap" || *sc.RestartPolicy != corev1.ContainerRestartPolicyAlways || sc.StartupProbe == nil {
		t.Fatalf("sidecar not injected first as a native sidecar: %+v", p.Spec.InitContainers)
	}
	if p.Spec.InitContainers[1].Name != "setup" {
		t.Error("the user's init container was not kept after the sidecar")
	}
	args := strings.Join(sc.Args, " ")
	if !strings.Contains(args, "--quiesce-timeout=5s") || !strings.Contains(args, "--broker-url=http://b") {
		t.Errorf("args = %s", args)
	}
	// 30s for the workload to exit + 50s final snapshot + 10s margin.
	if *p.Spec.AutomountServiceAccountToken || *p.Spec.TerminationGracePeriodSeconds < 90 {
		t.Errorf("automount %v grace %d", *p.Spec.AutomountServiceAccountToken, *p.Spec.TerminationGracePeriodSeconds)
	}
	if sc.SecurityContext == nil || !*sc.SecurityContext.ReadOnlyRootFilesystem || sc.SecurityContext.Capabilities.Drop[0] != "ALL" {
		t.Errorf("injected sidecar is not hardened: %+v", sc.SecurityContext)
	}
	if p.Spec.Containers[0].Image != "any/agent:latest" || len(p.Spec.Containers[0].VolumeMounts) != 1 {
		t.Error("the workload container was changed")
	}
	before := len(p.Spec.InitContainers)
	if err := Mutate(p, cfg); err != nil || len(p.Spec.InitContainers) != before {
		t.Errorf("second mutation not idempotent: %v, %d init containers", err, len(p.Spec.InitContainers))
	}
}

func TestTLSInjection(t *testing.T) {
	p := labeledPod()
	c := cfg
	c.BrokerURL, c.CAConfigMap = "https://b", "wsnap-ca"
	if err := Mutate(p, c); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(p.Spec.InitContainers[0].Args, " "), "--ca-file=/var/run/wsnap-ca/ca.crt") || !hasVolume(p, agentpod.CAVolume) {
		t.Error("CA not wired into the sidecar")
	}
}

// TestFailClosed: Pods that cannot be protected are refused.
func TestFailClosed(t *testing.T) {
	cases := map[string]*corev1.Pod{
		"no workspace volume": labeledPod(func(p *corev1.Pod) { p.Spec.Volumes = nil }),
		"API token mounted":   labeledPod(func(p *corev1.Pod) { p.Spec.AutomountServiceAccountToken = ptr.To(true) }),
		"invalid workspace":   labeledPod(func(p *corev1.Pod) { p.Labels[wsnapv1.LabelWorkspace] = "Not_A_Label" }),
		"no repository":       labeledPod(func(p *corev1.Pod) { delete(p.Labels, wsnapv1.LabelRepository) }),
		"sidecar as a regular container": labeledPod(func(p *corev1.Pod) {
			p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "wsnap"})
		}),
		"opt-out without a sidecar": labeledPod(func(p *corev1.Pod) { p.Annotations = map[string]string{AnnotationInject: "false"} }),
		"own sidecar without startupProbe": labeledPod(func(p *corev1.Pod) {
			p.Spec.InitContainers = []corev1.Container{{Name: "wsnap", RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways)}}
		}),
		"workload mounts the token": labeledPod(func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "tok", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: "wsnap", Path: "t"}}}}}})
			p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "tok", MountPath: "/t"})
		}),
		"bad final timeout":    labeledPod(func(p *corev1.Pod) { p.Annotations = map[string]string{AnnotationFinalTimeout: "soon"} }),
		"shared PID namespace": labeledPod(func(p *corev1.Pod) { p.Spec.ShareProcessNamespace = ptr.To(true) }),
		"host PID namespace":   labeledPod(func(p *corev1.Pod) { p.Spec.HostPID = true }),
		"hostPath volume": labeledPod(func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "node-pods", VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/kubelet/pods"}}})
			p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts,
				corev1.VolumeMount{Name: "node-pods", MountPath: "/node-pods"})
		}),
		"privileged workload": labeledPod(func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
		}),
	}
	for name, p := range cases {
		t.Run(name, func(t *testing.T) {
			if err := Mutate(p, cfg); err == nil {
				t.Fatal("admitted a pod that cannot be protected")
			}
		})
	}
}

func TestOwnSidecarIsValidatedNotReplaced(t *testing.T) {
	p := labeledPod(func(p *corev1.Pod) {
		p.Spec.InitContainers = []corev1.Container{{Name: "wsnap", Image: "my/agent", RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
			StartupProbe: &corev1.Probe{}}}
	})
	if err := Mutate(p, cfg); err != nil {
		t.Fatal(err)
	}
	if len(p.Spec.InitContainers) != 1 || p.Spec.InitContainers[0].Image != "my/agent" {
		t.Errorf("own sidecar replaced: %+v", p.Spec.InitContainers)
	}
}

func TestSidecarOnlyHostPathAllowed(t *testing.T) {
	p := labeledPod(func(p *corev1.Pod) {
		p.Annotations = map[string]string{AnnotationInject: "false"}
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "backend", VolumeSource: corev1.VolumeSource{
			HostPath: &corev1.HostPathVolumeSource{Path: "/var/wsnap-backend"}}})
		p.Spec.InitContainers = []corev1.Container{{Name: "wsnap", RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
			StartupProbe: &corev1.Probe{}, VolumeMounts: []corev1.VolumeMount{{Name: "backend", MountPath: "/backend"}}}}
	})
	if err := Mutate(p, cfg); err != nil {
		t.Fatalf("sidecar-only backend mount was refused: %v", err)
	}
}

func TestOtherAudienceTokensNeedOptIn(t *testing.T) {
	for _, audience := range []string{"vault", "https://kubernetes.default.svc.cluster.local"} {
		t.Run(audience, func(t *testing.T) {
			makePod := func() *corev1.Pod {
				return labeledPod(func(p *corev1.Pod) {
					p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "other-token", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
						Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: audience, Path: "t"}}}}}})
					p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "other-token", MountPath: "/v"})
				})
			}
			if err := Mutate(makePod(), cfg); err == nil {
				t.Fatal("admitted a workload with a projected service account token")
			}
			allowed := cfg
			allowed.AllowAPIToken = true
			if err := Mutate(makePod(), allowed); err != nil {
				t.Fatalf("explicit token opt-in was refused: %v", err)
			}
		})
	}
}

func TestEphemeralContainersCannotReachTheSidecar(t *testing.T) {
	p := labeledPod()
	if err := Mutate(p, cfg); err != nil {
		t.Fatal(err)
	}
	debug := func(target string, mounts ...corev1.VolumeMount) *corev1.Pod {
		q := p.DeepCopy()
		q.Spec.EphemeralContainers = []corev1.EphemeralContainer{{TargetContainerName: target,
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug", VolumeMounts: mounts}}}
		return q
	}
	if err := ValidateEphemeral(debug("agent"), "wsnap", false); err != nil {
		t.Errorf("debugging the workload was refused: %v", err)
	}
	if err := ValidateEphemeral(debug("wsnap"), "wsnap", false); err == nil {
		t.Error("an ephemeral container may share the sidecar's process namespace")
	}
	if err := ValidateEphemeral(debug("agent", corev1.VolumeMount{Name: agentpod.TokenVolume, MountPath: "/t"}), "wsnap", false); err == nil {
		t.Error("an ephemeral container may mount the wsnap token")
	}
	privileged := debug("agent")
	privileged.Spec.EphemeralContainers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
	if err := ValidateEphemeral(privileged, "wsnap", false); err == nil {
		t.Error("a privileged ephemeral container may access the node")
	}
}

// TestSidecarIsRootWhateverThePodSays (reviewer #3 finding 1): with a
// Pod-level runAsUser the sidecar would create .wsnap as that uid, and
// root mover Jobs would then refuse the volume.
func TestSidecarIsRootWhateverThePodSays(t *testing.T) {
	p := labeledPod(func(p *corev1.Pod) {
		p.Spec.SecurityContext = &corev1.PodSecurityContext{RunAsUser: ptr.To[int64](1000), RunAsNonRoot: ptr.To(true)}
	})
	if err := Mutate(p, cfg); err != nil {
		t.Fatal(err)
	}
	sc := p.Spec.InitContainers[0].SecurityContext
	if sc == nil || ptr.Deref(sc.RunAsUser, -1) != 0 || ptr.Deref(sc.RunAsNonRoot, true) {
		t.Fatalf("sidecar security context %+v; want runAsUser 0 overriding the Pod", sc)
	}
	// A failed startup probe restarts the restore from zero; it must
	// outlast a mover Job (2 h) plus the restore.
	pr := p.Spec.InitContainers[0].StartupProbe
	if limit := time.Duration(pr.PeriodSeconds*pr.FailureThreshold) * time.Second; limit < 4*time.Hour {
		t.Fatalf("startup probe gives up after %s", limit)
	}
}

// TestWorkloadCannotReachAgentSecretsOrTheAPI (reviewer #4 finding 9).
func TestWorkloadCannotReachAgentSecretsOrTheAPI(t *testing.T) {
	vaultToken := corev1.Volume{Name: "vault", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
		Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: "vault", Path: "token"}}}}}}
	for _, tc := range []struct {
		name    string
		mutate  func(*corev1.Pod)
		allowed bool
	}{

		{"a token for another audience", func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, vaultToken)
			p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "vault", MountPath: "/vault"})
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := labeledPod(tc.mutate)
			if err := Mutate(p, cfg); (err == nil) != tc.allowed {
				t.Fatalf("Mutate err = %v, want allowed=%v", err, tc.allowed)
			}
		})
	}
	// The sidecar's state volume holds the engine configuration with
	// storage credentials. Inject first, then let the workload mount it.
	p := labeledPod()
	if err := Mutate(p, cfg); err != nil {
		t.Fatal(err)
	}
	p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: agentpod.StateVolume, MountPath: "/steal"})
	p.Annotations = map[string]string{AnnotationInject: "false"}
	if err := Mutate(p, cfg); err == nil {
		t.Fatal("a workload container that mounts the sidecar's state volume was admitted")
	}
}

// TestAdmissionPluginTokenIsRemoved: the ServiceAccount admission plugin
// runs before webhooks and has already mounted kube-api-access into every
// container (found by the e2e suite). The webhook removes it, as
// automountServiceAccountToken: false would have, and the result passes
// the isolation check that the broker also applies.
func TestAdmissionPluginTokenIsRemoved(t *testing.T) {
	apiToken := corev1.Volume{Name: "kube-api-access-4lnmt", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
		Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}}}}}
	p := labeledPod(func(p *corev1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, apiToken)
		p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: apiToken.Name, MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"})
	})
	if err := Mutate(p, cfg); err != nil {
		t.Fatal(err)
	}
	for _, v := range p.Spec.Volumes {
		if v.Name == apiToken.Name {
			t.Fatal("the API token volume is still in the Pod")
		}
	}
	for _, m := range p.Spec.Containers[0].VolumeMounts {
		if m.Name == apiToken.Name {
			t.Fatal("the agent container still mounts the API token")
		}
	}
	// Without the webhook (or with it bypassed), the broker's check refuses it.
	q := labeledPod()
	if err := Mutate(q, cfg); err != nil {
		t.Fatal(err)
	}
	q.Spec.Volumes = append(q.Spec.Volumes, apiToken)
	q.Spec.Containers[0].VolumeMounts = append(q.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: apiToken.Name, MountPath: "/t"})
	if err := workspace.CheckIsolation(q, "wsnap", false); err == nil {
		t.Fatal("the isolation check accepted a workload that mounts an API token")
	}
}

func TestManagedBrokerCAIsInjected(t *testing.T) {
	ca := func() []byte { return []byte("-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n") }
	c := cfg
	c.CABundle = ca
	p := labeledPod()
	if err := Mutate(p, c); err != nil {
		t.Fatal(err)
	}
	env := p.Spec.InitContainers[0].Env
	if len(env) != 1 || env[0].Name != "WSNAP_CA_PEM" || env[0].Value != string(ca()) {
		t.Fatalf("sidecar env = %+v; want the broker CA in WSNAP_CA_PEM", env)
	}
	c.CAConfigMap = "wsnap-ca" // an operator-provided CA wins
	p = labeledPod()
	if err := Mutate(p, c); err != nil {
		t.Fatal(err)
	}
	if env := p.Spec.InitContainers[0].Env; len(env) != 0 {
		t.Fatalf("both a ConfigMap CA and an inline CA: %+v", env)
	}
}

func TestOwnSidecarGetsTheManagedCA(t *testing.T) {
	c := cfg
	c.CABundle = func() []byte { return []byte("ca") }
	own := func(args ...string) *corev1.Pod {
		return labeledPod(func(p *corev1.Pod) {
			p.Spec.InitContainers = []corev1.Container{{Name: "wsnap", Image: "agent:1", Args: args,
				RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
				StartupProbe:  &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"ready"}}}}}}
		})
	}
	p := own("sidecar")
	if err := Mutate(p, c); err != nil {
		t.Fatal(err)
	}
	if env := p.Spec.InitContainers[0].Env; len(env) != 1 || env[0].Value != "ca" {
		t.Fatalf("own sidecar env = %+v", env)
	}
	p = own("sidecar", "--ca-file=/x/ca.crt")
	if err := Mutate(p, c); err != nil {
		t.Fatal(err)
	}
	if env := p.Spec.InitContainers[0].Env; len(env) != 0 {
		t.Fatalf("a sidecar with its own CA got another: %+v", env)
	}
}
