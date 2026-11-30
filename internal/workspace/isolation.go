package workspace

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	wsnapv1 "github.com/chrisyifanjin/wsnap/api/v1alpha1"
)

// CheckIsolation refuses a workspace Pod whose workload containers could
// reach the agent's secrets or the Kubernetes API. The webhook (at
// admission) and the broker (at every request) apply the same rules:
//
//   - no shared process namespace (it exposes the sidecar's /proc);
//   - no workload-mounted hostPath volumes or privileged workload containers,
//     which can read the agent's projected token from the node;
//   - no ephemeral container that targets the sidecar;
//   - no workload container (init, regular or ephemeral) that mounts a
//     volume the sidecar mounts, except the workspace volume and ConfigMap
//     volumes: the wsnap token, and the sidecar's state directory, which
//     holds the engine's configuration with storage credentials;
//   - unless allowAPIToken, no workload container that mounts any projected
//     service account token outside the broker's audience. An explicit
//     audience can still be the API server's accepted audience.
func CheckIsolation(pod *corev1.Pod, audience string, allowAPIToken bool) error {
	if sharesProcesses(pod) {
		return fmt.Errorf("shareProcessNamespace and hostPID let the workload read the sidecar's environment and files through /proc; turn them off")
	}
	sidecar := SidecarName(pod)
	if err := CheckHostAccess(pod, sidecar); err != nil {
		return err
	}
	workspaceVolume := pod.Annotations[wsnapv1.AnnotationVolume]
	if workspaceVolume == "" {
		workspaceVolume = wsnapv1.DefaultVolumeName
	}
	wsnapTokens, otherTokens := tokenVolumes(pod, audience)
	private := map[string]string{} // volume name -> why it is private
	for name := range wsnapTokens {
		private[name] = "the wsnap token"
	}
	configMaps := map[string]bool{}
	for _, v := range pod.Spec.Volumes {
		if v.ConfigMap != nil {
			configMaps[v.Name] = true
		}
	}
	for _, c := range pod.Spec.InitContainers {
		if c.Name != sidecar {
			continue
		}
		for _, m := range c.VolumeMounts {
			if m.Name != workspaceVolume && !configMaps[m.Name] && private[m.Name] == "" {
				private[m.Name] = "a volume of the " + sidecar + " container"
			}
		}
	}
	for _, ec := range pod.Spec.EphemeralContainers {
		if ec.TargetContainerName == sidecar {
			return fmt.Errorf("ephemeral container %q targets %q and would share its process namespace", ec.Name, sidecar)
		}
	}
	return eachWorkloadMount(pod, sidecar, func(kind, name string, m corev1.VolumeMount) error {
		if why := private[m.Name]; why != "" {
			return fmt.Errorf("%s %q mounts volume %q (%s); only the %q container may", kind, name, m.Name, why, sidecar)
		}
		return serviceAccountTokenError(kind, name, m, otherTokens, allowAPIToken)
	})
}

// CheckWorkerIsolation applies to a workload Pod whose snapshot agent runs
// in a separate Job. No container in this Pod may receive a wsnap token:
// only the controller-created worker Job may authenticate as an agent.
func CheckWorkerIsolation(pod *corev1.Pod, audience string, allowAPIToken bool) error {
	if sharesProcesses(pod) {
		return fmt.Errorf("shareProcessNamespace and hostPID are not allowed in worker mode")
	}
	if err := CheckHostAccess(pod, ""); err != nil {
		return err
	}
	wsnapTokens, otherTokens := tokenVolumes(pod, audience)
	if len(wsnapTokens) > 0 {
		return fmt.Errorf("workload Pod may not project a wsnap token in worker mode")
	}
	return eachWorkloadMount(pod, "", func(kind, name string, m corev1.VolumeMount) error {
		return serviceAccountTokenError(kind, name, m, otherTokens, allowAPIToken)
	})
}

func sharesProcesses(pod *corev1.Pod) bool {
	return ptr.Deref(pod.Spec.ShareProcessNamespace, false) || pod.Spec.HostPID
}

// CheckHostAccess refuses untrusted containers that can reach node storage.
// The trusted container may mount a hostPath for the filesystem backend.
func CheckHostAccess(pod *corev1.Pod, trustedContainer string) error {
	hostPaths := map[string]bool{}
	for _, v := range pod.Spec.Volumes {
		if v.HostPath != nil {
			hostPaths[v.Name] = true
		}
	}
	if err := eachWorkloadMount(pod, trustedContainer, func(kind, name string, m corev1.VolumeMount) error {
		if hostPaths[m.Name] {
			return fmt.Errorf("%s %q mounts hostPath volume %q, which can expose the wsnap agent's token on the node", kind, name, m.Name)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, list := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, c := range list {
			if c.Name != trustedContainer && c.SecurityContext != nil && ptr.Deref(c.SecurityContext.Privileged, false) {
				return fmt.Errorf("privileged workload container %q can access the node and the wsnap agent's token", c.Name)
			}
		}
	}
	for _, c := range pod.Spec.EphemeralContainers {
		if c.SecurityContext != nil && ptr.Deref(c.SecurityContext.Privileged, false) {
			return fmt.Errorf("privileged ephemeral container %q can access the node and the wsnap agent's token", c.Name)
		}
	}
	return nil
}

// tokenVolumes finds projected service account tokens for the broker and
// for every other audience. A nonempty audience can authenticate to the
// API server, depending on its configuration.
func tokenVolumes(pod *corev1.Pod, audience string) (wsnapTokens, otherTokens map[string]bool) {
	wsnapTokens, otherTokens = map[string]bool{}, map[string]bool{}
	for _, v := range pod.Spec.Volumes {
		if v.Projected == nil {
			continue
		}
		for _, src := range v.Projected.Sources {
			if t := src.ServiceAccountToken; t != nil {
				switch t.Audience {
				case audience:
					wsnapTokens[v.Name] = true
				default:
					otherTokens[v.Name] = true
				}
			}
		}
	}
	return wsnapTokens, otherTokens
}

func serviceAccountTokenError(kind, name string, m corev1.VolumeMount, otherTokens map[string]bool, allowAPIToken bool) error {
	if otherTokens[m.Name] && !allowAPIToken {
		return fmt.Errorf("%s %q mounts volume %q, a service account token outside wsnap's broker audience; untrusted containers must not hold one", kind, name, m.Name)
	}
	return nil
}

// eachWorkloadMount calls fn for every volume mount of every container
// (init, regular and ephemeral) except the agent container named skip.
func eachWorkloadMount(pod *corev1.Pod, skip string, fn func(kind, name string, m corev1.VolumeMount) error) error {
	for _, list := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, c := range list {
			if c.Name == skip {
				continue
			}
			for _, m := range c.VolumeMounts {
				if err := fn("container", c.Name, m); err != nil {
					return err
				}
			}
		}
	}
	for _, ec := range pod.Spec.EphemeralContainers {
		for _, m := range ec.VolumeMounts {
			if err := fn("ephemeral container", ec.Name, m); err != nil {
				return err
			}
		}
	}
	return nil
}
