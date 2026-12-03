package workspace

import (
	"crypto/sha256"
	"encoding/hex"
)

// RequestJobName includes the request's UID, so a Job for a deleted request
// cannot serve a new request that reuses its name. Both the controller and
// broker use this name when checking which request a Job serves.
func RequestJobName(restore bool, namespace, name, uid string) string {
	h := sha256.New()
	for _, part := range []string{namespace, name, uid} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	kind := "s"
	if restore {
		kind = "r"
	}
	return "wsnap-req" + kind + "-" + hex.EncodeToString(h.Sum(nil))[:10]
}
