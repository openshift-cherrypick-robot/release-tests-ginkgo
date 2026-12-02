package tlsscanner

import (
	"os"
	"strings"
)

// fipsEnabledPath is the kernel file that reports FIPS mode.
// Overridable in tests.
var fipsEnabledPath = "/proc/sys/crypto/fips_enabled"

// lookupEnv is os.LookupEnv, overridable in tests.
var lookupEnv = os.LookupEnv

// FIPSEnabled reports whether this process is running on a FIPS node.
// Detection matches the OpenShift Pipelines operator console plugin:
//
//  1. FIPS_ENABLED, when set (1/true/yes or 0/false/no)
//  2. /proc/sys/crypto/fips_enabled ("1" on, "0" off)
//
// Unknown status is treated as FIPS. The suite runs in a pod and may not
// have a kubeconfig, so this does not call oc or read another pod.
func FIPSEnabled() bool {
	if v, ok := lookupEnv("FIPS_ENABLED"); ok {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "1", "true", "yes":
			return true
		case "0", "false", "no":
			return false
		}
		return true
	}
	data, err := os.ReadFile(fipsEnabledPath)
	if err != nil {
		return true
	}
	return strings.TrimSpace(string(data)) != "0"
}
