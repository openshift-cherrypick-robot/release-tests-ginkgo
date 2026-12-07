package tlsscanner

import (
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/cmd"
)

// fipsEnabledPath is the kernel file that reports FIPS mode.
// Overridable in tests.
var fipsEnabledPath = "/proc/sys/crypto/fips_enabled"

// lookupEnv is os.LookupEnv, overridable in tests.
var lookupEnv = os.LookupEnv

// readPodFIPS reads fipsEnabledPath from a container. Overridable in tests.
var readPodFIPS = func(namespace, pod, container string) (string, error) {
	result := cmd.Run("oc", "exec", "-n", namespace, pod, "-c", container, "--",
		"/bin/sh", "-c", "cat "+fipsEnabledPath)
	if result.ExitCode != 0 {
		return "", fmt.Errorf("oc exec %s/%s: %s", namespace, pod, strings.TrimSpace(result.Stderr()))
	}
	return result.Stdout(), nil
}

// FIPSEnabled reports whether this process is running on a FIPS node.
// Detection matches the OpenShift Pipelines operator console plugin:
//
//  1. FIPS_ENABLED, when set (1/true/yes or 0/false/no)
//  2. /proc/sys/crypto/fips_enabled ("1" on, "0" off)
//
// Unknown status is treated as FIPS. The TLS suite uses this only when the
// scanner pod's flag cannot be read. The ginkgo process may be outside the
// cluster under test.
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

// ScannerPodFIPS reads /proc/sys/crypto/fips_enabled inside the scanner pod.
// That pod runs on the cluster under test. ok is false when the file cannot
// be read or its contents are neither 0 nor 1.
func ScannerPodFIPS(podName string) (enabled bool, ok bool) {
	out, err := readPodFIPS(ScannerNamespace, podName, scannerContainerName)
	if err != nil {
		log.Printf("could not read FIPS from scanner pod %s: %v", podName, err)
		return false, false
	}
	switch strings.TrimSpace(out) {
	case "1":
		log.Printf("scanner pod %s fips_enabled=1", podName)
		return true, true
	case "0":
		log.Printf("scanner pod %s fips_enabled=0", podName)
		return false, true
	default:
		log.Printf("scanner pod %s fips_enabled=%q is not 0 or 1", podName, strings.TrimSpace(out))
		return false, false
	}
}
