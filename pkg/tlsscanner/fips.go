package tlsscanner

import (
	"fmt"
	"log"
	"strings"

	. "github.com/onsi/gomega"

	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/cmd"
)

// NodeFIPSEnabled reports whether the cluster node running the scanner pod
// booted in FIPS mode. The test process itself is not consulted: a laptop
// running the suite against a remote cluster does not share that kernel.
//
// /proc/sys/crypto/fips_enabled is the kernel flag (1 = FIPS). Hosted clusters
// do not copy this into install-config or a node label, so the running node is
// the source of truth. X25519MLKEM768 is not FIPS-approved and the operator
// removes it on these nodes.
func NodeFIPSEnabled(podName string) bool {
	res := cmd.MustSucceed(
		"oc", "exec", "-n", ScannerNamespace, podName, "--",
		"/bin/sh", "-c", "cat /proc/sys/crypto/fips_enabled",
	)
	enabled, err := parseFIPSEnabled(res.Stdout())
	Expect(err).NotTo(HaveOccurred(),
		"scanner pod %q returned an unreadable fips_enabled value %q", podName, res.Stdout())
	log.Printf("Cluster node FIPS mode from pod %q: fips_enabled=%t", podName, enabled)
	return enabled
}

// parseFIPSEnabled interprets the contents of /proc/sys/crypto/fips_enabled.
func parseFIPSEnabled(output string) (bool, error) {
	switch strings.TrimSpace(output) {
	case "1":
		return true, nil
	case "0":
		return false, nil
	default:
		return false, fmt.Errorf("unexpected fips_enabled contents %q", strings.TrimSpace(output))
	}
}
