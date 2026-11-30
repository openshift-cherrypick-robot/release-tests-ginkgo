package operator_test

import (
	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck // dot import is idiomatic for Ginkgo

	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/config"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/operator"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/store"
)

var _ = Describe("Verify RBAC Resources and CA Bundle Configuration: PIPELINES-11", Serial, Ordered, ContinueOnFailure,
	Label("e2e", "operator", "admin", "rbac"), func() {

		BeforeAll(func() {
			lastNamespace = config.TargetNamespace
			operator.ValidateOperatorInstallStatus(sharedClients, store.GetCRNames())

			DeferCleanup(func() {
				patchNamespaceSync(true, true)
			})
		})

		It("Disable RBAC resource creation: PIPELINES-11-TC01", Label("sanity", "rbac-disable"), func() {
			patchNamespaceSync(true, true)
			operator.ValidateRBAC(sharedClients, store.GetCRNames())

			patchNamespaceSync(false, true)
			operator.ValidateRBACAfterDisable(sharedClients, store.GetCRNames())

			patchNamespaceSync(true, true)
			operator.ValidateRBAC(sharedClients, store.GetCRNames())
		})

		It("Independent CA Bundle ConfigMap creation control: PIPELINES-11-TC02", Label("sanity", "cabundle-control"), func() {
			patchNamespaceSync(true, true)
			operator.ValidateCABundleConfigMaps(sharedClients, store.GetCRNames())

			patchNamespaceSync(true, false)
			operator.ValidateCABundleConfigMaps(sharedClients, store.GetCRNames())
		})
	})

// patchNamespaceSync sets the typed NamespaceSync flags that replaced
// spec.params createRbacResource and createCABundleConfigMaps.
// rbacEnabled=false maps to createRbacResource=false: pipeline SA, SCC
// RoleBinding, and edit RoleBinding are all disabled.
func patchNamespaceSync(rbacEnabled, caBundles bool) {
	oc.UpdateTektonConfig(
		`{"spec":{"platforms":{"openshift":{"namespaceSync":{` +
			`"createPipelineSA":` + boolJSON(rbacEnabled) + `,` +
			`"createSCCRoleBinding":` + boolJSON(rbacEnabled) + `,` +
			`"createEditRoleBinding":` + boolJSON(rbacEnabled) + `,` +
			`"createCABundles":` + boolJSON(caBundles) +
			`}}}}}`)
}

func boolJSON(v bool) string {
	if v {
		return "true"
	}
	return "false"
}
