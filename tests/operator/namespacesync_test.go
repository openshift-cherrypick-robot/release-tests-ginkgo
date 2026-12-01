package operator_test

import (
	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck // dot import is idiomatic for Ginkgo
	. "github.com/onsi/gomega"    //nolint:revive,staticcheck // dot import is idiomatic for Gomega
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/operator"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/store"
)

func newNamespace(labels map[string]string) string {
	ns := operator.NewNamespace(sharedClients, labels)
	lastNamespace = ns
	return ns
}

func primeNamespace(labels map[string]string) string {
	ns := operator.PrimeNamespace(sharedClients, labels)
	lastNamespace = ns
	return ns
}

func assertFlagToggle(field string, whileDisabled operator.SyncedResources) {
	witness := primeNamespace(nil)
	spec := operator.EnabledNamespaceSync()
	switch field {
	case "createPipelineSA":
		spec.CreatePipelineSA = false
	case "createCABundles":
		spec.CreateCABundles = false
	case "createEditRoleBinding":
		spec.CreateEditRoleBinding = false
	case "createSCCRoleBinding":
		spec.CreateSCCRoleBinding = false
	default:
		Fail("unknown namespaceSync field " + field)
	}
	spec.SecretBindings = []operator.SecretBinding{{SecretName: operator.SpecWitnessSecret}}
	operator.PutNamespaceSync(spec)
	operator.WaitUntilSpecLive(sharedClients, witness)

	ns := newNamespace(nil)
	operator.AssertSyncedPresent(sharedClients, ns, whileDisabled)
	operator.AssertSyncedStayAbsent(sharedClients, ns, whileDisabled)

	operator.PutNamespaceSync(operator.EnabledNamespaceSync())
	operator.AssertSyncedPresent(sharedClients, ns, operator.AllSynced)
}

var _ = Describe("Namespace sync and secret binding: PIPELINES-45",
	Serial, Ordered, ContinueOnFailure,
	Label("e2e", "operator", "admin", "namespacesync", "no-auto-namespace"), func() {

		var original []byte

		BeforeAll(func() {
			operator.ValidateOperatorInstallStatus(sharedClients, store.GetCRNames())
			original = operator.CurrentNamespaceSync()
			DeferCleanup(func() {
				operator.RestoreNamespaceSync(original)
			})
		})

		BeforeEach(func() {
			operator.RestoreNamespaceSync(original)
		})

		Describe("syncs pipeline SA, CA bundles, edit and SCC RoleBindings, and the ClusterInterceptors subject: PIPELINES-45-TC01",
			Label("sanity"), func() {
				It("creates them in a new namespace", func() {
					operator.PutNamespaceSync(operator.EnabledNamespaceSync())
					ns := newNamespace(nil)

					operator.AssertSyncedPresent(sharedClients, ns, operator.AllSynced)
					operator.ExpectInterceptorSubject(sharedClients, ns, true)

					sa, err := operator.GetPipelineSA(sharedClients, ns)
					Expect(err).NotTo(HaveOccurred())
					operator.ExpectOwnedByTektonConfig(sa.OwnerReferences)

					edit := operator.GetRoleBinding(sharedClients, ns, operator.EditRoleBindingName)
					operator.ExpectOwnedByTektonConfig(edit.OwnerReferences)
					Expect(edit.RoleRef.Kind).To(Equal("ClusterRole"))
					Expect(edit.RoleRef.Name).To(Equal("edit"))
					operator.ExpectPipelineSubject(edit.Subjects, ns)

					scc := operator.GetRoleBinding(sharedClients, ns, operator.SCCRoleBindingName)
					Expect(scc.RoleRef.Kind).To(Equal("ClusterRole"))
					Expect(scc.RoleRef.Name).To(Equal(operator.SCCClusterRoleName))
					operator.ExpectPipelineSubject(scc.Subjects, ns)
				})
			})

		Describe("createPipelineSA stays off until it is turned back on: PIPELINES-45-TC02", func() {
			// The SCC RoleBinding stays absent too: the controller defers it until the pipeline SA exists.
			It("leaves the pipeline SA and SCC RoleBinding absent, then restores them", func() {
				assertFlagToggle("createPipelineSA", operator.SyncedResources{CA: true, Edit: true})
			})
		})

		Describe("createCABundles stays off until it is turned back on: PIPELINES-45-TC03", func() {
			It("leaves the CA bundle ConfigMaps absent, then restores them", func() {
				assertFlagToggle("createCABundles", operator.SyncedResources{SA: true, Edit: true, SCC: true})
			})
		})

		Describe("createEditRoleBinding stays off until it is turned back on: PIPELINES-45-TC04", func() {
			It("leaves the edit RoleBinding absent, then restores it", func() {
				assertFlagToggle("createEditRoleBinding", operator.SyncedResources{SA: true, CA: true, SCC: true})
			})
		})

		Describe("createSCCRoleBinding stays off until it is turned back on: PIPELINES-45-TC05", func() {
			It("leaves the SCC RoleBinding absent, then restores it", func() {
				assertFlagToggle("createSCCRoleBinding", operator.SyncedResources{SA: true, CA: true, Edit: true})
			})
		})

		Describe("binds a named secret on both ServiceAccount lists and removes only that binding: PIPELINES-45-TC06",
			Label("sanity"), func() {
				It("binds, unbinds, and keeps a ref added by hand", func() {
					const (
						secretName = "release-test-quay-robot"
						unrelated  = "release-test-unrelated"
						userPull   = "user-managed-pull"
					)
					ns := newNamespace(nil)
					spec := operator.EnabledNamespaceSync()
					spec.SecretBindings = []operator.SecretBinding{{SecretName: secretName}}
					operator.PutNamespaceSync(spec)
					operator.AssertServiceAccountPresent(sharedClients, ns, operator.PipelineSAName)

					By("recording the rule without referencing a Secret that does not exist yet")
					operator.ExpectRuleRecordedButUnbound(sharedClients, ns, secretName)

					By("binding the Secret on imagePullSecrets and secrets once it exists")
					operator.CreateDockerConfigSecret(sharedClients, ns, secretName, nil)
					operator.CreateDockerConfigSecret(sharedClients, ns, unrelated, nil)
					operator.ExpectSecretBound(sharedClients, ns, secretName, true)
					operator.ExpectSecretBound(sharedClients, ns, unrelated, false)

					By("removing both references when the Secret is deleted")
					operator.DeleteSecret(sharedClients, ns, secretName)
					operator.ExpectSecretBound(sharedClients, ns, secretName, false)
					operator.ExpectSecretBound(sharedClients, ns, unrelated, false)

					By("binding it again when the Secret is recreated")
					operator.CreateDockerConfigSecret(sharedClients, ns, secretName, nil)
					operator.ExpectSecretBound(sharedClients, ns, secretName, true)

					By("dropping the managed ref when the rule is removed and keeping a ref added by hand")
					added := operator.AddImagePullSecret(sharedClients, ns, userPull)
					Expect(operator.HasLocalRef(added.ImagePullSecrets, userPull)).To(BeTrue())
					operator.PutNamespaceSync(operator.EnabledNamespaceSync())
					operator.ExpectManagedSecretRemoved(sharedClients, ns, secretName, unrelated, userPull)
				})
			})

		Describe("binds secrets labeled quay.io/robot-token and unbinds one when its label is removed: PIPELINES-45-TC07", func() {
			It("binds labeled Secrets and drops one when the label goes away", func() {
				const (
					labelKey  = "quay.io/robot-token"
					secretA   = "release-test-quay-robot-a"
					secretB   = "release-test-quay-robot-b"
					unrelated = "release-test-not-a-robot"
				)
				ns := newNamespace(nil)
				spec := operator.EnabledNamespaceSync()
				spec.SecretBindings = []operator.SecretBinding{{
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{labelKey: "true"}},
				}}
				operator.PutNamespaceSync(spec)
				operator.AssertServiceAccountPresent(sharedClients, ns, operator.PipelineSAName)

				operator.CreateDockerConfigSecret(sharedClients, ns, unrelated, nil)
				operator.CreateDockerConfigSecret(sharedClients, ns, secretA, map[string]string{labelKey: "true"})
				operator.CreateDockerConfigSecret(sharedClients, ns, secretB, map[string]string{labelKey: "true"})

				operator.ExpectSecretsBound(sharedClients, ns, map[string]bool{secretA: true, secretB: true, unrelated: false})

				By("removing the label from one Secret unbinds only that Secret")
				operator.RemoveSecretLabel(sharedClients, ns, secretB, labelKey)
				operator.ExpectSecretsBound(sharedClients, ns, map[string]bool{secretA: true, secretB: false, unrelated: false})
			})
		})

		Describe("recreates a deleted pipeline SA and RoleBinding, and puts a stripped secret ref back: PIPELINES-45-TC08", func() {
			It("heals the ServiceAccount, both RoleBindings, and the managed secret ref", func() {
				const secretName = "release-test-quay-robot"
				ns := newNamespace(nil)
				spec := operator.EnabledNamespaceSync()
				spec.SecretBindings = []operator.SecretBinding{{SecretName: secretName}}
				operator.PutNamespaceSync(spec)

				operator.AssertServiceAccountPresent(sharedClients, ns, operator.PipelineSAName)
				operator.AssertRoleBindingPresent(sharedClients, ns, operator.EditRoleBindingName)
				operator.AssertRoleBindingPresent(sharedClients, ns, operator.SCCRoleBindingName)
				operator.CreateDockerConfigSecret(sharedClients, ns, secretName, nil)
				operator.ExpectSecretBound(sharedClients, ns, secretName, true)

				By("deleting the pipeline SA")
				sa, err := operator.GetPipelineSA(sharedClients, ns)
				Expect(err).NotTo(HaveOccurred())
				previousSA := sa.UID
				operator.DeletePipelineSA(sharedClients, ns)
				operator.ExpectPipelineSARecreated(sharedClients, ns, previousSA, secretName)

				By("deleting the edit RoleBinding")
				editUID := operator.GetRoleBinding(sharedClients, ns, operator.EditRoleBindingName).UID
				operator.DeleteRoleBinding(sharedClients, ns, operator.EditRoleBindingName)
				operator.ExpectRoleBindingRecreated(sharedClients, ns, operator.EditRoleBindingName, editUID)

				By("deleting the SCC RoleBinding")
				sccUID := operator.GetRoleBinding(sharedClients, ns, operator.SCCRoleBindingName).UID
				operator.DeleteRoleBinding(sharedClients, ns, operator.SCCRoleBindingName)
				operator.ExpectRoleBindingRecreated(sharedClients, ns, operator.SCCRoleBindingName, sccUID)

				By("removing the managed secret ref from the SA")
				stripped := operator.StripSecretRef(sharedClients, ns, secretName)
				Expect(operator.HasLocalRef(stripped.ImagePullSecrets, secretName)).To(BeFalse())
				Expect(operator.HasObjRef(stripped.Secrets, secretName)).To(BeFalse())
				operator.ExpectSecretBound(sharedClients, ns, secretName, true)
			})
		})

		Describe("removes only the deleted namespace from the ClusterInterceptors binding: PIPELINES-45-TC09", func() {
			It("drops that subject and leaves the other namespace in place", func() {
				operator.PutNamespaceSync(operator.EnabledNamespaceSync())
				keep := newNamespace(nil)
				drop := newNamespace(nil)

				operator.AssertServiceAccountPresent(sharedClients, keep, operator.PipelineSAName)
				operator.AssertServiceAccountPresent(sharedClients, drop, operator.PipelineSAName)
				operator.ExpectInterceptorSubject(sharedClients, keep, true)
				operator.ExpectInterceptorSubject(sharedClients, drop, true)

				operator.DeleteNamespace(sharedClients, drop)
				operator.ExpectInterceptorSubject(sharedClients, drop, false)
				operator.ExpectInterceptorSubject(sharedClients, keep, true)
			})
		})

		Describe("syncs only namespaces selected by matchLabels: PIPELINES-45-TC10", func() {
			It("syncs a namespace created after the selector is live and skips the rest", func() {
				const labelKey = "pipelines.openshift.io/namespace-sync"
				witness := primeNamespace(map[string]string{labelKey: "tested"})
				spec := operator.EnabledNamespaceSync()
				spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{labelKey: "tested"}}
				spec.SecretBindings = []operator.SecretBinding{{SecretName: operator.SpecWitnessSecret}}
				operator.PutNamespaceSync(spec)
				operator.WaitUntilSpecLive(sharedClients, witness)

				matching := newNamespace(map[string]string{labelKey: "tested"})
				other := newNamespace(nil)
				operator.AssertSyncedPresent(sharedClients, matching, operator.AllSynced)
				operator.AssertPipelineSAStayAbsent(sharedClients, other)
			})
		})

		Describe("still syncs namespaces when namespaceSelector is an empty object: PIPELINES-45-TC11", func() {
			It("syncs a namespace created after the empty selector is live", func() {
				witness := primeNamespace(nil)
				spec := operator.EnabledNamespaceSync()
				spec.NamespaceSelector = &metav1.LabelSelector{}
				spec.SecretBindings = []operator.SecretBinding{{SecretName: operator.SpecWitnessSecret}}
				operator.PutNamespaceSync(spec)
				operator.WaitUntilSpecLive(sharedClients, witness)

				ns := newNamespace(nil)
				operator.AssertSyncedPresent(sharedClients, ns, operator.AllSynced)
			})
		})
	})
