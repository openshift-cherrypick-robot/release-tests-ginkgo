package operator_test

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck // dot import is idiomatic for Ginkgo
	. "github.com/onsi/gomega"    //nolint:revive,staticcheck // dot import is idiomatic for Gomega
	"github.com/tektoncd/pipeline/pkg/names"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/cmd"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/config"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/operator"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/store"
)

const (
	pipelineSAName         = "pipeline"
	editRoleBindingName    = "openshift-pipelines-edit"
	sccRoleBindingName     = "pipelines-scc-rolebinding"
	trustedCABundleName    = "config-trusted-cabundle"
	serviceCABundleName    = "config-service-cabundle"
	clusterInterceptorsCRB = "openshift-pipelines-clusterinterceptors"
	sccClusterRoleName     = "pipelines-scc-clusterrole"
	// managedSecretsAnnotation is the comma-separated set of secret names the
	// controller last took responsibility for. A later reconcile uses it to
	// drop those refs without touching a ref a user added.
	managedSecretsAnnotation = "operator.tekton.dev/namespacesync-managed-secrets"
	// specWitnessSecret is named in a binding so a namespace that already has
	// a pipeline SA records the spec the apiserver just accepted. The operator
	// cache can lag the patch, and a namespace created in that window is
	// reconciled with the previous spec. Resources created then are left in
	// place when the namespace stops matching.
	specWitnessSecret = "release-test-spec-witness"
	// absenceWindow is how long a resource that this reconcile decided not to
	// create must stay absent. Sibling resources already existing are the
	// witness that the reconcile has run.
	absenceWindow = 15 * time.Second

	dockerConfigJSON = `{"auths":{"quay.io":{"username":"robot","password":"robot","auth":"cm9ib3Q6cm9ib3Q="}}}`
)

// namespaceSyncSpec is the subset of spec.platforms.openshift.namespaceSync
// these tests write. Bools are always sent so a replace patch cannot leave a
// previous false value in place. The module pins tektoncd/operator v0.80.0,
// which predates this API, so the tests patch raw JSON.
type namespaceSyncSpec struct {
	CreatePipelineSA      bool            `json:"createPipelineSA"`
	CreateCABundles       bool            `json:"createCABundles"`
	CreateEditRoleBinding bool            `json:"createEditRoleBinding"`
	CreateSCCRoleBinding  bool            `json:"createSCCRoleBinding"`
	SecretBindings        []secretBinding `json:"secretBindings,omitempty"`
	// A non-nil empty selector matches every namespace. Nil omits the field,
	// which also matches every non-system namespace.
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`
}

type secretBinding struct {
	SecretName    string                `json:"secretName,omitempty"`
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`
}

type syncedResources struct {
	sa, ca, edit, scc bool
}

var allSynced = syncedResources{sa: true, ca: true, edit: true, scc: true}

var originalNamespaceSync []byte

var _ = Describe("Namespace sync and secret binding: PIPELINES-44",
	Serial, Ordered, ContinueOnFailure,
	Label("e2e", "operator", "admin", "namespacesync", "no-auto-namespace"), func() {

		BeforeAll(func() {
			operator.ValidateOperatorInstallStatus(sharedClients, store.GetCRNames())
			originalNamespaceSync = currentNamespaceSync()
			DeferCleanup(func() {
				restoreNamespaceSync(originalNamespaceSync)
			})
		})

		BeforeEach(func() {
			restoreNamespaceSync(originalNamespaceSync)
		})

		It("syncs pipeline SA, CA bundles, edit and SCC RoleBindings, and the ClusterInterceptors subject: PIPELINES-44-TC01",
			Label("sanity"), func() {
				putNamespaceSync(enabledNamespaceSync())
				ns := newNamespace(nil)

				assertPresent(ns, allSynced)
				expectInterceptorSubject(ns, true)

				sa, err := getSA(ns)
				Expect(err).NotTo(HaveOccurred())
				expectOwnedByTektonConfig(sa.OwnerReferences)

				edit := getRoleBinding(ns, editRoleBindingName)
				expectOwnedByTektonConfig(edit.OwnerReferences)
				Expect(edit.RoleRef.Kind).To(Equal("ClusterRole"))
				Expect(edit.RoleRef.Name).To(Equal("edit"))
				expectPipelineSubject(edit.Subjects, ns)

				scc := getRoleBinding(ns, sccRoleBindingName)
				Expect(scc.RoleRef.Kind).To(Equal("ClusterRole"))
				Expect(scc.RoleRef.Name).To(Equal(sccClusterRoleName))
				expectPipelineSubject(scc.Subjects, ns)
			})

		// pipelines-scc-rolebinding stays absent while createPipelineSA is false:
		// the controller defers that binding until the pipeline SA exists.
		DescribeTable("a disabled flag stays off until it is turned back on",
			func(field string, whileDisabled syncedResources) {
				witness := primeNamespace(nil)
				spec := enabledNamespaceSync()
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
				spec.SecretBindings = []secretBinding{{SecretName: specWitnessSecret}}
				putNamespaceSync(spec)
				waitUntilSpecLive(witness)

				ns := newNamespace(nil)
				assertPresent(ns, whileDisabled)
				assertStayAbsent(ns, whileDisabled)

				putNamespaceSync(enabledNamespaceSync())
				assertPresent(ns, allSynced)
			},
			Entry("createPipelineSA: PIPELINES-44-TC02", "createPipelineSA",
				syncedResources{sa: false, ca: true, edit: true, scc: false}),
			Entry("createCABundles: PIPELINES-44-TC03", "createCABundles",
				syncedResources{sa: true, ca: false, edit: true, scc: true}),
			Entry("createEditRoleBinding: PIPELINES-44-TC04", "createEditRoleBinding",
				syncedResources{sa: true, ca: true, edit: false, scc: true}),
			Entry("createSCCRoleBinding: PIPELINES-44-TC05", "createSCCRoleBinding",
				syncedResources{sa: true, ca: true, edit: true, scc: false}),
		)

		It("binds a named secret on both ServiceAccount lists and removes only that binding: PIPELINES-44-TC06",
			Label("sanity"), func() {
				const (
					secretName = "release-test-quay-robot"
					unrelated  = "release-test-unrelated"
					userPull   = "user-managed-pull"
				)
				ns := newNamespace(nil)
				spec := enabledNamespaceSync()
				spec.SecretBindings = []secretBinding{{SecretName: secretName}}
				putNamespaceSync(spec)
				operator.AssertServiceAccountPresent(sharedClients, ns, pipelineSAName)

				By("recording the rule without referencing a Secret that does not exist yet")
				expectRuleRecordedButUnbound(ns, secretName)

				By("binding the Secret on imagePullSecrets and secrets once it exists")
				createDockerSecret(ns, secretName, nil)
				createDockerSecret(ns, unrelated, nil)
				expectSecretBound(ns, secretName, true)
				expectSecretBound(ns, unrelated, false)

				By("removing both references when the Secret is deleted")
				deleteSecret(ns, secretName)
				expectSecretBound(ns, secretName, false)
				expectSecretBound(ns, unrelated, false)

				By("binding it again when the Secret is recreated")
				createDockerSecret(ns, secretName, nil)
				expectSecretBound(ns, secretName, true)

				By("dropping the managed ref when the rule is removed and keeping a ref added by hand")
				added := addImagePullSecret(ns, userPull)
				Expect(hasLocalRef(added.ImagePullSecrets, userPull)).To(BeTrue())
				putNamespaceSync(enabledNamespaceSync())
				poll(func(g Gomega) {
					sa, err := getSA(ns)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(hasLocalRef(sa.ImagePullSecrets, secretName)).To(BeFalse())
					g.Expect(hasObjRef(sa.Secrets, secretName)).To(BeFalse())
					g.Expect(hasLocalRef(sa.ImagePullSecrets, unrelated)).To(BeFalse())
					g.Expect(hasLocalRef(sa.ImagePullSecrets, userPull)).To(BeTrue())
					_, recorded := sa.Annotations[managedSecretsAnnotation]
					g.Expect(recorded).To(BeFalse())
				})
			})

		It("binds secrets labeled quay.io/robot-token and unbinds one when its label is removed: PIPELINES-44-TC07", func() {
			const (
				labelKey  = "quay.io/robot-token"
				secretA   = "release-test-quay-robot-a"
				secretB   = "release-test-quay-robot-b"
				unrelated = "release-test-not-a-robot"
			)
			ns := newNamespace(nil)
			spec := enabledNamespaceSync()
			spec.SecretBindings = []secretBinding{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{labelKey: "true"}},
			}}
			putNamespaceSync(spec)
			operator.AssertServiceAccountPresent(sharedClients, ns, pipelineSAName)

			createDockerSecret(ns, unrelated, nil)
			createDockerSecret(ns, secretA, map[string]string{labelKey: "true"})
			createDockerSecret(ns, secretB, map[string]string{labelKey: "true"})

			expectSecretsBound(ns, map[string]bool{secretA: true, secretB: true, unrelated: false})

			By("removing the label from one Secret unbinds only that Secret")
			removeSecretLabel(ns, secretB, labelKey)
			expectSecretsBound(ns, map[string]bool{secretA: true, secretB: false, unrelated: false})
		})

		It("recreates a deleted pipeline SA and RoleBinding, and puts a stripped secret ref back: PIPELINES-44-TC08", func() {
			const secretName = "release-test-quay-robot"
			ns := newNamespace(nil)
			spec := enabledNamespaceSync()
			spec.SecretBindings = []secretBinding{{SecretName: secretName}}
			putNamespaceSync(spec)

			operator.AssertServiceAccountPresent(sharedClients, ns, pipelineSAName)
			operator.AssertRoleBindingPresent(sharedClients, ns, editRoleBindingName)
			operator.AssertRoleBindingPresent(sharedClients, ns, sccRoleBindingName)
			createDockerSecret(ns, secretName, nil)
			expectSecretBound(ns, secretName, true)

			By("deleting the pipeline SA")
			sa, err := getSA(ns)
			Expect(err).NotTo(HaveOccurred())
			previousSA := sa.UID
			deleteSA(ns)
			poll(func(g Gomega) {
				recreated, getErr := getSA(ns)
				g.Expect(getErr).NotTo(HaveOccurred())
				g.Expect(recreated.UID).NotTo(Equal(previousSA))
				g.Expect(hasLocalRef(recreated.ImagePullSecrets, secretName)).To(BeTrue())
				g.Expect(hasObjRef(recreated.Secrets, secretName)).To(BeTrue())
			})

			By("deleting the edit RoleBinding")
			editUID := getRoleBinding(ns, editRoleBindingName).UID
			deleteRoleBinding(ns, editRoleBindingName)
			expectRoleBindingRecreated(ns, editRoleBindingName, editUID)

			By("deleting the SCC RoleBinding")
			sccUID := getRoleBinding(ns, sccRoleBindingName).UID
			deleteRoleBinding(ns, sccRoleBindingName)
			expectRoleBindingRecreated(ns, sccRoleBindingName, sccUID)

			By("removing the managed secret ref from the SA")
			stripped := stripSecretRef(ns, secretName)
			Expect(hasLocalRef(stripped.ImagePullSecrets, secretName)).To(BeFalse())
			Expect(hasObjRef(stripped.Secrets, secretName)).To(BeFalse())
			expectSecretBound(ns, secretName, true)
		})

		It("removes only the deleted namespace from the ClusterInterceptors binding: PIPELINES-44-TC09", func() {
			putNamespaceSync(enabledNamespaceSync())
			keep := newNamespace(nil)
			drop := newNamespace(nil)

			operator.AssertServiceAccountPresent(sharedClients, keep, pipelineSAName)
			operator.AssertServiceAccountPresent(sharedClients, drop, pipelineSAName)
			expectInterceptorSubject(keep, true)
			expectInterceptorSubject(drop, true)

			deleteNamespace(drop)
			expectInterceptorSubject(drop, false)
			expectInterceptorSubject(keep, true)
		})

		It("syncs only namespaces selected by matchLabels: PIPELINES-44-TC10", func() {
			const labelKey = "pipelines.openshift.io/namespace-sync"
			matching := primeNamespace(map[string]string{labelKey: "tested"})
			spec := enabledNamespaceSync()
			spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{labelKey: "tested"}}
			spec.SecretBindings = []secretBinding{{SecretName: specWitnessSecret}}
			putNamespaceSync(spec)
			waitUntilSpecLive(matching)

			other := newNamespace(nil)
			stayAbsent(func(g Gomega) {
				_, err := getSA(other)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "pipeline SA was created in %s", other)
			})
			operator.AssertServiceAccountPresent(sharedClients, matching, pipelineSAName)
		})

		It("still syncs namespaces when namespaceSelector is an empty object: PIPELINES-44-TC11", func() {
			spec := enabledNamespaceSync()
			spec.NamespaceSelector = &metav1.LabelSelector{}
			putNamespaceSync(spec)
			ns := newNamespace(nil)
			operator.AssertServiceAccountPresent(sharedClients, ns, pipelineSAName)
		})
	})

// primeNamespace syncs a namespace under the fully enabled config and returns
// once its pipeline SA exists. Callers then publish the spec under test and
// waitUntilSpecLive before creating namespaces whose absence they assert.
func primeNamespace(labels map[string]string) string {
	putNamespaceSync(enabledNamespaceSync())
	ns := newNamespace(labels)
	operator.AssertServiceAccountPresent(sharedClients, ns, pipelineSAName)
	return ns
}

func waitUntilSpecLive(ns string) {
	poll(func(g Gomega) {
		sa, err := getSA(ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(sa.Annotations[managedSecretsAnnotation]).To(Equal(specWitnessSecret))
	})
}

func enabledNamespaceSync() namespaceSyncSpec {
	return namespaceSyncSpec{
		CreatePipelineSA:      true,
		CreateCABundles:       true,
		CreateEditRoleBinding: true,
		CreateSCCRoleBinding:  true,
	}
}

func putNamespaceSync(spec namespaceSyncSpec) {
	raw, err := json.Marshal(spec)
	Expect(err).NotTo(HaveOccurred())
	log.Printf("Setting TektonConfig namespaceSync: %s", raw)
	applyNamespaceSync(raw)
}

func currentNamespaceSync() []byte {
	out := cmd.MustSucceed("oc", "get", "tektonconfig", "config", "-o", "json").Stdout()
	var doc struct {
		Spec struct {
			Platforms struct {
				OpenShift map[string]json.RawMessage `json:"openshift"`
			} `json:"platforms"`
		} `json:"spec"`
	}
	Expect(json.Unmarshal([]byte(out), &doc)).To(Succeed())
	if doc.Spec.Platforms.OpenShift == nil {
		return []byte("null")
	}
	raw := doc.Spec.Platforms.OpenShift["namespaceSync"]
	if len(strings.TrimSpace(string(raw))) == 0 || string(raw) == "null" {
		return []byte("null")
	}
	return append([]byte(nil), raw...)
}

func restoreNamespaceSync(original []byte) {
	if string(original) == "null" {
		res := cmd.Run("oc", "patch", "tektonconfig", "config", "--type=json", "-p",
			`[{"op":"remove","path":"/spec/platforms/openshift/namespaceSync"}]`)
		if res.ExitCode != 0 && !strings.Contains(res.Combined(), "missing path") {
			Expect(res.ExitCode).To(Equal(0), res.Combined())
		}
		return
	}
	applyNamespaceSync(original)
}

func applyNamespaceSync(raw []byte) {
	replace := `[{"op":"replace","path":"/spec/platforms/openshift/namespaceSync","value":` + string(raw) + `}]`
	res := cmd.Run("oc", "patch", "tektonconfig", "config", "--type=json", "-p", replace)
	if res.ExitCode == 0 {
		return
	}
	if strings.Contains(res.Combined(), "missing path") {
		add := `[{"op":"add","path":"/spec/platforms/openshift/namespaceSync","value":` + string(raw) + `}]`
		cmd.MustSucceed("oc", "patch", "tektonconfig", "config", "--type=json", "-p", add)
		return
	}
	Expect(res.ExitCode).To(Equal(0), res.Combined())
}

func newNamespace(labels map[string]string) string {
	ns := names.SimpleNameGenerator.RestrictLengthWithRandomSuffix("nssync")
	_, err := sharedClients.KubeClient.Kube.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: labels},
	}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())
	lastNamespace = ns
	store.SetNamespace(ns)
	DeferCleanup(func() {
		deleteNamespace(ns)
	})
	return ns
}

func deleteNamespace(ns string) {
	err := sharedClients.KubeClient.Kube.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred())
	}
}

func assertPresent(ns string, want syncedResources) {
	if want.sa {
		operator.AssertServiceAccountPresent(sharedClients, ns, pipelineSAName)
	}
	if want.ca {
		operator.AssertConfigMapPresent(sharedClients, ns, trustedCABundleName)
		operator.AssertConfigMapPresent(sharedClients, ns, serviceCABundleName)
	}
	if want.edit {
		operator.AssertRoleBindingPresent(sharedClients, ns, editRoleBindingName)
	}
	if want.scc {
		operator.AssertRoleBindingPresent(sharedClients, ns, sccRoleBindingName)
	}
}

func assertStayAbsent(ns string, want syncedResources) {
	stayAbsent(func(g Gomega) {
		if !want.sa {
			_, err := getSA(ns)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "pipeline SA was created in %s", ns)
		}
		if !want.ca {
			for _, name := range []string{trustedCABundleName, serviceCABundleName} {
				_, err := sharedClients.KubeClient.Kube.CoreV1().ConfigMaps(ns).Get(context.Background(), name, metav1.GetOptions{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "ConfigMap %s was created in %s", name, ns)
			}
		}
		if !want.edit {
			_, err := getRoleBindingErr(ns, editRoleBindingName)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "edit RoleBinding was created in %s", ns)
		}
		if !want.scc {
			_, err := getRoleBindingErr(ns, sccRoleBindingName)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "SCC RoleBinding was created in %s", ns)
		}
	})
}

func expectInterceptorSubject(ns string, present bool) {
	poll(func(g Gomega) {
		crb, err := sharedClients.KubeClient.Kube.RbacV1().ClusterRoleBindings().Get(
			context.Background(), clusterInterceptorsCRB, metav1.GetOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(hasSubject(crb.Subjects, ns)).To(Equal(present))
	})
}

func expectRuleRecordedButUnbound(ns, secretName string) {
	poll(func(g Gomega) {
		sa, err := getSA(ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(sa.Annotations[managedSecretsAnnotation]).To(Equal(secretName))
		g.Expect(hasLocalRef(sa.ImagePullSecrets, secretName)).To(BeFalse())
		g.Expect(hasObjRef(sa.Secrets, secretName)).To(BeFalse())
	})
	stayAbsent(func(g Gomega) {
		sa, err := getSA(ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(hasLocalRef(sa.ImagePullSecrets, secretName)).To(BeFalse())
		g.Expect(hasObjRef(sa.Secrets, secretName)).To(BeFalse())
	})
}

func expectSecretBound(ns, secretName string, bound bool) {
	expectSecretsBound(ns, map[string]bool{secretName: bound})
}

func expectSecretsBound(ns string, want map[string]bool) {
	poll(func(g Gomega) {
		sa, err := getSA(ns)
		g.Expect(err).NotTo(HaveOccurred())
		for name, bound := range want {
			g.Expect(hasLocalRef(sa.ImagePullSecrets, name)).To(Equal(bound), "imagePullSecrets %s", name)
			g.Expect(hasObjRef(sa.Secrets, name)).To(Equal(bound), "secrets %s", name)
		}
	})
}

func expectRoleBindingRecreated(ns, name string, previous types.UID) {
	poll(func(g Gomega) {
		rb, err := getRoleBindingErr(ns, name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rb.UID).NotTo(Equal(previous))
	})
}

func expectOwnedByTektonConfig(refs []metav1.OwnerReference) {
	for _, ref := range refs {
		if ref.Kind == "TektonConfig" && ref.Name == store.GetCRNames().TektonConfig {
			return
		}
	}
	Fail("expected a TektonConfig owner reference")
}

func expectPipelineSubject(subjects []rbacv1.Subject, ns string) {
	Expect(hasSubject(subjects, ns)).To(BeTrue(), "expected pipeline SA subject in %s", ns)
}

func createDockerSecret(ns, name string, labels map[string]string) {
	_, err := sharedClients.KubeClient.Kube.CoreV1().Secrets(ns).Create(context.Background(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Type:       corev1.SecretTypeDockerConfigJson,
		StringData: map[string]string{corev1.DockerConfigJsonKey: dockerConfigJSON},
	}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred(), "creating Secret %s/%s", ns, name)
}

func deleteSecret(ns, name string) {
	err := sharedClients.KubeClient.Kube.CoreV1().Secrets(ns).Delete(context.Background(), name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred(), "deleting Secret %s/%s", ns, name)
	}
}

func removeSecretLabel(ns, name, key string) {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		secret, err := sharedClients.KubeClient.Kube.CoreV1().Secrets(ns).Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		delete(secret.Labels, key)
		_, err = sharedClients.KubeClient.Kube.CoreV1().Secrets(ns).Update(context.Background(), secret, metav1.UpdateOptions{})
		return err
	})
	Expect(err).NotTo(HaveOccurred(), "removing label %s from Secret %s/%s", key, ns, name)
}

func addImagePullSecret(ns, name string) *corev1.ServiceAccount {
	var updated *corev1.ServiceAccount
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sa, err := getSA(ns)
		if err != nil {
			return err
		}
		if hasLocalRef(sa.ImagePullSecrets, name) {
			updated = sa
			return nil
		}
		sa.ImagePullSecrets = append(sa.ImagePullSecrets, corev1.LocalObjectReference{Name: name})
		updated, err = sharedClients.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Update(context.Background(), sa, metav1.UpdateOptions{})
		return err
	})
	Expect(err).NotTo(HaveOccurred(), "adding imagePullSecret %s in %s", name, ns)
	return updated
}

func stripSecretRef(ns, name string) *corev1.ServiceAccount {
	var updated *corev1.ServiceAccount
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sa, err := getSA(ns)
		if err != nil {
			return err
		}
		sa.ImagePullSecrets = dropLocalRef(sa.ImagePullSecrets, name)
		sa.Secrets = dropObjRef(sa.Secrets, name)
		updated, err = sharedClients.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Update(context.Background(), sa, metav1.UpdateOptions{})
		return err
	})
	Expect(err).NotTo(HaveOccurred(), "stripping secret ref %s in %s", name, ns)
	return updated
}

func deleteSA(ns string) {
	err := sharedClients.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Delete(context.Background(), pipelineSAName, metav1.DeleteOptions{})
	Expect(err).NotTo(HaveOccurred(), "deleting pipeline SA in %s", ns)
}

func deleteRoleBinding(ns, name string) {
	err := sharedClients.KubeClient.Kube.RbacV1().RoleBindings(ns).Delete(context.Background(), name, metav1.DeleteOptions{})
	Expect(err).NotTo(HaveOccurred(), "deleting RoleBinding %s/%s", ns, name)
}

func getSA(ns string) (*corev1.ServiceAccount, error) {
	return sharedClients.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Get(context.Background(), pipelineSAName, metav1.GetOptions{})
}

func getRoleBinding(ns, name string) *rbacv1.RoleBinding {
	rb, err := getRoleBindingErr(ns, name)
	Expect(err).NotTo(HaveOccurred(), "getting RoleBinding %s/%s", ns, name)
	return rb
}

func getRoleBindingErr(ns, name string) (*rbacv1.RoleBinding, error) {
	return sharedClients.KubeClient.Kube.RbacV1().RoleBindings(ns).Get(context.Background(), name, metav1.GetOptions{})
}

func hasSubject(subjects []rbacv1.Subject, ns string) bool {
	for _, subject := range subjects {
		if subject.Kind == rbacv1.ServiceAccountKind && subject.Name == pipelineSAName && subject.Namespace == ns {
			return true
		}
	}
	return false
}

func hasLocalRef(refs []corev1.LocalObjectReference, name string) bool {
	for _, ref := range refs {
		if ref.Name == name {
			return true
		}
	}
	return false
}

func hasObjRef(refs []corev1.ObjectReference, name string) bool {
	for _, ref := range refs {
		if ref.Name == name {
			return true
		}
	}
	return false
}

func dropLocalRef(refs []corev1.LocalObjectReference, name string) []corev1.LocalObjectReference {
	kept := make([]corev1.LocalObjectReference, 0, len(refs))
	for _, ref := range refs {
		if ref.Name != name {
			kept = append(kept, ref)
		}
	}
	return kept
}

func dropObjRef(refs []corev1.ObjectReference, name string) []corev1.ObjectReference {
	kept := make([]corev1.ObjectReference, 0, len(refs))
	for _, ref := range refs {
		if ref.Name != name {
			kept = append(kept, ref)
		}
	}
	return kept
}

func poll(cond func(Gomega)) {
	Eventually(cond).WithTimeout(config.APITimeout).WithPolling(config.APIRetry).Should(Succeed())
}

func stayAbsent(cond func(Gomega)) {
	Consistently(cond).WithTimeout(absenceWindow).WithPolling(config.APIRetry).Should(Succeed())
}
