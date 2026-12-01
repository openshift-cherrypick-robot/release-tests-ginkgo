package operator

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

	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/clients"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/cmd"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/config"
	"github.com/openshift-pipelines/release-tests-ginkgo/pkg/store"
)

const (
	// PipelineSAName is the ServiceAccount namespace sync creates.
	PipelineSAName = "pipeline"
	// EditRoleBindingName binds the pipeline ServiceAccount to the edit ClusterRole.
	EditRoleBindingName = "openshift-pipelines-edit"
	// SCCRoleBindingName binds the pipeline ServiceAccount to the pipelines SCC ClusterRole.
	SCCRoleBindingName = "pipelines-scc-rolebinding"
	// SpecWitnessSecret is named in a binding so a namespace that already has a
	// pipeline SA records the spec the apiserver just accepted. The operator
	// cache can lag the patch, and a namespace created in that window is
	// reconciled with the previous spec.
	SpecWitnessSecret = "release-test-spec-witness"

	trustedCABundleName    = "config-trusted-cabundle"
	serviceCABundleName    = "config-service-cabundle"
	clusterInterceptorsCRB = "openshift-pipelines-clusterinterceptors"
	// SCCClusterRoleName is the ClusterRole referenced by SCCRoleBindingName.
	SCCClusterRoleName  = "pipelines-scc-clusterrole"
	editClusterRoleName = "edit"
	// managedSecretsAnnotation is the comma-separated set of secret names the
	// controller last took responsibility for. A later reconcile uses it to
	// drop those refs without touching a ref a user added.
	managedSecretsAnnotation = "operator.tekton.dev/namespacesync-managed-secrets"
	// absenceWindow is how long a resource this reconcile decided not to
	// create must stay absent. Sibling resources already existing are the
	// witness that the reconcile has run.
	absenceWindow = 15 * time.Second

	dockerConfigJSON = `{"auths":{"quay.io":{"username":"robot","password":"robot","auth":"cm9ib3Q6cm9ib3Q="}}}`
)

// NamespaceSyncSpec is the subset of spec.platforms.openshift.namespaceSync these tests write.
// Bools are always sent so a replace patch cannot leave a previous false value in place.
// A nil selector omits the field, which matches every non-system namespace.
// A non-nil empty selector matches every namespace.
// The module pins tektoncd/operator v0.80.0, which predates this API, so the tests patch raw JSON.
type NamespaceSyncSpec struct {
	CreatePipelineSA      bool                  `json:"createPipelineSA"`
	CreateCABundles       bool                  `json:"createCABundles"`
	CreateEditRoleBinding bool                  `json:"createEditRoleBinding"`
	CreateSCCRoleBinding  bool                  `json:"createSCCRoleBinding"`
	SecretBindings        []SecretBinding       `json:"secretBindings,omitempty"`
	NamespaceSelector     *metav1.LabelSelector `json:"namespaceSelector,omitempty"`
}

// SecretBinding selects Secrets by name or by label.
type SecretBinding struct {
	SecretName    string                `json:"secretName,omitempty"`
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`
}

// SyncedResources says which namespace-scoped objects should exist.
// A false field is one the current spec told the controller not to create.
type SyncedResources struct {
	SA, CA, Edit, SCC bool
}

// AllSynced is every resource namespace sync can create.
var AllSynced = SyncedResources{SA: true, CA: true, Edit: true, SCC: true}

// EnabledNamespaceSync returns a spec with every create flag on and no selector.
func EnabledNamespaceSync() NamespaceSyncSpec {
	return NamespaceSyncSpec{
		CreatePipelineSA:      true,
		CreateCABundles:       true,
		CreateEditRoleBinding: true,
		CreateSCCRoleBinding:  true,
	}
}

// PutNamespaceSync replaces spec.platforms.openshift.namespaceSync.
func PutNamespaceSync(spec NamespaceSyncSpec) {
	raw, err := json.Marshal(spec)
	Expect(err).NotTo(HaveOccurred())
	log.Printf("Setting TektonConfig namespaceSync: %s", raw)
	applyNamespaceSync(raw)
}

// CurrentNamespaceSync reads the live namespaceSync value. It returns the JSON null
// token when the field is unset.
func CurrentNamespaceSync() []byte {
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

// RestoreNamespaceSync writes original back. A null token removes the field.
func RestoreNamespaceSync(original []byte) {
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

// PrimeNamespace syncs a namespace under the fully enabled config and returns
// once its pipeline SA exists. Callers then publish the spec under test and
// WaitUntilSpecLive before creating namespaces whose absence they assert.
func PrimeNamespace(cs *clients.Clients, labels map[string]string) string {
	PutNamespaceSync(EnabledNamespaceSync())
	ns := NewNamespace(cs, labels)
	AssertServiceAccountPresent(cs, ns, PipelineSAName)
	return ns
}

// WaitUntilSpecLive blocks until ns records SpecWitnessSecret, which means the
// operator has reconciled the spec the apiserver just accepted.
func WaitUntilSpecLive(cs *clients.Clients, ns string) {
	poll(func(g Gomega) {
		sa, err := getSA(cs, ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(sa.Annotations[managedSecretsAnnotation]).To(Equal(SpecWitnessSecret))
	})
}

// NewNamespace creates a namespace, remembers it for later cleanup, and deletes it after the spec.
func NewNamespace(cs *clients.Clients, labels map[string]string) string {
	ns := names.SimpleNameGenerator.RestrictLengthWithRandomSuffix("nssync")
	_, err := cs.KubeClient.Kube.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: labels},
	}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())
	store.SetNamespace(ns)
	DeferCleanup(func() {
		DeleteNamespace(cs, ns)
	})
	return ns
}

// DeleteNamespace deletes ns and ignores an already-deleted namespace.
func DeleteNamespace(cs *clients.Clients, ns string) {
	err := cs.KubeClient.Kube.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred())
	}
}

// AssertSyncedPresent waits until each resource marked true in present exists.
func AssertSyncedPresent(cs *clients.Clients, ns string, present SyncedResources) {
	if present.SA {
		AssertServiceAccountPresent(cs, ns, PipelineSAName)
	}
	if present.CA {
		AssertConfigMapPresent(cs, ns, trustedCABundleName)
		AssertConfigMapPresent(cs, ns, serviceCABundleName)
	}
	if present.Edit {
		AssertRoleBindingPresent(cs, ns, EditRoleBindingName)
	}
	if present.SCC {
		AssertRoleBindingPresent(cs, ns, SCCRoleBindingName)
	}
}

// AssertSyncedStayAbsent fails if a resource marked false in present shows up.
func AssertSyncedStayAbsent(cs *clients.Clients, ns string, present SyncedResources) {
	stayAbsent(func(g Gomega) {
		if !present.SA {
			_, err := getSA(cs, ns)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "pipeline SA was created in %s", ns)
		}
		if !present.CA {
			for _, name := range []string{trustedCABundleName, serviceCABundleName} {
				_, err := cs.KubeClient.Kube.CoreV1().ConfigMaps(ns).Get(context.Background(), name, metav1.GetOptions{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "ConfigMap %s was created in %s", name, ns)
			}
		}
		if !present.Edit {
			_, err := getRoleBinding(cs, ns, EditRoleBindingName)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "edit RoleBinding was created in %s", ns)
		}
		if !present.SCC {
			_, err := getRoleBinding(cs, ns, SCCRoleBindingName)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "SCC RoleBinding was created in %s", ns)
		}
	})
}

// AssertPipelineSAStayAbsent fails if a pipeline ServiceAccount appears in ns.
func AssertPipelineSAStayAbsent(cs *clients.Clients, ns string) {
	stayAbsent(func(g Gomega) {
		_, err := getSA(cs, ns)
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "pipeline SA was created in %s", ns)
	})
}

// ExpectInterceptorSubject waits until the ClusterInterceptors binding does or does not list ns.
func ExpectInterceptorSubject(cs *clients.Clients, ns string, present bool) {
	poll(func(g Gomega) {
		crb, err := cs.KubeClient.Kube.RbacV1().ClusterRoleBindings().Get(
			context.Background(), clusterInterceptorsCRB, metav1.GetOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(hasSubject(crb.Subjects, ns)).To(Equal(present))
	})
}

// ExpectRuleRecordedButUnbound waits until the SA annotation names secretName and neither list references it.
func ExpectRuleRecordedButUnbound(cs *clients.Clients, ns, secretName string) {
	poll(func(g Gomega) {
		sa, err := getSA(cs, ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(sa.Annotations[managedSecretsAnnotation]).To(Equal(secretName))
		g.Expect(HasLocalRef(sa.ImagePullSecrets, secretName)).To(BeFalse())
		g.Expect(HasObjRef(sa.Secrets, secretName)).To(BeFalse())
	})
	stayAbsent(func(g Gomega) {
		sa, err := getSA(cs, ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(HasLocalRef(sa.ImagePullSecrets, secretName)).To(BeFalse())
		g.Expect(HasObjRef(sa.Secrets, secretName)).To(BeFalse())
	})
}

// ExpectSecretBound waits until secretName is or is not on both ServiceAccount lists.
func ExpectSecretBound(cs *clients.Clients, ns, secretName string, bound bool) {
	ExpectSecretsBound(cs, ns, map[string]bool{secretName: bound})
}

// ExpectSecretsBound waits until each Secret is or is not on both ServiceAccount lists.
func ExpectSecretsBound(cs *clients.Clients, ns string, want map[string]bool) {
	poll(func(g Gomega) {
		sa, err := getSA(cs, ns)
		g.Expect(err).NotTo(HaveOccurred())
		for name, bound := range want {
			g.Expect(HasLocalRef(sa.ImagePullSecrets, name)).To(Equal(bound), "imagePullSecrets %s", name)
			g.Expect(HasObjRef(sa.Secrets, name)).To(Equal(bound), "secrets %s", name)
		}
	})
}

// ExpectManagedSecretRemoved waits until the managed refs and annotation are gone and kept is still listed.
func ExpectManagedSecretRemoved(cs *clients.Clients, ns, managed, unrelated, kept string) {
	poll(func(g Gomega) {
		sa, err := getSA(cs, ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(HasLocalRef(sa.ImagePullSecrets, managed)).To(BeFalse())
		g.Expect(HasObjRef(sa.Secrets, managed)).To(BeFalse())
		g.Expect(HasLocalRef(sa.ImagePullSecrets, unrelated)).To(BeFalse())
		g.Expect(HasLocalRef(sa.ImagePullSecrets, kept)).To(BeTrue())
		_, recorded := sa.Annotations[managedSecretsAnnotation]
		g.Expect(recorded).To(BeFalse())
	})
}

// ExpectPipelineSARecreated waits until the pipeline SA has a new UID and lists secretName on both secret lists.
func ExpectPipelineSARecreated(cs *clients.Clients, ns string, previous types.UID, secretName string) {
	poll(func(g Gomega) {
		recreated, err := getSA(cs, ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(recreated.UID).NotTo(Equal(previous))
		g.Expect(HasLocalRef(recreated.ImagePullSecrets, secretName)).To(BeTrue())
		g.Expect(HasObjRef(recreated.Secrets, secretName)).To(BeTrue())
	})
}

// ExpectRoleBindingRecreated waits until name has a new UID and again grants the pipeline SA the ClusterRole it had.
func ExpectRoleBindingRecreated(cs *clients.Clients, ns, name string, previous types.UID) {
	roleName := roleNameForBinding(name)
	poll(func(g Gomega) {
		rb, err := getRoleBinding(cs, ns, name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rb.UID).NotTo(Equal(previous))
		g.Expect(rb.RoleRef.Kind).To(Equal("ClusterRole"))
		g.Expect(rb.RoleRef.Name).To(Equal(roleName))
		g.Expect(hasSubject(rb.Subjects, ns)).To(BeTrue())
	})
}

func roleNameForBinding(name string) string {
	switch name {
	case EditRoleBindingName:
		return editClusterRoleName
	case SCCRoleBindingName:
		return SCCClusterRoleName
	default:
		Fail("unknown RoleBinding " + name)
		return ""
	}
}

// ExpectOwnedByTektonConfig fails when refs has no owner pointing at the TektonConfig.
func ExpectOwnedByTektonConfig(refs []metav1.OwnerReference) {
	for _, ref := range refs {
		if ref.Kind == "TektonConfig" && ref.Name == store.GetCRNames().TektonConfig {
			return
		}
	}
	Fail("expected a TektonConfig owner reference")
}

// ExpectPipelineSubject fails when subjects does not list the pipeline SA in ns.
func ExpectPipelineSubject(subjects []rbacv1.Subject, ns string) {
	Expect(hasSubject(subjects, ns)).To(BeTrue(), "expected pipeline SA subject in %s", ns)
}

// CreateDockerConfigSecret creates a dockerconfigjson Secret.
func CreateDockerConfigSecret(cs *clients.Clients, ns, name string, labels map[string]string) {
	_, err := cs.KubeClient.Kube.CoreV1().Secrets(ns).Create(context.Background(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Type:       corev1.SecretTypeDockerConfigJson,
		StringData: map[string]string{corev1.DockerConfigJsonKey: dockerConfigJSON},
	}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred(), "creating Secret %s/%s", ns, name)
}

// DeleteSecret deletes a Secret and ignores an already-deleted one.
func DeleteSecret(cs *clients.Clients, ns, name string) {
	err := cs.KubeClient.Kube.CoreV1().Secrets(ns).Delete(context.Background(), name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred(), "deleting Secret %s/%s", ns, name)
	}
}

// RemoveSecretLabel deletes key from the Secret.
func RemoveSecretLabel(cs *clients.Clients, ns, name, key string) {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		secret, err := cs.KubeClient.Kube.CoreV1().Secrets(ns).Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		delete(secret.Labels, key)
		_, err = cs.KubeClient.Kube.CoreV1().Secrets(ns).Update(context.Background(), secret, metav1.UpdateOptions{})
		return err
	})
	Expect(err).NotTo(HaveOccurred(), "removing label %s from Secret %s/%s", key, ns, name)
}

// AddImagePullSecret appends name to imagePullSecrets when it is not already there.
func AddImagePullSecret(cs *clients.Clients, ns, name string) *corev1.ServiceAccount {
	var updated *corev1.ServiceAccount
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sa, err := getSA(cs, ns)
		if err != nil {
			return err
		}
		if HasLocalRef(sa.ImagePullSecrets, name) {
			updated = sa
			return nil
		}
		sa.ImagePullSecrets = append(sa.ImagePullSecrets, corev1.LocalObjectReference{Name: name})
		updated, err = cs.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Update(context.Background(), sa, metav1.UpdateOptions{})
		return err
	})
	Expect(err).NotTo(HaveOccurred(), "adding imagePullSecret %s in %s", name, ns)
	return updated
}

// StripSecretRef removes name from both ServiceAccount secret lists.
func StripSecretRef(cs *clients.Clients, ns, name string) *corev1.ServiceAccount {
	var updated *corev1.ServiceAccount
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sa, err := getSA(cs, ns)
		if err != nil {
			return err
		}
		sa.ImagePullSecrets = dropLocalRef(sa.ImagePullSecrets, name)
		sa.Secrets = dropObjRef(sa.Secrets, name)
		updated, err = cs.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Update(context.Background(), sa, metav1.UpdateOptions{})
		return err
	})
	Expect(err).NotTo(HaveOccurred(), "stripping secret ref %s in %s", name, ns)
	return updated
}

// DeletePipelineSA deletes the pipeline ServiceAccount.
func DeletePipelineSA(cs *clients.Clients, ns string) {
	err := cs.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Delete(context.Background(), PipelineSAName, metav1.DeleteOptions{})
	Expect(err).NotTo(HaveOccurred(), "deleting pipeline SA in %s", ns)
}

// DeleteRoleBinding deletes a RoleBinding.
func DeleteRoleBinding(cs *clients.Clients, ns, name string) {
	err := cs.KubeClient.Kube.RbacV1().RoleBindings(ns).Delete(context.Background(), name, metav1.DeleteOptions{})
	Expect(err).NotTo(HaveOccurred(), "deleting RoleBinding %s/%s", ns, name)
}

// GetPipelineSA returns the pipeline ServiceAccount.
func GetPipelineSA(cs *clients.Clients, ns string) (*corev1.ServiceAccount, error) {
	return getSA(cs, ns)
}

// GetRoleBinding returns the RoleBinding and fails the spec when the get fails.
func GetRoleBinding(cs *clients.Clients, ns, name string) *rbacv1.RoleBinding {
	rb, err := getRoleBinding(cs, ns, name)
	Expect(err).NotTo(HaveOccurred(), "getting RoleBinding %s/%s", ns, name)
	return rb
}

func getSA(cs *clients.Clients, ns string) (*corev1.ServiceAccount, error) {
	return cs.KubeClient.Kube.CoreV1().ServiceAccounts(ns).Get(context.Background(), PipelineSAName, metav1.GetOptions{})
}

func getRoleBinding(cs *clients.Clients, ns, name string) (*rbacv1.RoleBinding, error) {
	return cs.KubeClient.Kube.RbacV1().RoleBindings(ns).Get(context.Background(), name, metav1.GetOptions{})
}

func hasSubject(subjects []rbacv1.Subject, ns string) bool {
	for _, subject := range subjects {
		if subject.Kind == rbacv1.ServiceAccountKind && subject.Name == PipelineSAName && subject.Namespace == ns {
			return true
		}
	}
	return false
}

// HasLocalRef reports whether refs contains name.
func HasLocalRef(refs []corev1.LocalObjectReference, name string) bool {
	for _, ref := range refs {
		if ref.Name == name {
			return true
		}
	}
	return false
}

// HasObjRef reports whether refs contains name.
func HasObjRef(refs []corev1.ObjectReference, name string) bool {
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
