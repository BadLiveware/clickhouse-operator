package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	v1 "github.com/ClickHouse/clickhouse-operator/api/v1alpha1"
	"github.com/ClickHouse/clickhouse-operator/internal"
	util "github.com/ClickHouse/clickhouse-operator/internal/controllerutil"
)

var _ = Describe("DeleteStatefulSetRetainingPVCs", func() {
	setup := func(ownerReferences []metav1.OwnerReference) (ResourceManager, client.Client, *appsv1.StatefulSet, *corev1.PersistentVolumeClaim) {
		scheme := runtime.NewScheme()
		Expect(clientgoscheme.AddToScheme(scheme)).To(Succeed())
		Expect(v1.AddToScheme(scheme)).To(Succeed())

		labels := map[string]string{"app": "test", util.LabelDiskName: internal.PersistentVolumeName}
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-0",
				Namespace: "default",
				UID:       types.UID("sts-uid"),
			},
			Spec: appsv1.StatefulSetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
				VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
					ObjectMeta: metav1.ObjectMeta{Name: internal.PersistentVolumeName},
				}},
			},
		}
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "data-test-0-0",
				Namespace:       "default",
				Labels:          labels,
				OwnerReferences: ownerReferences,
			},
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts, pvc).Build()
		owner := &v1.KeeperCluster{ObjectMeta: metav1.ObjectMeta{
			Name:      "test",
			Namespace: "default",
			UID:       types.UID("cluster-uid"),
		}}
		rm := NewResourceManager(&fakeController{
			client:   fakeClient,
			scheme:   scheme,
			recorder: events.NewFakeRecorder(10),
		}, owner)

		return rm, fakeClient, sts, pvc
	}

	It("should retain PVCs during logical replica scale-down", func(ctx context.Context) {
		controller := true
		unrelatedController := false
		ownerReferences := []metav1.OwnerReference{
			{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "test-0", UID: types.UID("sts-uid"), Controller: &controller},
			{APIVersion: "v1", Kind: "Pod", Name: "test-0-0", UID: types.UID("pod-uid"), Controller: &controller},
			{APIVersion: "v1", Kind: "ConfigMap", Name: "unrelated", UID: types.UID("other-uid"), Controller: &unrelatedController},
		}
		rm, fakeClient, sts, pvc := setup(ownerReferences)
		sts.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
			WhenDeleted: appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
			WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
		}

		Expect(rm.DeleteStatefulSetRetainingPVCs(ctx, sts, v1.EventActionReconciling)).To(Succeed())
		Expect(k8serrors.IsNotFound(fakeClient.Get(ctx, client.ObjectKeyFromObject(sts), &appsv1.StatefulSet{}))).To(BeTrue())

		retained := &corev1.PersistentVolumeClaim{}
		Expect(fakeClient.Get(ctx, client.ObjectKeyFromObject(pvc), retained)).To(Succeed())
		Expect(retained.OwnerReferences).To(ConsistOf(ownerReferences[2]))
	})

	It("should retain PVCs when recreating a StatefulSet for an internal version change", func(ctx context.Context) {
		controller := true
		rm, fakeClient, sts, pvc := setup([]metav1.OwnerReference{{
			APIVersion: "apps/v1",
			Kind:       "StatefulSet",
			Name:       "test-0",
			UID:        types.UID("sts-uid"),
			Controller: &controller,
		}})

		current := &appsv1.StatefulSet{}
		Expect(fakeClient.Get(ctx, client.ObjectKeyFromObject(sts), current)).To(Succeed())
		current.Annotations = map[string]string{util.AnnotationStatefulSetVersion: "1.0.0"}
		current.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
			WhenDeleted: appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
			WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
		}
		Expect(fakeClient.Update(ctx, current)).To(Succeed())

		desiredSTS := current.DeepCopy()
		desiredSTS.Annotations[util.AnnotationStatefulSetVersion] = "2.0.0"
		result, err := rm.ReconcileReplicaResources(ctx, util.NewLogger(zap.NewRaw(zap.WriteTo(GinkgoWriter))), ReplicaUpdateInput{
			Revisions: RevisionState{ConfigurationRevision: "cfg-revision"},
			Existing:  ReplicaState{ReplicaResources: ReplicaResources{STS: current}},
			Desired: ReplicaResources{
				STS: desiredSTS,
				CFG: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
					Name:      "test-config",
					Namespace: "default",
				}},
			},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(result).NotTo(BeNil())
		Expect(k8serrors.IsNotFound(fakeClient.Get(ctx, client.ObjectKeyFromObject(sts), &appsv1.StatefulSet{}))).To(BeTrue())

		retained := &corev1.PersistentVolumeClaim{}
		Expect(fakeClient.Get(ctx, client.ObjectKeyFromObject(pvc), retained)).To(Succeed())
		Expect(retained.OwnerReferences).To(BeEmpty())
	})
})
