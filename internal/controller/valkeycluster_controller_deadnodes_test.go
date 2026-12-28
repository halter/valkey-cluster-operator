package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	cachev1alpha1 "github.com/halter/valkey-cluster-operator/api/v1alpha1"
	internalValkey "github.com/halter/valkey-cluster-operator/internal/controller/valkey"
)

var _ = Describe("awaitingFirstSlots", func() {
	allSlots := []*internalValkey.ClusterSlotRange{{Start: 0, End: 16383}}
	cluster := func(available metav1.ConditionStatus, slotRange string) *cachev1alpha1.ValkeyCluster {
		return &cachev1alpha1.ValkeyCluster{
			Status: cachev1alpha1.ValkeyClusterStatus{
				Conditions: []metav1.Condition{{Type: typeAvailableValkeyCluster, Status: available}},
				ClusterNodes: map[string][]cachev1alpha1.ValkeyClusterNode{
					"shard:0": {{Pod: "vk-0-0", SlotRange: slotRange}},
				},
			},
		}
	}

	It("is true for a cluster with no status yet", func() {
		Expect(awaitingFirstSlots(&cachev1alpha1.ValkeyCluster{}, allSlots)).To(BeTrue())
	})

	It("is true for a cluster whose nodes have met but own no slots", func() {
		slotRange := internalValkey.ToStatusClusterNode(internalValkey.ClusterNode{}).SlotRange
		Expect(awaitingFirstSlots(cluster(metav1.ConditionFalse, slotRange), allSlots)).To(BeTrue())
	})

	It("is false when a cluster that was available has lost every slot", func() {
		Expect(awaitingFirstSlots(cluster(metav1.ConditionTrue, "[]"), allSlots)).To(BeFalse())
	})

	It("is false when the status still records slots on a node", func() {
		Expect(awaitingFirstSlots(cluster(metav1.ConditionFalse, "[0-16383]"), allSlots)).To(BeFalse())
	})

	It("is false when only some slots have no owner", func() {
		someSlots := []*internalValkey.ClusterSlotRange{{Start: 5461, End: 10922}}
		Expect(awaitingFirstSlots(&cachev1alpha1.ValkeyCluster{}, someSlots)).To(BeFalse())
	})
})
