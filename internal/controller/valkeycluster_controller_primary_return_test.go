package controller

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	internalValkey "github.com/halter/valkey-cluster-operator/internal/controller/valkey"
)

var _ = Describe("planPrimaryReturn", func() {
	primary := func(pod, id string, start, end int) *internalValkey.ClusterNode {
		return &internalValkey.ClusterNode{Pod: pod, ID: id, IP: pod + "-ip", Flags: []string{"master"},
			SlotRanges: []*internalValkey.ClusterSlotRange{{Start: start, End: end}}}
	}
	emptyPrimary := func(pod, id string) *internalValkey.ClusterNode {
		return &internalValkey.ClusterNode{Pod: pod, ID: id, IP: pod + "-ip", Flags: []string{"master"}}
	}
	replica := func(pod, id, masterID string) *internalValkey.ClusterNode {
		return &internalValkey.ClusterNode{Pod: pod, ID: id, IP: pod + "-ip", MasterNodeID: masterID, Flags: []string{"slave"}}
	}
	// failover is what a coordinated CLUSTER FAILOVER leaves: the replica holds its primary's slots, and the old
	// primary and its other replicas follow it.
	failover := func(nodes []*internalValkey.ClusterNode, to *internalValkey.ClusterNode) {
		var from *internalValkey.ClusterNode
		for _, cn := range nodes {
			if cn.ID == to.MasterNodeID {
				from = cn
			}
		}
		Expect(from).NotTo(BeNil())
		to.Flags, to.SlotRanges, to.MasterNodeID = []string{"master"}, from.SlotRanges, ""
		for _, cn := range nodes {
			if cn.MasterNodeID == from.ID {
				cn.MasterNodeID = to.ID
			}
		}
		from.Flags, from.SlotRanges, from.MasterNodeID = []string{"slave"}, nil, to.ID
	}
	holdersByShard := func(nodes []*internalValkey.ClusterNode, shards int) []int {
		counts := make([]int, shards)
		for _, cn := range nodes {
			for shardIdx := 0; shardIdx < shards; shardIdx++ {
				if cn.HasSlots() && len(cn.Pod) > len(fmt.Sprintf("vk-%d-", shardIdx)) &&
					cn.Pod[:len(fmt.Sprintf("vk-%d-", shardIdx))] == fmt.Sprintf("vk-%d-", shardIdx) {
					counts[shardIdx]++
				}
			}
		}
		return counts
	}

	It("plans nothing when every shard holds its primary", func() {
		nodes := []*internalValkey.ClusterNode{primary("vk-0-0", "a", 0, 8191), replica("vk-0-1", "b", "a"),
			primary("vk-1-1", "c", 8192, 16383), replica("vk-1-0", "d", "c")}
		Expect(planPrimaryReturn("vk", 2, nodes)).To(BeNil())
	})

	It("fails a primary held above the spec's shards over to the shard's own replica", func() {
		nodes := []*internalValkey.ClusterNode{replica("vk-0-0", "a", "q"), replica("vk-0-1", "b", "q"),
			primary("vk-1-0", "c", 8192, 16383), replica("vk-1-1", "d", "c"), primary("vk-2-1", "q", 0, 8191)}
		step := planPrimaryReturn("vk", 2, nodes)
		Expect(step).NotTo(BeNil())
		Expect(step.failoverTo.Pod).To(Equal("vk-0-0"))
		Expect(step.primaryPod).To(Equal("vk-2-1"))
		Expect(step.intoShard).To(Equal(0))
		Expect(step.forShard).To(Equal(0))
	})

	It("takes one of two primaries holding slots in one shard", func() {
		nodes := []*internalValkey.ClusterNode{replica("vk-0-0", "a", "x"), replica("vk-0-1", "b", "x"),
			primary("vk-1-0", "c", 8192, 16383), primary("vk-1-1", "x", 0, 8191)}
		step := planPrimaryReturn("vk", 2, nodes)
		Expect(step).NotTo(BeNil())
		Expect(step.failoverTo.Pod).To(Equal("vk-0-0"))
		Expect(step.primaryPod).To(Equal("vk-1-1"))
	})

	It("never takes a shard's only primary, and goes first where that shard reaches a spare one", func() {
		nodes := []*internalValkey.ClusterNode{replica("vk-0-0", "a", "c"), replica("vk-0-1", "b", "c"),
			primary("vk-1-0", "c", 0, 8191), replica("vk-1-1", "d", "q"),
			primary("vk-2-0", "e", 8192, 16383), replica("vk-2-1", "f", "e"), primary("vk-3-0", "q", 16000, 16383)}
		nodes[4].SlotRanges = []*internalValkey.ClusterSlotRange{{Start: 8192, End: 15999}}
		step := planPrimaryReturn("vk", 3, nodes)
		Expect(step).NotTo(BeNil())
		Expect(step.failoverTo.Pod).To(Equal("vk-1-1"))
		Expect(step.primaryPod).To(Equal("vk-3-0"))
		Expect(step.intoShard).To(Equal(1))
		Expect(step.forShard).To(Equal(0))
	})

	It("plans nothing when no spare primary is reachable", func() {
		nodes := []*internalValkey.ClusterNode{replica("vk-0-0", "a", "c"), replica("vk-0-1", "b", "c"),
			primary("vk-1-0", "c", 0, 16383), replica("vk-1-1", "d", "c")}
		Expect(planPrimaryReturn("vk", 2, nodes)).To(BeNil())
	})

	It("leaves a shard alone whose primary holds no slots yet, as a shard a scale-up added", func() {
		nodes := []*internalValkey.ClusterNode{primary("vk-0-0", "a", 0, 16383), replica("vk-0-1", "b", "a"),
			emptyPrimary("vk-1-0", "c"), emptyPrimary("vk-1-1", "d")}
		Expect(planPrimaryReturn("vk", 2, nodes)).To(BeNil())
	})

	It("leaves a shard alone that has no Ready pod", func() {
		nodes := []*internalValkey.ClusterNode{primary("vk-0-0", "a", 0, 16383), replica("vk-0-1", "b", "a")}
		Expect(planPrimaryReturn("vk", 2, nodes)).To(BeNil())
	})

	It("reads the shard from the pod's name, not a prefix of another's", func() {
		nodes := []*internalValkey.ClusterNode{replica("vk-1-0", "a", "q"), replica("vk-1-1", "b", "q"),
			primary("vk-10-0", "c", 8192, 16383), replica("vk-10-1", "d", "c"), primary("vk-11-0", "q", 0, 8191)}
		for shardIdx := 0; shardIdx < 10; shardIdx++ {
			if shardIdx != 1 {
				nodes = append(nodes, emptyPrimary(fmt.Sprintf("vk-%d-0", shardIdx), fmt.Sprintf("e%d", shardIdx)))
			}
		}
		step := planPrimaryReturn("vk", 11, nodes)
		Expect(step).NotTo(BeNil())
		Expect(step.failoverTo.Pod).To(Equal("vk-1-0"))
		Expect(step.primaryPod).To(Equal("vk-11-0"))
	})

	// A shape a cluster reached after a shard count decrease, cut to four shards: shard 0's pods followed a primary in
	// StatefulSet 5, shard 1's followed shard 2's only primary, whose StatefulSet's other pod followed one in StatefulSet
	// 4. Shard 3's two primaries with slots, which no shard without a primary follows, are left to the replication
	// step, as before.
	It("brings every shard its own primary, one failover at a time, never leaving one without", func() {
		nodes := []*internalValkey.ClusterNode{
			replica("vk-0-0", "a0", "s5"), replica("vk-0-1", "a1", "s5"),
			replica("vk-1-0", "b0", "p2"), replica("vk-1-1", "b1", "p2"),
			primary("vk-2-0", "p2", 4096, 8191), replica("vk-2-1", "c1", "s4"),
			primary("vk-3-0", "p3", 8192, 12287), primary("vk-3-1", "x3", 12288, 14335),
			primary("vk-4-0", "s4", 14336, 16383), replica("vk-4-1", "d1", "s4"),
			primary("vk-5-0", "s5", 0, 4095), replica("vk-5-1", "e1", "s5"),
			replica("vk-6-0", "f0", "x3"),
		}
		steps := 0
		for step := planPrimaryReturn("vk", 4, nodes); step != nil; step = planPrimaryReturn("vk", 4, nodes) {
			before := holdersByShard(nodes, 4)
			failover(nodes, step.failoverTo)
			after := holdersByShard(nodes, 4)
			for shardIdx := range after {
				if before[shardIdx] > 0 {
					Expect(after[shardIdx]).To(BeNumerically(">", 0), "shard %d lost its primary", shardIdx)
				}
			}
			steps++
			Expect(steps).To(BeNumerically("<=", 8))
		}
		Expect(holdersByShard(nodes, 4)).To(Equal([]int{1, 1, 1, 2}))
	})
})
