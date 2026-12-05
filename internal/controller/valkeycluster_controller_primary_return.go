package controller

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log"

	cachev1alpha1 "github.com/halter/valkey-cluster-operator/api/v1alpha1"
	internalValkey "github.com/halter/valkey-cluster-operator/internal/controller/valkey"
)

// primaryReturnStep is one failover towards shard forShard, which has no primary: failoverTo, a replica in shard
// intoShard, takes over from primaryPod.
type primaryReturnStep struct {
	failoverTo *internalValkey.ClusterNode
	primaryPod string
	intoShard  int
	forShard   int
}

// planPrimaryReturn plans the failover for a shard below shards whose pods hold no slots and include no primary, which
// the replication step cannot leave since it looks for a primary only among the shard's own pods. A spare primary sits
// in a StatefulSet at or above shards or beside another holding slots; a replica of one in the shard takes it over, or
// else one in the nearest shard whose only primary the shard's replicas follow, so no failover leaves a shard without
// a primary. Nil when no shard lacks one or no spare primary is reachable.
func planPrimaryReturn(name string, shards int, clusterNodes []*internalValkey.ClusterNode) *primaryReturnStep {
	podPattern := regexp.MustCompile(`^` + regexp.QuoteMeta(name) + `-(\d+)-\d+$`)
	shardOf := func(cn *internalValkey.ClusterNode) int {
		matches := podPattern.FindStringSubmatch(cn.Pod)
		if matches == nil {
			return -1
		}
		shardIdx, err := strconv.Atoi(matches[1])
		if err != nil {
			return -1
		}
		return shardIdx
	}
	nodeByID := make(map[string]*internalValkey.ClusterNode, len(clusterNodes))
	nodesByShard := map[int][]*internalValkey.ClusterNode{}
	holderCountByShard := map[int]int{}
	for _, cn := range clusterNodes {
		nodeByID[cn.ID] = cn
		shardIdx := shardOf(cn)
		if shardIdx < 0 {
			continue
		}
		nodesByShard[shardIdx] = append(nodesByShard[shardIdx], cn)
		if cn.HasSlots() {
			holderCountByShard[shardIdx]++
		}
	}
	for shardIdx := range nodesByShard {
		sort.Slice(nodesByShard[shardIdx], func(i, j int) bool {
			return nodesByShard[shardIdx][i].Pod < nodesByShard[shardIdx][j].Pod
		})
	}
	isSpare := func(primary *internalValkey.ClusterNode) bool {
		shardIdx := shardOf(primary)
		return shardIdx >= shards || holderCountByShard[shardIdx] > 1
	}
	for hole := 0; hole < shards; hole++ {
		nodeList := nodesByShard[hole]
		if len(nodeList) == 0 || holderCountByShard[hole] > 0 ||
			slices.ContainsFunc(nodeList, (*internalValkey.ClusterNode).IsMaster) {
			continue
		}
		visited := map[int]bool{hole: true}
		frontier := []int{hole}
		for len(frontier) > 0 {
			next := []int{}
			for _, shardIdx := range frontier {
				for _, cn := range nodesByShard[shardIdx] {
					primary, ok := nodeByID[cn.MasterNodeID]
					if !ok || cn.HasSlots() || !primary.HasSlots() {
						continue
					}
					if isSpare(primary) {
						return &primaryReturnStep{failoverTo: cn, primaryPod: primary.Pod, intoShard: shardIdx, forShard: hole}
					}
					if primaryShard := shardOf(primary); primaryShard >= 0 && !visited[primaryShard] {
						visited[primaryShard] = true
						next = append(next, primaryShard)
					}
				}
			}
			frontier = next
		}
	}
	return nil
}

// returnPrimary runs one primaryReturnStep: a coordinated CLUSTER FAILOVER on the replica, as shrinkShard runs its own.
func (r *ValkeyClusterReconciler) returnPrimary(ctx context.Context, valkeyCluster *cachev1alpha1.ValkeyCluster, step *primaryReturnStep) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Failing a spare primary over to a replica towards a shard that has no primary",
		"primaryPod", step.primaryPod, "replicaPod", step.failoverTo.Pod, "intoShard", step.intoShard,
		"forShard", step.forShard)
	replicaClient, err := r.NewValkeyClient(ctx, valkeyCluster, step.failoverTo.IP, VALKEY_PORT)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to create valkey client for failover on pod %s: %w", step.failoverTo.Pod, err)
	}
	defer replicaClient.Close()
	if err := replicaClient.Do(ctx, replicaClient.B().ClusterFailover().Build()).Error(); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to fail %s over to %s: %w", step.primaryPod, step.failoverTo.Pod, err)
	}
	r.Recorder.Event(valkeyCluster, "Normal", "PrimaryReturnFailover",
		fmt.Sprintf("Shard %d has no primary; failed %s over to %s, in shard %d", step.forShard, step.primaryPod,
			step.failoverTo.Pod, step.intoShard))
	return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
}
