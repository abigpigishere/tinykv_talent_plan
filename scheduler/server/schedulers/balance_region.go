// Copyright 2017 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package schedulers

import (
	"github.com/pingcap-incubator/tinykv/scheduler/server/core"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/operator"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/opt"
	"sort"
)

func init() {
	schedule.RegisterSliceDecoderBuilder("balance-region", func(args []string) schedule.ConfigDecoder {
		return func(v interface{}) error {
			return nil
		}
	})
	schedule.RegisterScheduler("balance-region", func(opController *schedule.OperatorController, storage *core.Storage, decoder schedule.ConfigDecoder) (schedule.Scheduler, error) {
		return newBalanceRegionScheduler(opController), nil
	})
}

const (
	// balanceRegionRetryLimit is the limit to retry schedule for selected store.
	balanceRegionRetryLimit = 10
	balanceRegionName       = "balance-region-scheduler"
)

type balanceRegionScheduler struct {
	*baseScheduler
	name         string
	opController *schedule.OperatorController
}

// newBalanceRegionScheduler creates a scheduler that tends to keep regions on
// each store balanced.
func newBalanceRegionScheduler(opController *schedule.OperatorController, opts ...BalanceRegionCreateOption) schedule.Scheduler {
	base := newBaseScheduler(opController)
	s := &balanceRegionScheduler{
		baseScheduler: base,
		opController:  opController,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// BalanceRegionCreateOption is used to create a scheduler with an option.
type BalanceRegionCreateOption func(s *balanceRegionScheduler)

func (s *balanceRegionScheduler) GetName() string {
	if s.name != "" {
		return s.name
	}
	return balanceRegionName
}

func (s *balanceRegionScheduler) GetType() string {
	return "balance-region"
}

func (s *balanceRegionScheduler) IsScheduleAllowed(cluster opt.Cluster) bool {
	return s.opController.OperatorCount(operator.OpRegion) < cluster.GetRegionScheduleLimit()
}

func (s *balanceRegionScheduler) Schedule(cluster opt.Cluster) *operator.Operator {
	if !s.IsScheduleAllowed(cluster) {
		return nil
	}
	stores := make([]*core.StoreInfo, 0)
	for _, store := range cluster.GetStores() {
		if store.IsUp() && store.DownTime() < cluster.GetMaxStoreDownTime() {
			stores = append(stores, store)
		}
	}
	sort.Slice(stores, func(i, j int) bool {
		if stores[i].GetRegionSize() == stores[j].GetRegionSize() {
			return stores[i].GetID() < stores[j].GetID()
		}
		return stores[i].GetRegionSize() < stores[j].GetRegionSize()
	})
	for i := len(stores) - 1; i >= 0; i-- {
		source := stores[i]
		for _, selectRegions := range []func(uint64, func(core.RegionsContainer)){cluster.GetPendingRegionsWithLock, cluster.GetFollowersWithLock, cluster.GetLeadersWithLock} {
			for attempt := 0; attempt < balanceRegionRetryLimit; attempt++ {
				var region *core.RegionInfo
				selectRegions(source.GetID(), func(regions core.RegionsContainer) { region = regions.RandomRegion(nil, nil) })
				if region == nil {
					break
				}
				if len(region.GetPeers()) != cluster.GetMaxReplicas() || s.opController.GetOperator(region.GetID()) != nil {
					continue
				}
				for _, target := range stores {
					if region.GetStorePeer(target.GetID()) != nil {
						continue
					}
					if source.GetRegionSize()-target.GetRegionSize() <= 2*region.GetApproximateSize() {
						break
					}
					peer, err := cluster.AllocPeer(target.GetID())
					if err != nil {
						continue
					}
					op, err := operator.CreateMovePeerOperator(s.GetName(), cluster, region, operator.OpBalance, source.GetID(), target.GetID(), peer.Id)
					if err == nil {
						return op
					}
				}
			}
		}
	}
	return nil
}
