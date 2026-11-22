package raftstore

import (
	"fmt"
	"time"

	"github.com/Connor1996/badger"
	"github.com/Connor1996/badger/y"
	"github.com/golang/protobuf/proto"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/message"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/meta"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/runner"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/snap"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/util"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/log"
	"github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/metapb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/raft_cmdpb"
	rspb "github.com/pingcap-incubator/tinykv/proto/pkg/raft_serverpb"
	"github.com/pingcap-incubator/tinykv/scheduler/pkg/btree"
	"github.com/pingcap/errors"
)

type PeerTick int

const (
	PeerTickRaft               PeerTick = 0
	PeerTickRaftLogGC          PeerTick = 1
	PeerTickSplitRegionCheck   PeerTick = 2
	PeerTickSchedulerHeartbeat PeerTick = 3
)

type peerMsgHandler struct {
	*peer
	ctx *GlobalContext
}

func newPeerMsgHandler(peer *peer, ctx *GlobalContext) *peerMsgHandler {
	return &peerMsgHandler{
		peer: peer,
		ctx:  ctx,
	}
}

func (d *peerMsgHandler) HandleRaftReady() {
	if d.stopped {
		return
	}
	if !d.RaftGroup.HasReady() {
		return
	}
	rd := d.RaftGroup.Ready()
	result, err := d.peerStorage.SaveReadyState(&rd)
	if err != nil {
		panic(err)
	}
	if result != nil {
		storeMeta := d.ctx.storeMeta
		storeMeta.Lock()
		if len(result.PrevRegion.Peers) > 0 {
			storeMeta.regionRanges.Delete(&regionItem{region: result.PrevRegion})
		}
		storeMeta.regionRanges.ReplaceOrInsert(&regionItem{region: result.Region})
		storeMeta.setRegion(result.Region, d.peer)
		storeMeta.Unlock()
		for len(d.proposals) > 0 && d.proposals[0].index <= rd.Snapshot.Metadata.Index {
			NotifyStaleReq(d.Term(), d.proposals[0].cb)
			d.proposals = d.proposals[1:]
		}
	}
	d.Send(d.ctx.trans, rd.Messages)
	for _, entry := range rd.CommittedEntries {
		if entry.Index <= d.peerStorage.AppliedIndex() {
			continue
		}
		d.applyCommittedEntry(entry)
		if d.stopped {
			return
		}
	}
	d.RaftGroup.Advance(rd)
}

func (d *peerMsgHandler) HandleMsg(msg message.Msg) {
	switch msg.Type {
	case message.MsgTypeRaftMessage:
		raftMsg := msg.Data.(*rspb.RaftMessage)
		if err := d.onRaftMsg(raftMsg); err != nil {
			log.Errorf("%s handle raft message error %v", d.Tag, err)
		}
	case message.MsgTypeRaftCmd:
		raftCMD := msg.Data.(*message.MsgRaftCmd)
		d.proposeRaftCommand(raftCMD.Request, raftCMD.Callback)
	case message.MsgTypeTick:
		d.onTick()
	case message.MsgTypeSplitRegion:
		split := msg.Data.(*message.MsgSplitRegion)
		log.Infof("%s on split with %v", d.Tag, split.SplitKey)
		d.onPrepareSplitRegion(split.RegionEpoch, split.SplitKey, split.Callback)
	case message.MsgTypeRegionApproximateSize:
		d.onApproximateRegionSize(msg.Data.(uint64))
	case message.MsgTypeGcSnap:
		gcSnap := msg.Data.(*message.MsgGCSnap)
		d.onGCSnap(gcSnap.Snaps)
	case message.MsgTypeStart:
		d.startTicker()
	}
}

func (d *peerMsgHandler) preProposeRaftCommand(req *raft_cmdpb.RaftCmdRequest) error {
	// Check store_id, make sure that the msg is dispatched to the right place.
	if err := util.CheckStoreID(req, d.storeID()); err != nil {
		return err
	}

	// Check whether the store has the right peer to handle the request.
	regionID := d.regionId
	leaderID := d.LeaderId()
	if !d.IsLeader() {
		leader := d.getPeerFromCache(leaderID)
		return &util.ErrNotLeader{RegionId: regionID, Leader: leader}
	}
	// peer_id must be the same as peer's.
	if err := util.CheckPeerID(req, d.PeerId()); err != nil {
		return err
	}
	// Check whether the term is stale.
	if err := util.CheckTerm(req, d.Term()); err != nil {
		return err
	}
	err := util.CheckRegionEpoch(req, d.Region(), true)
	if errEpochNotMatching, ok := err.(*util.ErrEpochNotMatch); ok {
		// Attach the region which might be split from the current region. But it doesn't
		// matter if the region is not split from the current region. If the region meta
		// received by the TiKV driver is newer than the meta cached in the driver, the meta is
		// updated.
		siblingRegion := d.findSiblingRegion()
		if siblingRegion != nil {
			errEpochNotMatching.Regions = append(errEpochNotMatching.Regions, siblingRegion)
		}
		return errEpochNotMatching
	}
	return err
}

func (d *peerMsgHandler) proposeRaftCommand(msg *raft_cmdpb.RaftCmdRequest, cb *message.Callback) {
	err := d.preProposeRaftCommand(msg)
	if err != nil {
		cb.Done(ErrResp(err))
		return
	}
	if admin := msg.AdminRequest; admin != nil {
		switch admin.CmdType {
		case raft_cmdpb.AdminCmdType_TransferLeader:
			d.RaftGroup.TransferLeader(admin.TransferLeader.Peer.Id)
			response := newCmdResp()
			BindRespTerm(response, d.Term())
			response.AdminResponse = &raft_cmdpb.AdminResponse{CmdType: admin.CmdType, TransferLeader: &raft_cmdpb.TransferLeaderResponse{}}
			cb.Done(response)
			return
		case raft_cmdpb.AdminCmdType_CompactLog, raft_cmdpb.AdminCmdType_ChangePeer, raft_cmdpb.AdminCmdType_Split:
		default:
			cb.Done(ErrResp(errors.New("unsupported admin command")))
			return
		}
	}

	data, err := msg.Marshal()
	if err != nil {
		cb.Done(ErrResp(err))
		return
	}
	index := d.nextProposalIndex()
	if admin := msg.AdminRequest; admin != nil && admin.CmdType == raft_cmdpb.AdminCmdType_ChangePeer {
		change := admin.ChangePeer
		err = d.RaftGroup.ProposeConfChange(eraftpb.ConfChange{ChangeType: change.ChangeType, NodeId: change.Peer.Id, Context: data})
	} else {
		err = d.RaftGroup.Propose(data)
	}
	if err != nil {
		cb.Done(ErrResp(err))
		return
	}
	if cb != nil {
		d.proposals = append(d.proposals, &proposal{index: index, term: d.Term(), cb: cb})
	}
}

func (d *peerMsgHandler) onTick() {
	if d.stopped {
		return
	}
	d.ticker.tickClock()
	if d.ticker.isOnTick(PeerTickRaft) {
		d.onRaftBaseTick()
	}
	if d.ticker.isOnTick(PeerTickRaftLogGC) {
		d.onRaftGCLogTick()
	}
	if d.ticker.isOnTick(PeerTickSchedulerHeartbeat) {
		d.onSchedulerHeartbeatTick()
	}
	if d.ticker.isOnTick(PeerTickSplitRegionCheck) {
		d.onSplitRegionCheckTick()
	}
	d.ctx.tickDriverSender <- d.regionId
}

func (d *peerMsgHandler) startTicker() {
	d.ticker = newTicker(d.regionId, d.ctx.cfg)
	d.ctx.tickDriverSender <- d.regionId
	d.ticker.schedule(PeerTickRaft)
	d.ticker.schedule(PeerTickRaftLogGC)
	d.ticker.schedule(PeerTickSplitRegionCheck)
	d.ticker.schedule(PeerTickSchedulerHeartbeat)
}

func (d *peerMsgHandler) onRaftBaseTick() {
	d.RaftGroup.Tick()
	d.ticker.schedule(PeerTickRaft)
}

func (d *peerMsgHandler) ScheduleCompactLog(truncatedIndex uint64) {
	raftLogGCTask := &runner.RaftLogGCTask{
		RaftEngine: d.ctx.engine.Raft,
		RegionID:   d.regionId,
		StartIdx:   d.LastCompactedIdx,
		EndIdx:     truncatedIndex + 1,
	}
	d.LastCompactedIdx = raftLogGCTask.EndIdx
	d.ctx.raftLogGCTaskSender <- raftLogGCTask
}

func (d *peerMsgHandler) onRaftMsg(msg *rspb.RaftMessage) error {
	log.Debugf("%s handle raft message %s from %d to %d",
		d.Tag, msg.GetMessage().GetMsgType(), msg.GetFromPeer().GetId(), msg.GetToPeer().GetId())
	if !d.validateRaftMessage(msg) {
		return nil
	}
	if d.stopped {
		return nil
	}
	if msg.GetIsTombstone() {
		// we receive a message tells us to remove self.
		d.handleGCPeerMsg(msg)
		return nil
	}
	if d.checkMessage(msg) {
		return nil
	}
	key, err := d.checkSnapshot(msg)
	if err != nil {
		return err
	}
	if key != nil {
		// If the snapshot file is not used again, then it's OK to
		// delete them here. If the snapshot file will be reused when
		// receiving, then it will fail to pass the check again, so
		// missing snapshot files should not be noticed.
		s, err1 := d.ctx.snapMgr.GetSnapshotForApplying(*key)
		if err1 != nil {
			return err1
		}
		d.ctx.snapMgr.DeleteSnapshot(*key, s, false)
		return nil
	}
	d.insertPeerCache(msg.GetFromPeer())
	err = d.RaftGroup.Step(*msg.GetMessage())
	if err != nil {
		return err
	}
	if d.AnyNewPeerCatchUp(msg.FromPeer.Id) {
		d.HeartbeatScheduler(d.ctx.schedulerTaskSender)
	}
	return nil
}

// return false means the message is invalid, and can be ignored.
func (d *peerMsgHandler) validateRaftMessage(msg *rspb.RaftMessage) bool {
	regionID := msg.GetRegionId()
	from := msg.GetFromPeer()
	to := msg.GetToPeer()
	log.Debugf("[region %d] handle raft message %s from %d to %d", regionID, msg, from.GetId(), to.GetId())
	if to.GetStoreId() != d.storeID() {
		log.Warnf("[region %d] store not match, to store id %d, mine %d, ignore it",
			regionID, to.GetStoreId(), d.storeID())
		return false
	}
	if msg.RegionEpoch == nil {
		log.Errorf("[region %d] missing epoch in raft message, ignore it", regionID)
		return false
	}
	return true
}

// / Checks if the message is sent to the correct peer.
// /
// / Returns true means that the message can be dropped silently.
func (d *peerMsgHandler) checkMessage(msg *rspb.RaftMessage) bool {
	fromEpoch := msg.GetRegionEpoch()
	isVoteMsg := util.IsVoteMessage(msg.Message)
	fromStoreID := msg.FromPeer.GetStoreId()

	// Let's consider following cases with three nodes [1, 2, 3] and 1 is leader:
	// a. 1 removes 2, 2 may still send MsgAppendResponse to 1.
	//  We should ignore this stale message and let 2 remove itself after
	//  applying the ConfChange log.
	// b. 2 is isolated, 1 removes 2. When 2 rejoins the cluster, 2 will
	//  send stale MsgRequestVote to 1 and 3, at this time, we should tell 2 to gc itself.
	// c. 2 is isolated but can communicate with 3. 1 removes 3.
	//  2 will send stale MsgRequestVote to 3, 3 should ignore this message.
	// d. 2 is isolated but can communicate with 3. 1 removes 2, then adds 4, remove 3.
	//  2 will send stale MsgRequestVote to 3, 3 should tell 2 to gc itself.
	// e. 2 is isolated. 1 adds 4, 5, 6, removes 3, 1. Now assume 4 is leader.
	//  After 2 rejoins the cluster, 2 may send stale MsgRequestVote to 1 and 3,
	//  1 and 3 will ignore this message. Later 4 will send messages to 2 and 2 will
	//  rejoin the raft group again.
	// f. 2 is isolated. 1 adds 4, 5, 6, removes 3, 1. Now assume 4 is leader, and 4 removes 2.
	//  unlike case e, 2 will be stale forever.
	// TODO: for case f, if 2 is stale for a long time, 2 will communicate with scheduler and scheduler will
	// tell 2 is stale, so 2 can remove itself.
	region := d.Region()
	if util.IsEpochStale(fromEpoch, region.RegionEpoch) && util.FindPeer(region, fromStoreID) == nil {
		// The message is stale and not in current region.
		handleStaleMsg(d.ctx.trans, msg, region.RegionEpoch, isVoteMsg)
		return true
	}
	target := msg.GetToPeer()
	if target.Id < d.PeerId() {
		log.Infof("%s target peer ID %d is less than %d, msg maybe stale", d.Tag, target.Id, d.PeerId())
		return true
	} else if target.Id > d.PeerId() {
		if d.MaybeDestroy() {
			log.Infof("%s is stale as received a larger peer %s, destroying", d.Tag, target)
			d.destroyPeer()
			d.ctx.router.sendStore(message.NewMsg(message.MsgTypeStoreRaftMessage, msg))
		}
		return true
	}
	return false
}

func handleStaleMsg(trans Transport, msg *rspb.RaftMessage, curEpoch *metapb.RegionEpoch,
	needGC bool) {
	regionID := msg.RegionId
	fromPeer := msg.FromPeer
	toPeer := msg.ToPeer
	msgType := msg.Message.GetMsgType()

	if !needGC {
		log.Infof("[region %d] raft message %s is stale, current %v ignore it",
			regionID, msgType, curEpoch)
		return
	}
	gcMsg := &rspb.RaftMessage{
		RegionId:    regionID,
		FromPeer:    toPeer,
		ToPeer:      fromPeer,
		RegionEpoch: curEpoch,
		IsTombstone: true,
	}
	if err := trans.Send(gcMsg); err != nil {
		log.Errorf("[region %d] send message failed %v", regionID, err)
	}
}

func (d *peerMsgHandler) handleGCPeerMsg(msg *rspb.RaftMessage) {
	fromEpoch := msg.RegionEpoch
	if !util.IsEpochStale(d.Region().RegionEpoch, fromEpoch) {
		return
	}
	if !util.PeerEqual(d.Meta, msg.ToPeer) {
		log.Infof("%s receive stale gc msg, ignore", d.Tag)
		return
	}
	log.Infof("%s peer %s receives gc message, trying to remove", d.Tag, msg.ToPeer)
	if d.MaybeDestroy() {
		d.destroyPeer()
	}
}

// Returns `None` if the `msg` doesn't contain a snapshot or it contains a snapshot which
// doesn't conflict with any other snapshots or regions. Otherwise a `snap.SnapKey` is returned.
func (d *peerMsgHandler) checkSnapshot(msg *rspb.RaftMessage) (*snap.SnapKey, error) {
	if msg.Message.Snapshot == nil {
		return nil, nil
	}
	regionID := msg.RegionId
	snapshot := msg.Message.Snapshot
	key := snap.SnapKeyFromRegionSnap(regionID, snapshot)
	snapData := new(rspb.RaftSnapshotData)
	err := snapData.Unmarshal(snapshot.Data)
	if err != nil {
		return nil, err
	}
	snapRegion := snapData.Region
	peerID := msg.ToPeer.Id
	var contains bool
	for _, peer := range snapRegion.Peers {
		if peer.Id == peerID {
			contains = true
			break
		}
	}
	if !contains {
		log.Infof("%s %s doesn't contains peer %d, skip", d.Tag, snapRegion, peerID)
		return &key, nil
	}
	meta := d.ctx.storeMeta
	meta.Lock()
	defer meta.Unlock()
	if !util.RegionEqual(meta.regions[d.regionId], d.Region()) {
		if !d.isInitialized() {
			log.Infof("%s stale delegate detected, skip", d.Tag)
			return &key, nil
		} else {
			panic(fmt.Sprintf("%s meta corrupted %s != %s", d.Tag, meta.regions[d.regionId], d.Region()))
		}
	}

	existRegions := meta.getOverlapRegions(snapRegion)
	for _, existRegion := range existRegions {
		if existRegion.GetId() == snapRegion.GetId() {
			continue
		}
		log.Infof("%s region overlapped %s %s", d.Tag, existRegion, snapRegion)
		return &key, nil
	}

	// check if snapshot file exists.
	_, err = d.ctx.snapMgr.GetSnapshotForApplying(key)
	if err != nil {
		return nil, err
	}
	return nil, nil
}

func (d *peerMsgHandler) destroyPeer() {
	log.Infof("%s starts destroy", d.Tag)
	regionID := d.regionId
	// We can't destroy a peer which is applying snapshot.
	meta := d.ctx.storeMeta
	meta.Lock()
	defer meta.Unlock()
	isInitialized := d.isInitialized()
	if err := d.Destroy(d.ctx.engine, false); err != nil {
		// If not panic here, the peer will be recreated in the next restart,
		// then it will be gc again. But if some overlap region is created
		// before restarting, the gc action will delete the overlap region's
		// data too.
		panic(fmt.Sprintf("%s destroy peer %v", d.Tag, err))
	}
	d.ctx.router.close(regionID)
	d.stopped = true
	if isInitialized && meta.regionRanges.Delete(&regionItem{region: d.Region()}) == nil {
		panic(d.Tag + " meta corruption detected")
	}
	if _, ok := meta.regions[regionID]; !ok {
		panic(d.Tag + " meta corruption detected")
	}
	delete(meta.regions, regionID)
}

func (d *peerMsgHandler) findSiblingRegion() (result *metapb.Region) {
	meta := d.ctx.storeMeta
	meta.RLock()
	defer meta.RUnlock()
	item := &regionItem{region: d.Region()}
	meta.regionRanges.AscendGreaterOrEqual(item, func(i btree.Item) bool {
		result = i.(*regionItem).region
		return true
	})
	return
}

func (d *peerMsgHandler) onRaftGCLogTick() {
	d.ticker.schedule(PeerTickRaftLogGC)
	if !d.IsLeader() {
		return
	}

	appliedIdx := d.peerStorage.AppliedIndex()
	firstIdx, _ := d.peerStorage.FirstIndex()
	var compactIdx uint64
	if appliedIdx > firstIdx && appliedIdx-firstIdx >= d.ctx.cfg.RaftLogGcCountLimit {
		compactIdx = appliedIdx
	} else {
		return
	}

	y.Assert(compactIdx > 0)
	compactIdx -= 1
	if compactIdx < firstIdx {
		// In case compact_idx == first_idx before subtraction.
		return
	}

	term, err := d.RaftGroup.Raft.RaftLog.Term(compactIdx)
	if err != nil {
		log.Fatalf("appliedIdx: %d, firstIdx: %d, compactIdx: %d", appliedIdx, firstIdx, compactIdx)
		panic(err)
	}

	// Create a compact log request and notify directly.
	regionID := d.regionId
	request := newCompactLogRequest(regionID, d.Meta, compactIdx, term)
	d.proposeRaftCommand(request, nil)
}

func (d *peerMsgHandler) onSplitRegionCheckTick() {
	d.ticker.schedule(PeerTickSplitRegionCheck)
	// To avoid frequent scan, we only add new scan tasks if all previous tasks
	// have finished.
	if len(d.ctx.splitCheckTaskSender) > 0 {
		return
	}

	if !d.IsLeader() {
		return
	}
	if d.ApproximateSize != nil && d.SizeDiffHint < d.ctx.cfg.RegionSplitSize/8 {
		return
	}
	d.ctx.splitCheckTaskSender <- &runner.SplitCheckTask{
		Region: d.Region(),
	}
	d.SizeDiffHint = 0
}

func (d *peerMsgHandler) onPrepareSplitRegion(regionEpoch *metapb.RegionEpoch, splitKey []byte, cb *message.Callback) {
	if err := d.validateSplitRegion(regionEpoch, splitKey); err != nil {
		cb.Done(ErrResp(err))
		return
	}
	region := d.Region()
	d.ctx.schedulerTaskSender <- &runner.SchedulerAskSplitTask{
		Region:   region,
		SplitKey: splitKey,
		Peer:     d.Meta,
		Callback: cb,
	}
}

func (d *peerMsgHandler) validateSplitRegion(epoch *metapb.RegionEpoch, splitKey []byte) error {
	if len(splitKey) == 0 {
		err := errors.Errorf("%s split key should not be empty", d.Tag)
		log.Error(err)
		return err
	}

	if !d.IsLeader() {
		// region on this store is no longer leader, skipped.
		log.Infof("%s not leader, skip", d.Tag)
		return &util.ErrNotLeader{
			RegionId: d.regionId,
			Leader:   d.getPeerFromCache(d.LeaderId()),
		}
	}

	region := d.Region()
	latestEpoch := region.GetRegionEpoch()

	// This is a little difference for `check_region_epoch` in region split case.
	// Here we just need to check `version` because `conf_ver` will be update
	// to the latest value of the peer, and then send to Scheduler.
	if latestEpoch.Version != epoch.Version {
		log.Infof("%s epoch changed, retry later, prev_epoch: %s, epoch %s",
			d.Tag, latestEpoch, epoch)
		return &util.ErrEpochNotMatch{
			Message: fmt.Sprintf("%s epoch changed %s != %s, retry later", d.Tag, latestEpoch, epoch),
			Regions: []*metapb.Region{region},
		}
	}
	return nil
}

func (d *peerMsgHandler) onApproximateRegionSize(size uint64) {
	d.ApproximateSize = &size
}

func (d *peerMsgHandler) onSchedulerHeartbeatTick() {
	d.ticker.schedule(PeerTickSchedulerHeartbeat)

	if !d.IsLeader() {
		return
	}
	d.HeartbeatScheduler(d.ctx.schedulerTaskSender)
}

func (d *peerMsgHandler) onGCSnap(snaps []snap.SnapKeyWithSending) {
	compactedIdx := d.peerStorage.truncatedIndex()
	compactedTerm := d.peerStorage.truncatedTerm()
	for _, snapKeyWithSending := range snaps {
		key := snapKeyWithSending.SnapKey
		if snapKeyWithSending.IsSending {
			snap, err := d.ctx.snapMgr.GetSnapshotForSending(key)
			if err != nil {
				log.Errorf("%s failed to load snapshot for %s %v", d.Tag, key, err)
				continue
			}
			if key.Term < compactedTerm || key.Index < compactedIdx {
				log.Infof("%s snap file %s has been compacted, delete", d.Tag, key)
				d.ctx.snapMgr.DeleteSnapshot(key, snap, false)
			} else if fi, err1 := snap.Meta(); err1 == nil {
				modTime := fi.ModTime()
				if time.Since(modTime) > 4*time.Hour {
					log.Infof("%s snap file %s has been expired, delete", d.Tag, key)
					d.ctx.snapMgr.DeleteSnapshot(key, snap, false)
				}
			}
		} else if key.Term <= compactedTerm &&
			(key.Index < compactedIdx || key.Index == compactedIdx) {
			log.Infof("%s snap file %s has been applied, delete", d.Tag, key)
			a, err := d.ctx.snapMgr.GetSnapshotForApplying(key)
			if err != nil {
				log.Errorf("%s failed to load snapshot for %s %v", d.Tag, key, err)
				continue
			}
			d.ctx.snapMgr.DeleteSnapshot(key, a, false)
		}
	}
}

func newAdminRequest(regionID uint64, peer *metapb.Peer) *raft_cmdpb.RaftCmdRequest {
	return &raft_cmdpb.RaftCmdRequest{
		Header: &raft_cmdpb.RaftRequestHeader{
			RegionId: regionID,
			Peer:     peer,
		},
	}
}

func newCompactLogRequest(regionID uint64, peer *metapb.Peer, compactIndex, compactTerm uint64) *raft_cmdpb.RaftCmdRequest {
	req := newAdminRequest(regionID, peer)
	req.AdminRequest = &raft_cmdpb.AdminRequest{
		CmdType: raft_cmdpb.AdminCmdType_CompactLog,
		CompactLog: &raft_cmdpb.CompactLogRequest{
			CompactIndex: compactIndex,
			CompactTerm:  compactTerm,
		},
	}
	return req
}

// applyCommittedEntry applies state-machine changes and the applied index atomically.
func (d *peerMsgHandler) applyCommittedEntry(entry eraftpb.Entry) {
	var cb *message.Callback
	for len(d.proposals) > 0 && d.proposals[0].index <= entry.Index {
		p := d.proposals[0]
		d.proposals = d.proposals[1:]
		if p.index == entry.Index && p.term == entry.Term {
			cb = p.cb
		} else {
			NotifyStaleReq(d.Term(), p.cb)
		}
	}
	response := newCmdResp()
	BindRespTerm(response, d.Term())
	state := proto.Clone(d.peerStorage.applyState).(*rspb.RaftApplyState)
	state.AppliedIndex = entry.Index
	var cmd raft_cmdpb.RaftCmdRequest
	var change eraftpb.ConfChange
	commandData := entry.Data
	isConfChange := entry.EntryType == eraftpb.EntryType_EntryConfChange
	if isConfChange {
		if err := change.Unmarshal(entry.Data); err != nil {
			panic(err)
		}
		commandData = change.Context
	}
	if len(commandData) > 0 {
		if err := cmd.Unmarshal(commandData); err != nil {
			panic(err)
		}
		if err := util.CheckRegionEpoch(&cmd, d.Region(), true); err != nil {
			BindRespError(response, err)
		}
		if response.Header.Error == nil {
			for _, request := range cmd.Requests {
				var key []byte
				switch request.CmdType {
				case raft_cmdpb.CmdType_Get:
					key = request.Get.Key
				case raft_cmdpb.CmdType_Put:
					key = request.Put.Key
				case raft_cmdpb.CmdType_Delete:
					key = request.Delete.Key
				case raft_cmdpb.CmdType_Snap:
					continue
				default:
					BindRespError(response, errors.New("unsupported KV command"))
					continue
				}
				if err := util.CheckKeyInRegion(key, d.Region()); err != nil {
					BindRespError(response, err)
					break
				}
			}
		}
	}
	var updatedRegion, splitRegion *metapb.Region
	if response.Header.Error == nil && cmd.AdminRequest != nil {
		var err error
		updatedRegion, splitRegion, err = d.prepareRegionChange(cmd.AdminRequest)
		if err != nil {
			BindRespError(response, err)
		}
	}
	compactIndex := uint64(0)
	err := d.ctx.engine.Kv.Update(func(txn *badger.Txn) error {
		if len(commandData) > 0 && response.Header.Error == nil {
			if admin := cmd.AdminRequest; admin != nil {
				response.AdminResponse = &raft_cmdpb.AdminResponse{CmdType: admin.CmdType}
				switch admin.CmdType {
				case raft_cmdpb.AdminCmdType_CompactLog:
					compact := admin.CompactLog
					if compact.CompactIndex > state.TruncatedState.Index && compact.CompactIndex < entry.Index {
						state.TruncatedState = &rspb.RaftTruncatedState{Index: compact.CompactIndex, Term: compact.CompactTerm}
						compactIndex = compact.CompactIndex
					}
					response.AdminResponse.CompactLog = &raft_cmdpb.CompactLogResponse{}
				case raft_cmdpb.AdminCmdType_ChangePeer:
					response.AdminResponse.ChangePeer = &raft_cmdpb.ChangePeerResponse{Region: updatedRegion}
				case raft_cmdpb.AdminCmdType_Split:
					response.AdminResponse.Split = &raft_cmdpb.SplitResponse{Regions: []*metapb.Region{updatedRegion, splitRegion}}
				}
				for _, region := range []*metapb.Region{updatedRegion, splitRegion} {
					if region == nil {
						continue
					}
					data, err := (&rspb.RegionLocalState{Region: region, State: rspb.PeerState_Normal}).Marshal()
					if err != nil {
						return err
					}
					if err = txn.Set(meta.RegionStateKey(region.Id), data); err != nil {
						return err
					}
				}
				if splitRegion != nil {
					initial := &rspb.RaftApplyState{AppliedIndex: meta.RaftInitLogIndex, TruncatedState: &rspb.RaftTruncatedState{Index: meta.RaftInitLogIndex, Term: meta.RaftInitLogTerm}}
					data, err := initial.Marshal()
					if err != nil {
						return err
					}
					if err = txn.Set(meta.ApplyStateKey(splitRegion.Id), data); err != nil {
						return err
					}
				}
			} else {
				for _, request := range cmd.Requests {
					resp := &raft_cmdpb.Response{CmdType: request.CmdType}
					switch request.CmdType {
					case raft_cmdpb.CmdType_Get:
						value, err := engine_util.GetCFFromTxn(txn, request.Get.Cf, request.Get.Key)
						if err != nil && err != badger.ErrKeyNotFound {
							return err
						}
						resp.Get = &raft_cmdpb.GetResponse{Value: value}
					case raft_cmdpb.CmdType_Put:
						if err := txn.Set(engine_util.KeyWithCF(request.Put.Cf, request.Put.Key), request.Put.Value); err != nil {
							return err
						}
						resp.Put = &raft_cmdpb.PutResponse{}
					case raft_cmdpb.CmdType_Delete:
						if err := txn.Delete(engine_util.KeyWithCF(request.Delete.Cf, request.Delete.Key)); err != nil {
							return err
						}
						resp.Delete = &raft_cmdpb.DeleteResponse{}
					case raft_cmdpb.CmdType_Snap:
						resp.Snap = &raft_cmdpb.SnapResponse{Region: proto.Clone(d.Region()).(*metapb.Region)}
					}
					response.Responses = append(response.Responses, resp)
				}
			}
		}
		data, err := state.Marshal()
		if err != nil {
			return err
		}
		return txn.Set(meta.ApplyStateKey(d.regionId), data)
	})
	if err != nil {
		panic(err)
	}
	d.peerStorage.applyState = state
	if response.Header.Error == nil {
		for _, request := range cmd.Requests {
			if request.Put != nil {
				d.SizeDiffHint += uint64(len(request.Put.Key) + len(request.Put.Value))
			}
			if request.Delete != nil {
				d.SizeDiffHint += uint64(len(request.Delete.Key))
			}
		}
		if updatedRegion != nil {
			d.installRegionChange(updatedRegion, splitRegion)
		}
	}
	if isConfChange {
		if response.Header.Error != nil {
			change.NodeId = 0
		}
		d.RaftGroup.ApplyConfChange(change)
	}
	if compactIndex > 0 {
		d.ScheduleCompactLog(compactIndex)
	}
	if cb != nil {
		if response.Header.Error == nil {
			for _, resp := range response.Responses {
				if resp.CmdType == raft_cmdpb.CmdType_Snap {
					cb.Txn = d.ctx.engine.Kv.NewTransaction(false)
					break
				}
			}
		}
		cb.Done(response)
	}
	if isConfChange && response.Header.Error == nil && util.FindPeer(d.Region(), d.storeID()) == nil {
		d.destroyPeer()
		return
	}
	if updatedRegion != nil && d.IsLeader() {
		d.HeartbeatScheduler(d.ctx.schedulerTaskSender)
	}
}

// prepareRegionChange validates an admin command before changing durable metadata.
func (d *peerMsgHandler) prepareRegionChange(admin *raft_cmdpb.AdminRequest) (*metapb.Region, *metapb.Region, error) {
	switch admin.CmdType {
	case raft_cmdpb.AdminCmdType_ChangePeer:
		request := admin.ChangePeer
		region := proto.Clone(d.Region()).(*metapb.Region)
		existing := util.FindPeer(region, request.Peer.StoreId)
		switch request.ChangeType {
		case eraftpb.ConfChangeType_AddNode:
			if existing != nil {
				if existing.Id != request.Peer.Id {
					return nil, nil, errors.New("store already has another peer")
				}
				return region, nil, nil
			}
			region.Peers = append(region.Peers, proto.Clone(request.Peer).(*metapb.Peer))
		case eraftpb.ConfChangeType_RemoveNode:
			if existing == nil || existing.Id != request.Peer.Id {
				return region, nil, nil
			}
			peers := make([]*metapb.Peer, 0, len(region.Peers)-1)
			for _, p := range region.Peers {
				if p.Id != request.Peer.Id {
					peers = append(peers, p)
				}
			}
			region.Peers = peers
		default:
			return nil, nil, errors.New("unsupported configuration change")
		}
		region.RegionEpoch.ConfVer++
		return region, nil, nil
	case raft_cmdpb.AdminCmdType_Split:
		request := admin.Split
		if err := util.CheckKeyInRegionExclusive(request.SplitKey, d.Region()); err != nil {
			return nil, nil, err
		}
		if request.NewRegionId == 0 || request.NewRegionId == d.regionId || len(request.NewPeerIds) != len(d.Region().Peers) {
			return nil, nil, errors.New("invalid split region or peer IDs")
		}
		left := proto.Clone(d.Region()).(*metapb.Region)
		right := proto.Clone(d.Region()).(*metapb.Region)
		left.EndKey = append([]byte(nil), request.SplitKey...)
		right.StartKey = append([]byte(nil), request.SplitKey...)
		right.Id = request.NewRegionId
		left.RegionEpoch.Version++
		right.RegionEpoch.Version++
		for i := range right.Peers {
			right.Peers[i].Id = request.NewPeerIds[i]
		}
		return left, right, nil
	}
	return nil, nil, nil
}

// installRegionChange publishes metadata only after the state-machine transaction commits.
func (d *peerMsgHandler) installRegionChange(region, newRegion *metapb.Region) {
	previous := d.Region()
	var newPeer *peer
	if newRegion != nil {
		var err error
		newPeer, err = createPeer(d.storeID(), d.ctx.cfg, d.ctx.regionTaskSender, d.ctx.engine, newRegion)
		if err != nil {
			panic(err)
		}
	}
	storeMeta := d.ctx.storeMeta
	storeMeta.Lock()
	storeMeta.regionRanges.Delete(&regionItem{region: previous})
	storeMeta.regionRanges.ReplaceOrInsert(&regionItem{region: region})
	storeMeta.setRegion(region, d.peer)
	var votes []*rspb.RaftMessage
	if newRegion != nil {
		storeMeta.regions[newRegion.Id] = newRegion
		storeMeta.regionRanges.ReplaceOrInsert(&regionItem{region: newRegion})
		pending := storeMeta.pendingVotes[:0]
		for _, vote := range storeMeta.pendingVotes {
			if vote.RegionId == newRegion.Id {
				votes = append(votes, vote)
			} else {
				pending = append(pending, vote)
			}
		}
		storeMeta.pendingVotes = pending
		d.ctx.router.register(newPeer)
	}
	storeMeta.Unlock()
	for _, p := range region.Peers {
		if d.peerCache[p.Id] == nil {
			d.PeersStartPendingTime[p.Id] = time.Now()
		}
		d.insertPeerCache(p)
	}
	for id := range d.peerCache {
		found := false
		for _, p := range region.Peers {
			if id == p.Id {
				found = true
				break
			}
		}
		if !found {
			d.removePeerCache(id)
			delete(d.PeersStartPendingTime, id)
		}
	}
	if newPeer != nil {
		newPeer.MaybeCampaign(d.IsLeader())
		_ = d.ctx.router.send(newRegion.Id, message.Msg{Type: message.MsgTypeStart})
		for _, vote := range votes {
			_ = d.ctx.router.send(newRegion.Id, message.Msg{Type: message.MsgTypeRaftMessage, Data: vote})
		}
		d.SizeDiffHint = 0
		d.ApproximateSize = nil
		if newPeer.IsLeader() {
			newPeer.HeartbeatScheduler(d.ctx.schedulerTaskSender)
		}
	}
}
