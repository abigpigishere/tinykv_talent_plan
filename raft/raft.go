// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"errors"
	"math/rand"
	"sort"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// None is a placeholder node ID used when there is no leader.
const None uint64 = 0

// StateType represents the role of a node in a cluster.
type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped is returned when the proposal is ignored by some cases,
// so that the proposer can be notified and fail fast.
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config contains the parameters to start a raft.
type Config struct {
	// ID is the identity of the local raft. ID cannot be 0.
	ID uint64

	// peers contains the IDs of all nodes (including self) in the raft cluster. It
	// should only be set when starting a new raft cluster. Restarting raft from
	// previous configuration will panic if peers is set. peer is private and only
	// used for testing right now.
	peers []uint64

	// ElectionTick is the number of Node.Tick invocations that must pass between
	// elections. That is, if a follower does not receive any message from the
	// leader of current term before ElectionTick has elapsed, it will become
	// candidate and start an election. ElectionTick must be greater than
	// HeartbeatTick. We suggest ElectionTick = 10 * HeartbeatTick to avoid
	// unnecessary leader switching.
	ElectionTick int
	// HeartbeatTick is the number of Node.Tick invocations that must pass between
	// heartbeats. That is, a leader sends heartbeat messages to maintain its
	// leadership every HeartbeatTick ticks.
	HeartbeatTick int

	// Storage is the storage for raft. raft generates entries and states to be
	// stored in storage. raft reads the persisted entries and states out of
	// Storage when it needs. raft reads out the previous state and configuration
	// out of storage when restarting.
	Storage Storage
	// Applied is the last applied index. It should only be set when restarting
	// raft. raft will not return entries to the application smaller or equal to
	// Applied. If Applied is unset when restarting, raft might return previous
	// applied entries. This is a very application dependent configuration.
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress represents a follower’s progress in the view of the leader. Leader maintains
// progresses of all followers, and sends entries to the follower based on its progress.
type Progress struct {
	Match, Next uint64
}

type Raft struct {
	id uint64

	Term uint64
	Vote uint64

	// the log
	RaftLog *RaftLog

	// log replication progress of each peers
	Prs map[uint64]*Progress

	// this peer's role
	State StateType

	// votes records
	votes map[uint64]bool

	// msgs need to send
	msgs []pb.Message

	// the leader id
	Lead uint64

	// heartbeat interval, should send
	heartbeatTimeout int
	// baseline of election interval
	electionTimeout int
	// number of ticks since it reached last heartbeatTimeout.
	// only leader keeps heartbeatElapsed.
	heartbeatElapsed int
	// Ticks since it reached last electionTimeout when it is leader or candidate.
	// Number of ticks since it reached last electionTimeout or received a
	// valid message from current leader when it is a follower.
	electionElapsed int

	// leadTransferee is id of the leader transfer target when its value is not zero.
	// Follow the procedure defined in section 3.10 of Raft phd thesis.
	// (https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)
	// (Used in 3A leader transfer)
	leadTransferee uint64

	// Only one conf change may be pending (in the log, but not yet
	// applied) at a time. This is enforced via PendingConfIndex, which
	// is set to a value >= the log index of the latest pending
	// configuration change (if any). Config changes are only allowed to
	// be proposed if the leader's applied index is greater than this
	// value.
	// (Used in 3A conf change)
	PendingConfIndex          uint64
	randomizedElectionTimeout int
}

// newRaft restores persisted state before participating in elections.
func newRaft(c *Config) *Raft {
	if err := c.validate(); err != nil {
		panic(err)
	}
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}
	peers := c.peers
	if len(cs.Nodes) > 0 {
		if len(peers) > 0 {
			panic("both persisted and initial peers supplied")
		}
		peers = cs.Nodes
	}
	r := &Raft{id: c.ID, RaftLog: newLog(c.Storage), Prs: make(map[uint64]*Progress), heartbeatTimeout: c.HeartbeatTick, electionTimeout: c.ElectionTick}
	for _, id := range peers {
		r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
	}
	r.becomeFollower(hs.Term, None)
	r.Vote = hs.Vote
	if hs.Commit > 0 {
		r.RaftLog.committed = hs.Commit
	}
	if c.Applied > 0 {
		r.RaftLog.applied = c.Applied
	}
	return r
}
func (r *Raft) send(m pb.Message) {
	if m.MsgType != pb.MessageType_MsgTransferLeader {
		m.From = r.id
	}
	if m.MsgType != pb.MessageType_MsgPropose {
		m.Term = r.Term
	}
	r.msgs = append(r.msgs, m)
}
func (r *Raft) sendAppend(to uint64) bool {
	pr := r.Prs[to]
	if pr == nil {
		return false
	}
	next := max(1, pr.Next)
	term, err := r.RaftLog.Term(next - 1)
	if err != nil || next < r.RaftLog.offset {
		var snapshot pb.Snapshot
		if !IsEmptySnap(r.RaftLog.pendingSnapshot) {
			snapshot = *r.RaftLog.pendingSnapshot
		} else {
			snapshot, err = r.RaftLog.storage.Snapshot()
			if err != nil {
				return false
			}
		}
		if IsEmptySnap(&snapshot) {
			return false
		}
		r.send(pb.Message{MsgType: pb.MessageType_MsgSnapshot, To: to, Snapshot: &snapshot})
		return true
	}
	m := pb.Message{MsgType: pb.MessageType_MsgAppend, To: to, Index: next - 1, LogTerm: term, Commit: r.RaftLog.committed}
	if next <= r.RaftLog.LastIndex() {
		for _, ent := range r.RaftLog.entries[next-r.RaftLog.offset:] {
			entry := ent
			m.Entries = append(m.Entries, &entry)
		}
	}
	r.send(m)
	return true
}
func (r *Raft) broadcastAppend() {
	for id := range r.Prs {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}
func (r *Raft) sendHeartbeat(to uint64) {
	r.send(pb.Message{MsgType: pb.MessageType_MsgHeartbeat, To: to, Commit: min(r.Prs[to].Match, r.RaftLog.committed)})
}
func (r *Raft) tick() {
	if r.State == StateLeader {
		r.electionElapsed++
		if r.leadTransferee != None && r.electionElapsed >= r.electionTimeout {
			r.leadTransferee = None
		}
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTimeout {
			r.heartbeatElapsed = 0
			_ = r.Step(pb.Message{MsgType: pb.MessageType_MsgBeat})
		}
	} else {
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			_ = r.Step(pb.Message{MsgType: pb.MessageType_MsgHup})
		}
	}
}
func (r *Raft) reset(term uint64) {
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	r.Lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.randomizedElectionTimeout = r.electionTimeout + rand.Intn(r.electionTimeout)
	r.votes = make(map[uint64]bool)
	r.leadTransferee = None
}
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	r.reset(term)
	r.State = StateFollower
	r.Lead = lead
}
func (r *Raft) becomeCandidate() {
	r.reset(r.Term + 1)
	r.State = StateCandidate
	r.Vote = r.id
	r.votes[r.id] = true
}
func (r *Raft) becomeLeader() {
	r.reset(r.Term)
	r.State = StateLeader
	r.Lead = r.id
	for id := range r.Prs {
		r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
	}
	r.PendingConfIndex = 0
	for _, entry := range r.RaftLog.entries {
		if entry.EntryType == pb.EntryType_EntryConfChange && entry.Index > r.RaftLog.applied {
			r.PendingConfIndex = entry.Index
		}
	}
	r.appendProposal([]*pb.Entry{{}})
}
func (r *Raft) appendProposal(entries []*pb.Entry) {
	for _, e := range entries {
		entry := *e
		entry.Term = r.Term
		entry.Index = r.RaftLog.LastIndex() + 1
		if entry.EntryType == pb.EntryType_EntryConfChange {
			r.PendingConfIndex = entry.Index
		}
		r.RaftLog.appendEntries(entry)
	}
	if pr := r.Prs[r.id]; pr != nil {
		pr.Match = r.RaftLog.LastIndex()
		pr.Next = pr.Match + 1
	}
	r.maybeCommit()
}
func (r *Raft) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.Prs))
	for _, pr := range r.Prs {
		matches = append(matches, pr.Match)
	}
	if len(matches) == 0 {
		return false
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	index := matches[len(matches)/2]
	term, err := r.RaftLog.Term(index)
	if err == nil && term == r.Term && index > r.RaftLog.committed {
		r.RaftLog.committed = index
		return true
	}
	return false
}
func (r *Raft) campaign() {
	if r.State == StateLeader || r.Prs[r.id] == nil {
		return
	}
	r.becomeCandidate()
	if len(r.Prs) == 1 {
		r.becomeLeader()
		return
	}
	last := r.RaftLog.LastIndex()
	term := mustTerm(r.RaftLog.Term(last))
	for id := range r.Prs {
		if id != r.id {
			r.send(pb.Message{MsgType: pb.MessageType_MsgRequestVote, To: id, Index: last, LogTerm: term})
		}
	}
}
func (r *Raft) Step(m pb.Message) error {
	if m.Term != 0 {
		if m.Term > r.Term {
			lead := uint64(None)
			if m.MsgType == pb.MessageType_MsgAppend || m.MsgType == pb.MessageType_MsgHeartbeat || m.MsgType == pb.MessageType_MsgSnapshot {
				lead = m.From
			}
			r.becomeFollower(m.Term, lead)
		} else if m.Term < r.Term {
			return nil
		}
	}
	switch m.MsgType {
	case pb.MessageType_MsgHup:
		r.campaign()
	case pb.MessageType_MsgBeat:
		if r.State == StateLeader {
			for id := range r.Prs {
				if id != r.id {
					r.sendHeartbeat(id)
				}
			}
		}
	case pb.MessageType_MsgRequestVote:
		last := r.RaftLog.LastIndex()
		term := mustTerm(r.RaftLog.Term(last))
		grant := (r.Vote == None || r.Vote == m.From) && (m.LogTerm > term || m.LogTerm == term && m.Index >= last)
		if grant {
			r.Vote = m.From
			r.electionElapsed = 0
		}
		r.send(pb.Message{MsgType: pb.MessageType_MsgRequestVoteResponse, To: m.From, Reject: !grant})
	case pb.MessageType_MsgRequestVoteResponse:
		if r.State != StateCandidate || r.Prs[m.From] == nil {
			return nil
		}
		if _, exists := r.votes[m.From]; !exists {
			r.votes[m.From] = !m.Reject
		}
		yes, no := 0, 0
		for _, vote := range r.votes {
			if vote {
				yes++
			} else {
				no++
			}
		}
		if yes > len(r.Prs)/2 {
			r.becomeLeader()
			r.broadcastAppend()
		} else if no > len(r.Prs)/2 {
			r.becomeFollower(r.Term, None)
		}
	case pb.MessageType_MsgAppend:
		r.becomeFollower(r.Term, m.From)
		r.handleAppendEntries(m)
	case pb.MessageType_MsgHeartbeat:
		r.becomeFollower(r.Term, m.From)
		r.handleHeartbeat(m)
	case pb.MessageType_MsgSnapshot:
		r.becomeFollower(r.Term, m.From)
		r.handleSnapshot(m)
	case pb.MessageType_MsgPropose:
		if r.State != StateLeader {
			return ErrProposalDropped
		}
		if r.Prs[r.id] == nil || r.leadTransferee != None {
			return ErrProposalDropped
		}
		for _, entry := range m.Entries {
			if entry.EntryType == pb.EntryType_EntryConfChange && r.PendingConfIndex > r.RaftLog.applied {
				return ErrProposalDropped
			}
		}
		r.appendProposal(m.Entries)
		r.broadcastAppend()
	case pb.MessageType_MsgAppendResponse:
		if r.State != StateLeader {
			return nil
		}
		pr := r.Prs[m.From]
		if pr == nil {
			return nil
		}
		if m.Reject {
			if m.Index < pr.Match {
				return nil
			}
			pr.Next = max(pr.Match+1, min(pr.Next-1, m.Index+1))
			r.sendAppend(m.From)
		} else if m.Index > pr.Match {
			pr.Match = m.Index
			pr.Next = m.Index + 1
			if r.maybeCommit() {
				r.broadcastAppend()
			} else if pr.Match < r.RaftLog.LastIndex() {
				r.sendAppend(m.From)
			}
		}
		if !m.Reject && m.From == r.leadTransferee && pr.Match == r.RaftLog.LastIndex() {
			r.send(pb.Message{MsgType: pb.MessageType_MsgTimeoutNow, To: m.From})
		}
	case pb.MessageType_MsgTransferLeader:
		if r.State != StateLeader {
			if r.Lead != None {
				m.To = r.Lead
				r.send(m)
			}
			return nil
		}
		if r.Prs[m.From] == nil {
			return nil
		}
		if m.From == r.id {
			r.leadTransferee = None
			return nil
		}
		if r.leadTransferee == m.From {
			return nil
		}
		r.leadTransferee = m.From
		r.electionElapsed = 0
		if r.Prs[m.From].Match == r.RaftLog.LastIndex() {
			r.send(pb.Message{MsgType: pb.MessageType_MsgTimeoutNow, To: m.From})
		} else {
			r.sendAppend(m.From)
		}
	case pb.MessageType_MsgTimeoutNow:
		r.campaign()
	case pb.MessageType_MsgHeartbeatResponse:
		if r.State == StateLeader && r.Prs[m.From] != nil && r.Prs[m.From].Match < r.RaftLog.LastIndex() {
			r.sendAppend(m.From)
		}
	}
	return nil
}
func (r *Raft) handleAppendEntries(m pb.Message) {
	if m.Index < r.RaftLog.committed {
		r.send(pb.Message{MsgType: pb.MessageType_MsgAppendResponse, To: m.From, Index: r.RaftLog.committed})
		return
	}
	term, err := r.RaftLog.Term(m.Index)
	if err != nil || term != m.LogTerm {
		r.send(pb.Message{MsgType: pb.MessageType_MsgAppendResponse, To: m.From, Reject: true, Index: m.Index})
		return
	}
	for i, e := range m.Entries {
		old, err := r.RaftLog.Term(e.Index)
		if err != nil || old != e.Term {
			entries := make([]pb.Entry, len(m.Entries)-i)
			for j, p := range m.Entries[i:] {
				entries[j] = *p
			}
			r.RaftLog.appendEntries(entries...)
			break
		}
	}
	last := m.Index + uint64(len(m.Entries))
	r.RaftLog.committed = max(r.RaftLog.committed, min(m.Commit, last))
	r.send(pb.Message{MsgType: pb.MessageType_MsgAppendResponse, To: m.From, Index: last})
}
func (r *Raft) handleHeartbeat(m pb.Message) {
	r.RaftLog.committed = max(r.RaftLog.committed, min(m.Commit, r.RaftLog.LastIndex()))
	r.send(pb.Message{MsgType: pb.MessageType_MsgHeartbeatResponse, To: m.From})
}
func (r *Raft) handleSnapshot(m pb.Message) {
	if IsEmptySnap(m.Snapshot) {
		return
	}
	snapshot := m.Snapshot
	index := snapshot.Metadata.Index
	if index > r.RaftLog.committed {
		if term, err := r.RaftLog.Term(index); err == nil && term == snapshot.Metadata.Term {
			r.RaftLog.committed = index
		} else {
			l := r.RaftLog
			l.pendingSnapshot = snapshot
			l.entries = nil
			l.offset = index + 1
			l.stabled = index
			l.committed = index
			r.Prs = make(map[uint64]*Progress)
			for _, id := range snapshot.Metadata.ConfState.Nodes {
				r.Prs[id] = &Progress{Next: index + 1}
			}
		}
	}
	r.send(pb.Message{MsgType: pb.MessageType_MsgAppendResponse, To: m.From, Index: r.RaftLog.committed})
}
func (r *Raft) addNode(id uint64) {
	r.PendingConfIndex = 0
	if _, ok := r.Prs[id]; ok {
		return
	}
	r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
	if id == r.id {
		r.Prs[id].Match = r.RaftLog.LastIndex()
	}
}
func (r *Raft) removeNode(id uint64) {
	r.PendingConfIndex = 0
	delete(r.Prs, id)
	if r.leadTransferee == id {
		r.leadTransferee = None
	}
	if r.State == StateLeader && r.maybeCommit() {
		r.broadcastAppend()
	}
}
