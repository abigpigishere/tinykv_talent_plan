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

import pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"

// RaftLog manage the log entries, its struct look like:
//
//	snapshot/first.....applied....committed....stabled.....last
//	--------|------------------------------------------------|
//	                          log entries
//
// for simplify the RaftLog implement should manage all log entries
// that not truncated
type RaftLog struct {
	// storage contains all stable entries since the last snapshot.
	storage Storage

	// committed is the highest log position that is known to be in
	// stable storage on a quorum of nodes.
	committed uint64

	// applied is the highest log position that the application has
	// been instructed to apply to its state machine.
	// Invariant: applied <= committed
	applied uint64

	// log entries with index <= stabled are persisted to storage.
	// It is used to record the logs that are not persisted by storage yet.
	// Everytime handling `Ready`, the unstabled logs will be included.
	stabled uint64

	// all entries that have not yet compact.
	entries []pb.Entry

	// the incoming unstable snapshot, if any.
	// (Used in 2C)
	pendingSnapshot *pb.Snapshot

	offset uint64
}

// newLog loads the un-compacted suffix and the snapshot boundary.
func newLog(storage Storage) *RaftLog {
	first, err := storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	last, err := storage.LastIndex()
	if err != nil {
		panic(err)
	}
	entries, err := storage.Entries(first, last+1)
	if err != nil {
		panic(err)
	}
	return &RaftLog{storage: storage, entries: entries, offset: first, stabled: last, committed: first - 1, applied: first - 1}
}

func (l *RaftLog) maybeCompact() {
	first, err := l.storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	if first > l.offset {
		cut := min(first-l.offset, uint64(len(l.entries)))
		l.entries = append([]pb.Entry(nil), l.entries[cut:]...)
		l.offset = first
	}
}

func (l *RaftLog) allEntries() []pb.Entry { return l.entries }
func (l *RaftLog) unstableEntries() []pb.Entry {
	start := max(l.stabled+1, l.offset)
	if start > l.LastIndex() {
		return []pb.Entry{}
	}
	return l.entries[start-l.offset:]
}
func (l *RaftLog) nextEnts() []pb.Entry {
	start := max(l.applied+1, l.offset)
	if start > l.committed {
		return nil
	}
	return l.entries[start-l.offset : l.committed+1-l.offset]
}
func (l *RaftLog) LastIndex() uint64 { return l.offset + uint64(len(l.entries)) - 1 }
func (l *RaftLog) Term(i uint64) (uint64, error) {
	if i >= l.offset && i <= l.LastIndex() {
		return l.entries[i-l.offset].Term, nil
	}
	if !IsEmptySnap(l.pendingSnapshot) && i == l.pendingSnapshot.Metadata.Index {
		return l.pendingSnapshot.Metadata.Term, nil
	}
	if i >= l.offset {
		return 0, ErrUnavailable
	}
	return l.storage.Term(i)
}

// appendEntries truncates only the conflicting, uncommitted suffix.
func (l *RaftLog) appendEntries(entries ...pb.Entry) {
	if len(entries) == 0 {
		return
	}
	index := entries[0].Index
	if index <= l.committed {
		panic("overwriting committed raft log")
	}
	l.entries = append(l.entries[:index-l.offset], entries...)
	l.stabled = min(l.stabled, index-1)
}
