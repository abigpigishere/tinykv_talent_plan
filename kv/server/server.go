package server

import (
	"context"

	"github.com/pingcap-incubator/tinykv/kv/coprocessor"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/storage/raft_storage"
	"github.com/pingcap-incubator/tinykv/kv/transaction/latches"
	"github.com/pingcap-incubator/tinykv/kv/transaction/mvcc"
	coppb "github.com/pingcap-incubator/tinykv/proto/pkg/coprocessor"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/tinykvpb"
	"github.com/pingcap/tidb/kv"
)

var _ tinykvpb.TinyKvServer = new(Server)

// Server is a TinyKV server, it 'faces outwards', sending and receiving messages from clients such as TinySQL.
type Server struct {
	storage storage.Storage

	// (Used in 4B)
	Latches *latches.Latches

	// coprocessor API handler, out of course scope
	copHandler *coprocessor.CopHandler
}

func NewServer(storage storage.Storage) *Server {
	return &Server{
		storage: storage,
		Latches: latches.NewLatches(),
	}
}

// The below functions are Server's gRPC API (implements TinyKvServer).

// Raft commands (tinykv <-> tinykv)
// Only used for RaftStorage, so trivially forward it.
func (server *Server) Raft(stream tinykvpb.TinyKv_RaftServer) error {
	return server.storage.(*raft_storage.RaftStorage).Raft(stream)
}

// Snapshot stream (tinykv <-> tinykv)
// Only used for RaftStorage, so trivially forward it.
func (server *Server) Snapshot(stream tinykvpb.TinyKv_SnapshotServer) error {
	return server.storage.(*raft_storage.RaftStorage).Snapshot(stream)
}

// Transactional API.
func (server *Server) KvGet(_ context.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
	resp := &kvrpcpb.GetResponse{}
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	defer reader.Close()
	txn := mvcc.NewMvccTxn(reader, req.Version)
	lock, err := txn.GetLock(req.Key)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	if lock.IsLockedFor(req.Key, req.Version, resp) {
		return resp, nil
	}
	resp.Value, err = txn.GetValue(req.Key)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	resp.NotFound = resp.Value == nil
	return resp, nil
}

func (server *Server) KvPrewrite(_ context.Context, req *kvrpcpb.PrewriteRequest) (*kvrpcpb.PrewriteResponse, error) {
	resp := &kvrpcpb.PrewriteResponse{}
	mutationKeys := make([][]byte, 0, len(req.Mutations))
	for _, mutation := range req.Mutations {
		mutationKeys = append(mutationKeys, mutation.Key)
	}
	keys := uniqueKeys(mutationKeys)
	if len(keys) == 0 {
		return resp, nil
	}
	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	defer reader.Close()
	txn := mvcc.NewMvccTxn(reader, req.StartVersion)
	for _, mutation := range req.Mutations {
		key := mutation.Key
		current, _, err := txn.CurrentWrite(key)
		if err != nil {
			return resp, transactionError(err, &resp.RegionError)
		}
		if current != nil {
			if current.Kind == mvcc.WriteKindRollback {
				resp.Errors = append(resp.Errors, &kvrpcpb.KeyError{Abort: "transaction has already been rolled back"})
			}
			continue
		}
		write, commitTS, err := txn.MostRecentCommittedWrite(key)
		if err != nil {
			return resp, transactionError(err, &resp.RegionError)
		}
		if write != nil && commitTS >= req.StartVersion {
			resp.Errors = append(resp.Errors, &kvrpcpb.KeyError{Conflict: &kvrpcpb.WriteConflict{StartTs: req.StartVersion, ConflictTs: commitTS, Key: key, Primary: req.PrimaryLock}})
			continue
		}
		lock, err := txn.GetLock(key)
		if err != nil {
			return resp, transactionError(err, &resp.RegionError)
		}
		if lock != nil && lock.Ts != req.StartVersion {
			resp.Errors = append(resp.Errors, &kvrpcpb.KeyError{Locked: lock.Info(key)})
			continue
		}
		var kind mvcc.WriteKind
		switch mutation.Op {
		case kvrpcpb.Op_Put:
			kind = mvcc.WriteKindPut
			txn.PutValue(key, mutation.Value)
		case kvrpcpb.Op_Del:
			kind = mvcc.WriteKindDelete
			txn.DeleteValue(key)
		default:
			resp.Errors = append(resp.Errors, &kvrpcpb.KeyError{Abort: "unsupported prewrite mutation"})
			continue
		}
		ttl := req.LockTtl
		if lock != nil && lock.Ttl > ttl {
			ttl = lock.Ttl
		}
		txn.PutLock(key, &mvcc.Lock{Primary: req.PrimaryLock, Ts: req.StartVersion, Ttl: ttl, Kind: kind})
	}
	// A failed prewrite must not persist any of its buffered mutations.
	if len(resp.Errors) > 0 {
		return resp, nil
	}
	return resp, transactionError(server.writeTransaction(req.Context, txn, keys), &resp.RegionError)
}

func (server *Server) KvCommit(_ context.Context, req *kvrpcpb.CommitRequest) (*kvrpcpb.CommitResponse, error) {
	resp := &kvrpcpb.CommitResponse{}
	keys := uniqueKeys(req.Keys)
	if len(keys) == 0 {
		return resp, nil
	}
	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	defer reader.Close()
	txn := mvcc.NewMvccTxn(reader, req.StartVersion)
	resp.Error, err = commitTransaction(txn, keys, req.CommitVersion)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	if resp.Error != nil {
		return resp, nil
	}
	return resp, transactionError(server.writeTransaction(req.Context, txn, keys), &resp.RegionError)
}

func (server *Server) KvScan(_ context.Context, req *kvrpcpb.ScanRequest) (*kvrpcpb.ScanResponse, error) {
	resp := &kvrpcpb.ScanResponse{}
	if req.Limit == 0 {
		return resp, nil
	}
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	defer reader.Close()
	txn := mvcc.NewMvccTxn(reader, req.Version)
	scan := mvcc.NewScanner(req.StartKey, txn)
	defer scan.Close()
	for uint32(len(resp.Pairs)) < req.Limit {
		key, value, err := scan.Next()
		if keyErr, ok := err.(*mvcc.KeyError); ok {
			resp.Pairs = append(resp.Pairs, &kvrpcpb.KvPair{Key: key, Error: &keyErr.KeyError})
			continue
		}
		if err != nil {
			resp.Pairs = nil
			return resp, transactionError(err, &resp.RegionError)
		}
		if key == nil {
			break
		}
		resp.Pairs = append(resp.Pairs, &kvrpcpb.KvPair{Key: key, Value: value})
	}
	return resp, nil
}

func (server *Server) KvCheckTxnStatus(_ context.Context, req *kvrpcpb.CheckTxnStatusRequest) (*kvrpcpb.CheckTxnStatusResponse, error) {
	resp := &kvrpcpb.CheckTxnStatusResponse{}
	keys := [][]byte{req.PrimaryKey}
	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	defer reader.Close()
	txn := mvcc.NewMvccTxn(reader, req.LockTs)
	write, commitTS, err := txn.CurrentWrite(req.PrimaryKey)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	if write != nil {
		if write.Kind != mvcc.WriteKindRollback {
			resp.CommitVersion = commitTS
		}
		return resp, nil
	}
	lock, err := txn.GetLock(req.PrimaryKey)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	if lock != nil && lock.Ts == req.LockTs {
		now, start := mvcc.PhysicalTime(req.CurrentTs), mvcc.PhysicalTime(lock.Ts)
		if now < start || now-start < lock.Ttl {
			resp.LockTtl = lock.Ttl
			return resp, nil
		}
		txn.DeleteLock(req.PrimaryKey)
		resp.Action = kvrpcpb.Action_TTLExpireRollback
	} else {
		resp.Action = kvrpcpb.Action_LockNotExistRollback
	}
	txn.DeleteValue(req.PrimaryKey)
	txn.PutWrite(req.PrimaryKey, req.LockTs, &mvcc.Write{StartTS: req.LockTs, Kind: mvcc.WriteKindRollback})
	return resp, transactionError(server.writeTransaction(req.Context, txn, keys), &resp.RegionError)
}

func (server *Server) KvBatchRollback(_ context.Context, req *kvrpcpb.BatchRollbackRequest) (*kvrpcpb.BatchRollbackResponse, error) {
	resp := &kvrpcpb.BatchRollbackResponse{}
	keys := uniqueKeys(req.Keys)
	if len(keys) == 0 {
		return resp, nil
	}
	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	defer reader.Close()
	txn := mvcc.NewMvccTxn(reader, req.StartVersion)
	resp.Error, err = rollbackTransaction(txn, keys)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	if resp.Error != nil {
		return resp, nil
	}
	return resp, transactionError(server.writeTransaction(req.Context, txn, keys), &resp.RegionError)
}

func (server *Server) KvResolveLock(ctx context.Context, req *kvrpcpb.ResolveLockRequest) (*kvrpcpb.ResolveLockResponse, error) {
	resp := &kvrpcpb.ResolveLockResponse{}
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	locks, err := mvcc.AllLocksForTxn(mvcc.NewMvccTxn(reader, req.StartVersion))
	reader.Close()
	if err != nil {
		return resp, transactionError(err, &resp.RegionError)
	}
	keys := make([][]byte, 0, len(locks))
	for _, pair := range locks {
		keys = append(keys, pair.Key)
	}
	// Commit/Rollback acquire latches and open a fresh reader after discovery.
	if req.CommitVersion == 0 {
		result, err := server.KvBatchRollback(ctx, &kvrpcpb.BatchRollbackRequest{Context: req.Context, StartVersion: req.StartVersion, Keys: keys})
		resp.RegionError, resp.Error = result.RegionError, result.Error
		return resp, err
	}
	result, err := server.KvCommit(ctx, &kvrpcpb.CommitRequest{Context: req.Context, StartVersion: req.StartVersion, CommitVersion: req.CommitVersion, Keys: keys})
	resp.RegionError, resp.Error = result.RegionError, result.Error
	return resp, err
}

// SQL push down commands.
func (server *Server) Coprocessor(_ context.Context, req *coppb.Request) (*coppb.Response, error) {
	resp := new(coppb.Response)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			resp.RegionError = regionErr.RequestErr
			return resp, nil
		}
		return nil, err
	}
	switch req.Tp {
	case kv.ReqTypeDAG:
		return server.copHandler.HandleCopDAGRequest(reader, req), nil
	case kv.ReqTypeAnalyze:
		return server.copHandler.HandleCopAnalyzeRequest(reader, req), nil
	}
	return nil, nil
}
