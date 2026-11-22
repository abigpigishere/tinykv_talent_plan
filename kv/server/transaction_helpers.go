package server

import (
	"errors"

	"github.com/pingcap-incubator/tinykv/kv/storage/raft_storage"
	"github.com/pingcap-incubator/tinykv/kv/transaction/mvcc"
	"github.com/pingcap-incubator/tinykv/proto/pkg/errorpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// transactionError keeps Region errors available for client routing and retries.
func transactionError(err error, region **errorpb.Error) error {
	var regionErr *raft_storage.RegionError
	if errors.As(err, &regionErr) {
		*region = regionErr.RequestErr
		return nil
	}
	return err
}

func uniqueKeys(keys [][]byte) [][]byte {
	seen := make(map[string]struct{}, len(keys))
	result := make([][]byte, 0, len(keys))
	for _, key := range keys {
		if _, ok := seen[string(key)]; !ok {
			seen[string(key)] = struct{}{}
			result = append(result, key)
		}
	}
	return result
}

func (server *Server) writeTransaction(ctx *kvrpcpb.Context, txn *mvcc.MvccTxn, keys [][]byte) error {
	server.Latches.Validate(txn, keys)
	if len(txn.Writes()) == 0 {
		return nil
	}
	return server.storage.Write(ctx, txn.Writes())
}

func commitTransaction(txn *mvcc.MvccTxn, keys [][]byte, commitTS uint64) (*kvrpcpb.KeyError, error) {
	if len(keys) > 0 && commitTS <= txn.StartTS {
		return &kvrpcpb.KeyError{Abort: "commit timestamp must exceed the start timestamp"}, nil
	}
	for _, key := range keys {
		write, _, err := txn.CurrentWrite(key)
		if err != nil {
			return nil, err
		}
		if write != nil {
			if write.Kind == mvcc.WriteKindRollback {
				return &kvrpcpb.KeyError{Retryable: "transaction has already been rolled back"}, nil
			}
			continue
		}
		lock, err := txn.GetLock(key)
		if err != nil {
			return nil, err
		}
		// A missing prewrite is an idempotent no-op in the course API.
		if lock == nil {
			continue
		}
		if lock.Ts != txn.StartTS {
			return &kvrpcpb.KeyError{Retryable: "lock belongs to another transaction"}, nil
		}
		txn.PutWrite(key, commitTS, &mvcc.Write{StartTS: txn.StartTS, Kind: lock.Kind})
		txn.DeleteLock(key)
	}
	return nil, nil
}

func rollbackTransaction(txn *mvcc.MvccTxn, keys [][]byte) (*kvrpcpb.KeyError, error) {
	for _, key := range keys {
		write, _, err := txn.CurrentWrite(key)
		if err != nil {
			return nil, err
		}
		if write != nil {
			if write.Kind != mvcc.WriteKindRollback {
				return &kvrpcpb.KeyError{Abort: "transaction has already been committed"}, nil
			}
			continue
		}
		lock, err := txn.GetLock(key)
		if err != nil {
			return nil, err
		}
		if lock != nil && lock.Ts == txn.StartTS {
			txn.DeleteLock(key)
		}
		txn.DeleteValue(key)
		txn.PutWrite(key, txn.StartTS, &mvcc.Write{StartTS: txn.StartTS, Kind: mvcc.WriteKindRollback})
	}
	return nil, nil
}
