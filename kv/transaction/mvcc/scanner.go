package mvcc

import (
	"bytes"

	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// Scanner merges committed keys and lock-only keys in one snapshot.
// Each user key is returned at most once, at the transaction's read timestamp.
type Scanner struct {
	txn    *MvccTxn
	writes engine_util.DBIterator
	locks  engine_util.DBIterator
}

func NewScanner(startKey []byte, txn *MvccTxn) *Scanner {
	scan := &Scanner{txn: txn, writes: txn.Reader.IterCF(engine_util.CfWrite), locks: txn.Reader.IterCF(engine_util.CfLock)}
	scan.writes.Seek(EncodeKey(startKey, TsMax))
	scan.locks.Seek(startKey)
	return scan
}

func (scan *Scanner) Close() {
	scan.writes.Close()
	scan.locks.Close()
}

// Next skips invisible versions, rollback markers, and deleted keys.
// Lock conflicts are returned with their key so callers can continue scanning.
func (scan *Scanner) Next() ([]byte, []byte, error) {
	for scan.writes.Valid() || scan.locks.Valid() {
		var key []byte
		if scan.writes.Valid() {
			key = DecodeUserKey(scan.writes.Item().Key())
		}
		if scan.locks.Valid() && (key == nil || bytes.Compare(scan.locks.Item().Key(), key) < 0) {
			key = scan.locks.Item().KeyCopy(nil)
		}
		key = append([]byte{}, key...)
		if scan.locks.Valid() && bytes.Equal(scan.locks.Item().Key(), key) {
			scan.locks.Next()
		}
		lock, err := scan.txn.GetLock(key)
		if err != nil {
			return nil, nil, err
		}
		var value []byte
		visible := false
		for scan.writes.Valid() && bytes.Equal(DecodeUserKey(scan.writes.Item().Key()), key) {
			item := scan.writes.Item()
			if !visible && decodeTimestamp(item.Key()) <= scan.txn.StartTS {
				data, err := item.ValueCopy(nil)
				if err != nil {
					return nil, nil, err
				}
				write, err := ParseWrite(data)
				if err != nil {
					return nil, nil, err
				}
				switch write.Kind {
				case WriteKindPut:
					value, err = scan.txn.Reader.GetCF(engine_util.CfDefault, EncodeKey(key, write.StartTS))
					if err != nil {
						return nil, nil, err
					}
					visible = true
				case WriteKindDelete:
					visible = true
				}
			}
			scan.writes.Next()
		}
		var response kvrpcpb.GetResponse
		if lock.IsLockedFor(key, scan.txn.StartTS, &response) {
			return key, nil, &KeyError{KeyError: *response.Error}
		}
		if value != nil {
			return key, value, nil
		}
	}
	return nil, nil, nil
}
