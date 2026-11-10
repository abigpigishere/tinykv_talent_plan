package standalone_storage

import (
	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
)

// standaloneReader owns one read-only transaction, shared by all its reads.
type standaloneReader struct {
	txn *badger.Txn
}

func (r *standaloneReader) GetCF(cf string, key []byte) ([]byte, error) {
	value, err := engine_util.GetCFFromTxn(r.txn, cf, key)
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	// A stored empty value must remain distinct from a missing key.
	if err == nil && value == nil {
		value = []byte{}
	}
	return value, err
}

func (r *standaloneReader) IterCF(cf string) engine_util.DBIterator {
	return engine_util.NewCFIterator(cf, r.txn)
}

func (r *standaloneReader) Close() {
	r.txn.Discard()
}
