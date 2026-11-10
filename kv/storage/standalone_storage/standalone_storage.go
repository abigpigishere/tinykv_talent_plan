package standalone_storage

import (
	"fmt"
	"os"

	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/config"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// StandAloneStorage stores a single-node TinyKV instance's data locally.
type StandAloneStorage struct {
	db   *badger.DB
	path string
}

func NewStandAloneStorage(conf *config.Config) *StandAloneStorage {
	return &StandAloneStorage{path: conf.DBPath}
}

func (s *StandAloneStorage) Start() error {
	if s.db != nil {
		return nil
	}
	if err := os.MkdirAll(s.path, 0755); err != nil {
		return err
	}
	opts := badger.DefaultOptions
	opts.Dir = s.path
	opts.ValueDir = s.path
	db, err := badger.Open(opts)
	if err != nil {
		return err
	}
	s.db = db
	return nil
}

func (s *StandAloneStorage) Stop() error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *StandAloneStorage) Reader(_ *kvrpcpb.Context) (storage.StorageReader, error) {
	return &standaloneReader{txn: s.db.NewTransaction(false)}, nil
}

func (s *StandAloneStorage) Write(_ *kvrpcpb.Context, batch []storage.Modify) error {
	return s.db.Update(func(txn *badger.Txn) error {
		for _, modify := range batch {
			var err error
			switch data := modify.Data.(type) {
			case storage.Put:
				err = txn.Set(engine_util.KeyWithCF(data.Cf, data.Key), data.Value)
			case storage.Delete:
				err = txn.Delete(engine_util.KeyWithCF(data.Cf, data.Key))
			default:
				return fmt.Errorf("unsupported storage modification %T", modify.Data)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}
