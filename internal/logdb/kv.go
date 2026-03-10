// Copyright 2017-2021 Lei Ni (nilei81@gmail.com), Bitalostored author and other contributors.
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

package logdb

import (
	"bytes"
	"fmt"
	"time"

	"github.com/zuoyebang/bitaloslog"
	"github.com/zuoyebang/bitalosraft/config"
	"github.com/zuoyebang/bitalosraft/internal/fileutil"
	"github.com/zuoyebang/bitalosraft/internal/utils"
	"github.com/zuoyebang/bitalosraft/internal/vfs"
)

var firstError = utils.FirstError

var plainNoSync = bitaloslog.PlainNoSync

type writeBatch = bitaloslog.Batch

var _ bitaloslog.Logger = (*bitaloslogLogger)(nil)

type bitaloslogLogger struct{}

func (l bitaloslogLogger) Info(args ...interface{}) {
	plog.Infof(fmt.Sprint(args...))
}

func (l bitaloslogLogger) Warn(args ...interface{}) {
	plog.Warningf(fmt.Sprint(args...))
}

func (l bitaloslogLogger) Error(args ...interface{}) {
	plog.Errorf(fmt.Sprint(args...))
}

func (l bitaloslogLogger) Cost(args ...interface{}) func() {
	begin := time.Now()
	return func() {
		plog.Infof(fmt.Sprint(fmt.Sprint(args...), " cost:", utils.FmtDuration(time.Now().Sub(begin))))
	}
}

func (l bitaloslogLogger) Warnf(format string, args ...interface{}) {
	plog.Warningf(format, args...)
}

func (l bitaloslogLogger) Errorf(format string, args ...interface{}) {
	plog.Errorf(format, args...)
}

func (bitaloslogLogger) Infof(format string, args ...interface{}) {
	plog.Infof(format, args...)
}

func (bitaloslogLogger) Fatalf(format string, args ...interface{}) {
	plog.Warningf(format, args...)
}

type KV struct {
	db     *bitaloslog.DB
	opts   *bitaloslog.Options
	config config.LogDBConfig
}

func openBitaloslog(config config.LogDBConfig, dir, name string, fs vfs.IFS) (*KV, error) {
	if config.IsEmpty() {
		panic("invalid LogDBConfig")
	}
	opts := &bitaloslog.Options{
		CompressionType:                       0,
		Logger:                                bitaloslogLogger{},
		LogTag:                                fmt.Sprintf("[bitaloslog %s]", name),
		DisablePlainDB:                        config.KVDisablePlainDB,
		SequentialMemTableSize:                config.KVSequentialMemTableSize,
		SequentialMemTableStopWritesThreshold: config.KVSequentialMemTableStopWritesThreshold,
		SequentialKeyLength:                   int(entryKeySize),
		SuperTableMaxSize:                     config.KVSuperTableMaxSize,
		DecodeSequentialKey:                   getEntryKey,
	}
	if !opts.DisablePlainDB {
		opts.PlainDisableWAL = false
		opts.PlainMemTableSize = config.KVPlainMemTableSize
		opts.PlainMemTableStopWritesThreshold = config.KVPlainMemTableStopWritesThreshold
	}
	kvs := &KV{
		opts:   opts,
		config: config,
	}
	if err := fileutil.MkdirAll(dir, fs); err != nil {
		return nil, err
	}
	pdb, err := bitaloslog.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	kvs.db = pdb
	plog.Infof("open bitaloslog success option:%+v", *opts)
	return kvs, nil
}

func (r *KV) Name() string {
	return "bitaloslog"
}

func (r *KV) Close() error {
	var err error
	err = utils.FirstError(err, r.db.Flush())
	err = utils.FirstError(err, r.db.Close())
	plog.Infof("close bitaloslog finish")
	return err
}

func (r *KV) IterateValue(fk, lk []byte, inc bool, dbType int,
	op func(key []byte, data []byte) (bool, error)) (err error) {
	opts := &bitaloslog.IterOptions{
		DbType: dbType,
	}
	iter := r.db.NewIter(opts)
	defer func() {
		err = firstError(err, iter.Close())
	}()
	for iter.SeekGE(fk); iter.Valid(); iter.Next() {
		key := iter.Key()
		val := iter.Value()
		if inc {
			if bytes.Compare(key, lk) > 0 {
				return nil
			}
		} else {
			if bytes.Compare(key, lk) >= 0 {
				return nil
			}
		}
		cont, err := op(key, val)
		if err != nil {
			return err
		}
		if !cont {
			break
		}
	}
	return nil
}

func (r *KV) getSeqDBRangeIndex(ssIndex, maxIndex uint64) (fi, li uint64) {
	var fk, lk [entryKeySize]byte
	setEntryKey(fk[:], ssIndex)
	setEntryKey(lk[:], maxIndex+1)
	opts := &bitaloslog.IterOptions{
		DbType:     sequentialDB,
		LowerBound: fk[:],
		UpperBound: lk[:],
	}
	iter := r.db.NewIter(opts)
	defer iter.Close()

	if iter.First() {
		fi = getEntryKey(iter.Key())
	}
	if iter.Last() {
		li = getEntryKey(iter.Key())
	}
	return
}

func (r *KV) GetValue(key []byte, dbType int, op func([]byte) error) (err error) {
	val, closer, err := r.db.Get(key, dbType)
	if err != nil {
		return err
	}
	defer func() {
		if closer != nil {
			closer()
		}
	}()
	return op(val)
}

func (r *KV) SetSeqDB(key, value []byte) error {
	return r.db.SetSeqDB(key, value)
}

func (r *KV) SetPlainDB(key, value []byte) error {
	return r.db.SetPlainDB(key, value, plainNoSync)
}

func (r *KV) DeleteSeqDB(key []byte) error {
	return r.db.DeleteSeqDB(key)
}

func (r *KV) DeletePlainDB(key []byte) error {
	return r.db.DeletePlainDB(key, plainNoSync)
}
