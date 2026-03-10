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
	"fmt"
	"sync/atomic"

	"github.com/zuoyebang/bitaloslog"
	"github.com/zuoyebang/bitalosraft/internal/settings"
	"github.com/zuoyebang/bitalosraft/raftio"
	pb "github.com/zuoyebang/bitalosraft/raftpb"
)

var (
	batchSize = settings.Hard.LogDBEntryBatchSize
)

const (
	plainDB      = bitaloslog.DBTypePlainDB
	sequentialDB = bitaloslog.DBTypeSequentialDB
)

// db is the struct used to manage log DB.
type db struct {
	name          string
	dirname       string
	closed        bool
	kvs           *KV
	meta          *metadata
	buf           []byte
	maxBufSize    int
	snapshotIndex atomic.Uint64
}

func (d *db) id() string {
	return fmt.Sprintf("[LOGDB %s]", d.name)
}

func (d *db) close() error {
	if d.closed {
		return nil
	}
	var err error
	err = firstError(err, d.kvs.Close())
	err = firstError(err, d.meta.close())
	d.closed = true
	return err
}

func (d *db) getValueBuffer(sz int) []byte {
	if sz <= cap(d.buf) {
		return d.buf
	}
	val := make([]byte, sz)
	if sz < d.maxBufSize {
		d.buf = val
	}
	return val
}

func (d *db) getPlainWriteBatch() *writeBatch {
	return d.kvs.db.NewBatch()
}

func (d *db) readRaftState(ssIndex uint64) (raftio.RaftState, error) {
	state := d.meta.getPbState()
	if pb.IsEmptyState(state) {
		return raftio.RaftState{}, raftio.ErrNoSavedLog
	}

	maxIndex := d.meta.getMaxIndex()
	plog.Infof("readRaftState ssIndex:%d maxIndex:%d", ssIndex, maxIndex)
	if ssIndex == maxIndex {
		return raftio.RaftState{
			State:      state,
			FirstIndex: ssIndex,
			EntryCount: 0,
		}, nil
	}

	var length uint64
	firstIndex, lastIndex := d.kvs.getSeqDBRangeIndex(ssIndex, maxIndex)
	plog.Infof("readRaftState from db firstIndex:%d lastIndex:%d", firstIndex, lastIndex)
	if firstIndex == 0 || lastIndex == 0 {
		firstIndex = ssIndex
		length = 0
	} else {
		if maxIndex > lastIndex {
			d.meta.setMaxIndex(lastIndex)
			plog.Panicf("readRaftState miss entrylog force set maxIndex to %d", lastIndex)
		}
		if state.Commit > lastIndex {
			state.Commit = lastIndex
			d.meta.setPbState(state)
			plog.Panicf("readRaftState miss entrylog force set state.Commit to %d", lastIndex)
		}

		length = lastIndex - firstIndex + 1
	}

	rs := raftio.RaftState{
		State:      state,
		FirstIndex: firstIndex,
		EntryCount: length,
	}
	return rs, nil
}

func (d *db) saveRaftState(ud pb.Update) error {
	if !pb.IsEmptyState(ud.State) {
		d.meta.setPbState(ud.State)
	}

	maxIndex := uint64(0)
	if saved, err := d.saveSnapshot(ud); err != nil {
		return nil
	} else if saved {
		if len(ud.EntriesToSave) > 0 {
			lastIndex := ud.EntriesToSave[len(ud.EntriesToSave)-1].Index
			if ud.Snapshot.Index > lastIndex {
				plog.Panicf("max index not handled, %d, %d", ud.Snapshot.Index, lastIndex)
			}
		}
		maxIndex = ud.Snapshot.Index
	}

	var key [entryKeySize]byte
	if len(ud.EntriesToSave) > 0 {
		for _, ent := range ud.EntriesToSave {
			data := d.getValueBuffer(ent.SizeUpperLimit())
			data = pb.MustMarshalTo(&ent, data)
			setEntryKey(key[:], ent.Index)
			if err := d.kvs.SetSeqDB(key[:], data); err != nil {
				return err
			}
			if ent.Index > maxIndex {
				maxIndex = ent.Index
			}
		}
	}

	if maxIndex > 0 {
		d.meta.setMaxIndex(maxIndex)
	}
	return nil
}

func (d *db) saveSnapshot(ud pb.Update) (bool, error) {
	if pb.IsEmptySnapshot(ud.Snapshot) {
		return false, nil
	}

	si := d.snapshotIndex.Load()
	if ud.Snapshot.Index <= si {
		return false, nil
	}

	d.snapshotIndex.Store(ud.Snapshot.Index)
	d.meta.setSnapshot(&ud.Snapshot)

	return true, nil
}

func (d *db) getSnapshot() (pb.Snapshot, error) {
	ss := d.meta.getSnapshot()
	return *ss, nil
}

func (d *db) removeEntriesTo(index uint64) error {
	var key [entryKeySize]byte
	setEntryKey(key[:], index)
	d.kvs.db.CompactSequentialDB(key[:])
	return nil
}

func (d *db) iterateEntries(ents []pb.Entry, size, low, high, maxSize uint64) ([]pb.Entry, uint64, error) {
	var fk, lk [entryKeySize]byte
	setEntryKey(fk[:], low)
	maxIndex := d.meta.getMaxIndex()
	if low+1 == high && low <= maxIndex {
		var e pb.Entry
		if err := d.kvs.GetValue(fk[:], sequentialDB, func(data []byte) error {
			pb.MustUnmarshal(&e, data)
			return nil
		}); err != nil {
			return nil, 0, err
		}

		ents = append(ents, e)
		size += uint64(e.SizeUpperLimit())
		return ents, size, nil
	}
	if high > maxIndex+1 {
		high = maxIndex + 1
	}

	setEntryKey(lk[:], high)
	expectedIndex := low
	op := func(key []byte, data []byte) (bool, error) {
		var e pb.Entry
		pb.MustUnmarshal(&e, data)
		if e.Index != expectedIndex {
			return false, nil
		}
		size += uint64(e.SizeUpperLimit())
		ents = append(ents, e)
		expectedIndex++
		if size > maxSize {
			return false, nil
		}
		return true, nil
	}
	err := d.kvs.IterateValue(fk[:], lk[:], false, sequentialDB, op)
	return ents, size, err
}
