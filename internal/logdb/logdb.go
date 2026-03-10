// Copyright 2017-2021 Lei Ni (nilei81@gmail.com), Bitalostored author and other contributorl.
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
	"io"
	"sync"

	"github.com/zuoyebang/bitalosraft/config"
	"github.com/zuoyebang/bitalosraft/internal/fileutil"
	"github.com/zuoyebang/bitalosraft/raftio"
	pb "github.com/zuoyebang/bitalosraft/raftpb"
	"github.com/cockroachdb/errors/oserror"
	"github.com/lni/vfs"
)

const (
	bootstrapDirname = "bootstrap"
)

// DefaultFactory is the default factory for creating LogDB instance.
type DefaultFactory struct {
}

// NewDefaultFactory creates a new DefaultFactory instance.
func NewDefaultFactory() *DefaultFactory {
	return &DefaultFactory{}
}

// Create creates the LogDB instance.
func (f *DefaultFactory) Create(cfg config.NodeHostConfig, cb config.LogDBCallback,
	dirs []string, lldirs []string) (raftio.ILogDB, error) {
	return NewLogDB(cfg, dirs[0])
}

// Name returns the name of the default LogDB instance.
func (f *DefaultFactory) Name() string {
	return "bitalosdb"
}

type nodeInfo struct {
	clusterID uint64
	nodeID    uint64
}

type LogDB struct {
	fileLock  io.Closer
	mu        sync.Mutex
	dbs       map[nodeInfo]*db
	config    config.LogDBConfig
	fs        vfs.FS
	dirname   string
	dir       vfs.File
	bsDirname string
	bsDir     vfs.File
}

var _ raftio.ILogDB = (*LogDB)(nil)

func NewLogDB(config config.NodeHostConfig, dir string) (*LogDB, error) {
	ldb := &LogDB{
		config:  config.Expert.LogDB,
		dbs:     make(map[nodeInfo]*db),
		fs:      config.Expert.FS,
		dirname: dir,
	}

	var err error
	if err = fileutil.MkdirAll(ldb.dirname, ldb.fs); err != nil {
		return nil, err
	}
	ldb.bsDirname = ldb.fs.PathJoin(ldb.dirname, bootstrapDirname)
	if err = fileutil.MkdirAll(ldb.bsDirname, ldb.fs); err != nil {
		return nil, err
	}
	if err = ldb.cleanupBootstrapDir(); err != nil {
		return nil, err
	}
	ldb.dir, err = ldb.fs.Open(ldb.dirname)
	if err != nil {
		return nil, err
	}
	ldb.bsDir, err = ldb.fs.Open(ldb.bsDirname)
	if err != nil {
		return nil, err
	}

	lockFilename := ldb.fs.PathJoin(ldb.dirname, "LOCK")
	fileLock, err := ldb.fs.Lock(lockFilename)
	if err != nil {
		return nil, err
	}
	ldb.fileLock = fileLock

	return ldb, nil
}

func (l *LogDB) cleanupBootstrapDir() error {
	ls, err := l.fs.List(l.bsDirname)
	if err != nil {
		return err
	}
	for _, filename := range ls {
		if tmpBSFilenameRe.MatchString(filename) {
			if err := l.fs.Remove(l.fs.PathJoin(l.bsDirname, filename)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *LogDB) getDB(clusterID uint64, nodeID uint64) (*db, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	ni := nodeInfo{clusterID: clusterID, nodeID: nodeID}
	ldb, ok := l.dbs[ni]
	if ok {
		return ldb, nil
	}

	name := fmt.Sprintf("node-%d-%d", clusterID, nodeID)
	dirname := l.fs.PathJoin(l.dirname, name)
	if _, err := l.fs.Stat(dirname); oserror.IsNotExist(err) {
		if err = fileutil.MkdirAll(dirname, l.fs); err != nil {
			return nil, err
		}
	}

	l.config.KVDisablePlainDB = true
	kvs, err := openBitaloslog(l.config, dirname, name, l.fs)
	if err != nil {
		return nil, err
	}

	meta, err := openMetadata(dirname, l.fs)
	if err != nil {
		return nil, err
	}

	ldb = &db{
		name:       name,
		dirname:    dirname,
		kvs:        kvs,
		meta:       meta,
		maxBufSize: int(l.config.MaxSaveBufferSize),
		buf:        make([]byte, l.config.SaveBufferSize),
	}
	ldb.snapshotIndex.Store(0)

	ni = nodeInfo{clusterID: clusterID, nodeID: nodeID}
	l.dbs[ni] = ldb
	plog.Infof("%s open db finish", ldb.id())
	return ldb, nil
}

// Name returns the type name of the instance.
func (l *LogDB) Name() string {
	return "bitaloslog"
}

func (l *LogDB) Dirname(clusterID, nodeID uint64) string {
	ldb, err := l.getDB(clusterID, nodeID)
	if err != nil {
		return ""
	}
	return ldb.dirname
}

// BinaryFormat is the binary format supported by the sharded DB.
func (l *LogDB) BinaryFormat() uint32 {
	return raftio.PlainLogDBBinVersion
}

// SaveRaftState saves the raft state and logs found in the raft.Update list
// to the log db.
func (l *LogDB) SaveRaftState(updates []pb.Update, shardID uint64) error {
	if len(updates) == 0 {
		return nil
	}

	for _, ud := range updates {
		ldb, err := l.getDB(ud.ClusterID, ud.NodeID)
		if err != nil {
			return err
		}

		if err = ldb.saveRaftState(ud); err != nil {
			return nil
		}
	}

	return nil
}

// ReadRaftState returns the persistent state of the specified raft node.
func (l *LogDB) ReadRaftState(clusterID, nodeID, snapshotIndex uint64) (raftio.RaftState, error) {
	ldb, err := l.getDB(clusterID, nodeID)
	if err != nil {
		return raftio.RaftState{}, err
	}
	return ldb.readRaftState(snapshotIndex)
}

// SaveSnapshots saves all snapshot metadata found in the raft.Update list.
func (l *LogDB) SaveSnapshots(updates []pb.Update) error {
	if len(updates) == 0 {
		return nil
	}

	for _, ud := range updates {
		if pb.IsEmptySnapshot(ud.Snapshot) {
			continue
		}

		ldb, err := l.getDB(ud.ClusterID, ud.NodeID)
		if err != nil {
			return err
		}

		if _, err = ldb.saveSnapshot(ud); err != nil {
			return nil
		}
	}

	return nil
}

// GetSnapshot returns the most recent snapshot associated with the specified cluster.
func (l *LogDB) GetSnapshot(clusterID uint64, nodeID uint64) (pb.Snapshot, error) {
	ldb, err := l.getDB(clusterID, nodeID)
	if err != nil {
		return pb.Snapshot{}, err
	}
	return ldb.getSnapshot()
}

// SaveBootstrapInfo saves the specified bootstrap info to the log DB.
func (l *LogDB) SaveBootstrapInfo(clusterID uint64, nodeID uint64, bootstrap pb.Bootstrap) error {
	return saveBootstrap(l.fs, l.bsDirname, l.dir, clusterID, nodeID, bootstrap)
}

// GetBootstrapInfo returns saved bootstrap info from log DB. It returns
// ErrNoBootstrapInfo when there is no previously saved bootstrap info for
// the specified node.
func (l *LogDB) GetBootstrapInfo(clusterID uint64, nodeID uint64) (pb.Bootstrap, error) {
	return getBootstrap(l.fs, l.bsDirname, clusterID, nodeID)
}

func (l *LogDB) StartBootstrapInfo(clusterID uint64, nodeID uint64) error {
	_, err := l.getDB(clusterID, nodeID)
	return err
}

// ListNodeInfo lists all available NodeInfo found in the log db.
func (l *LogDB) ListNodeInfo() ([]raftio.NodeInfo, error) {
	files, err := l.fs.List(l.bsDirname)
	if err != nil {
		return nil, err
	}
	result := make([]raftio.NodeInfo, 0)
	for _, file := range files {
		clusterID, nodeID, ok := parseBootstrapFilename(file)
		if ok {
			result = append(result, raftio.NodeInfo{ClusterID: clusterID, NodeID: nodeID})
		}
	}
	return result, nil
}

// IterateEntries returns a list of saved entries starting with index low up to
// index high with a max size of maxSize.
func (l *LogDB) IterateEntries(ents []pb.Entry,
	size uint64, clusterID uint64, nodeID uint64, low uint64, high uint64,
	maxSize uint64) ([]pb.Entry, uint64, error) {
	ldb, err := l.getDB(clusterID, nodeID)
	if err != nil {
		return nil, 0, err
	}
	return ldb.iterateEntries(ents, size, low, high, maxSize)
}

// RemoveEntriesTo removes entries associated with the specified raft node up
// to the specified index.
func (l *LogDB) RemoveEntriesTo(clusterID uint64,
	nodeID uint64, index uint64) error {
	ldb, err := l.getDB(clusterID, nodeID)
	if err != nil {
		return err
	}
	return ldb.removeEntriesTo(index)
}

// CompactEntriesTo reclaims underlying storage space used for storing
// entries up to the specified index.
func (l *LogDB) CompactEntriesTo(clusterID, nodeID, index uint64) (<-chan struct{}, error) {
	ch := make(chan struct{}, 1)
	ch <- struct{}{}
	return ch, nil
}

// RemoveNodeData deletes all node data that belongs to the specified node.
func (l *LogDB) RemoveNodeData(clusterID uint64, nodeID uint64) error {
	ldb, err := l.getDB(clusterID, nodeID)
	if err != nil {
		return err
	}

	dirname := ldb.dirname
	id := ldb.id()
	if err = ldb.close(); err != nil {
		return err
	}
	if err = l.fs.RemoveAll(dirname); err != nil {
		return err
	}
	if err = removeBootstrap(l.fs, l.bsDirname, l.bsDir, clusterID, nodeID); err != nil {
		return err
	}

	plog.Infof("%s removed node data success dirname:%s", id, dirname)
	return nil
}

// ImportSnapshot imports the snapshot record and other metadata records to the
// system.
//func (l *LogDB) ImportSnapshot(ss pb.Snapshot, nodeID uint64) error {
//	p := l.partitioner.GetPartitionID(sl.ClusterId)
//	return errorl.WithStack(l.shards[p].importSnapshot(ss, nodeID))
//}

// Close closes the ShardedDB instance.
func (l *LogDB) Close() (err error) {
	for _, d := range l.dbs {
		err = firstError(err, d.close())
	}
	err = firstError(err, l.bsDir.Close())
	err = firstError(err, l.dir.Close())
	return firstError(err, l.fileLock.Close())
}
