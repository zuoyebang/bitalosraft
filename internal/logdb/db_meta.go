// Copyright 2021 The Bitalosdb author(hustxrb@163.com) and other contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logdb

import (
	"bufio"
	"encoding/binary"
	"sync"

	"github.com/zuoyebang/bitalosraft/internal/mmap"
	"github.com/zuoyebang/bitalosraft/internal/utils"
	pb "github.com/zuoyebang/bitalosraft/raftpb"
	"github.com/lni/vfs"
)

const (
	metaHeaderOffset = 0
	metaHeaderLen    = 16
	metaFieldOffset  = 16
	metaFieldLen     = 4096
	metaMagicLen     = 8
	metaFooterLen    = metaMagicLen
	metaMagic        = "\xf7\xcf\xf4\x85\xb7\x41\xe2\x88"
	metaLen          = metaHeaderLen + metaFieldLen + metaMagicLen
	footerOffset     = metaLen - metaFooterLen

	fieldOffsetMaxIndex = metaFieldOffset
	fieldOffsetPbState  = fieldOffsetMaxIndex + 8
	fieldOffsetSnapshot = fieldOffsetPbState + 24
)

const (
	metaVersion1 uint16 = 1
)

type metadata struct {
	header  *metaHeader
	file    *mmap.MMap
	fs      vfs.FS
	dirname string

	mu struct {
		sync.RWMutex
		maxIndex uint64
		st       pb.State
		ss       *pb.Snapshot
	}
}

type metaHeader struct {
	version uint16
}

func openMetadata(dirname string, fs vfs.FS) (*metadata, error) {
	m := &metadata{
		fs:      fs,
		dirname: dirname,
	}

	path := fs.PathJoin(m.dirname, "MANIFEST")
	if utils.IsNotExist(path) {
		if err := m.create(path); err != nil {
			return nil, err
		}
	}

	file, err := mmap.Open(path, 0)
	if err != nil {
		return nil, err
	}

	m.file = file
	m.init()

	plog.Infof("openMetadata success maxIndex=%d pbState:%+v", m.mu.maxIndex, m.mu.st)

	return m, nil
}

func (m *metadata) create(filename string) (err error) {
	var metaFile vfs.File
	var meta *bufio.Writer

	metaFile, err = m.fs.Create(filename)
	if err != nil {
		return err
	}

	defer func() {
		if err != nil {
			err = m.fs.Remove(filename)
		}
		if metaFile != nil {
			err = metaFile.Close()
		}
	}()

	var buf [metaLen]byte
	for i := range buf {
		buf[i] = 0
	}
	meta = bufio.NewWriterSize(metaFile, metaLen)
	binary.LittleEndian.PutUint16(buf[metaHeaderOffset:metaHeaderOffset+2], metaVersion1)
	copy(buf[footerOffset:footerOffset+metaFooterLen], metaMagic)
	if _, err = meta.Write(buf[:]); err != nil {
		return err
	}
	if err = meta.Flush(); err != nil {
		return err
	}
	if err = metaFile.Sync(); err != nil {
		return err
	}
	return nil
}

func (m *metadata) init() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.header = &metaHeader{
		version: m.file.ReadUInt16At(metaHeaderOffset),
	}

	m.mu.maxIndex = m.file.ReadUInt64At(fieldOffsetMaxIndex)

	ps := m.file.ReadAt(fieldOffsetPbState, 24)
	m.mu.st = pb.State{
		Term:   binary.LittleEndian.Uint64(ps[0:8]),
		Vote:   binary.LittleEndian.Uint64(ps[8:16]),
		Commit: binary.LittleEndian.Uint64(ps[16:24]),
	}

	ssLenBuf := m.file.ReadAt(fieldOffsetSnapshot, 4)
	ssLen := binary.LittleEndian.Uint32(ssLenBuf[0:4])
	m.mu.ss = &pb.Snapshot{}
	if ssLen > 0 {
		ss := m.file.ReadAt(fieldOffsetSnapshot+4, int(ssLen))
		pb.MustUnmarshal(m.mu.ss, ss)
	}
}

func (m *metadata) close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.file.Close()
}

func (m *metadata) setMaxIndex(index uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.mu.maxIndex = index
	m.file.WriteUInt64At(index, fieldOffsetMaxIndex)
}

func (m *metadata) getMaxIndex() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.mu.maxIndex
}

func (m *metadata) setPbState(st pb.State) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], st.Term)
	binary.LittleEndian.PutUint64(buf[8:16], st.Vote)
	binary.LittleEndian.PutUint64(buf[16:24], st.Commit)
	m.file.WriteAt(buf[:], fieldOffsetPbState)
	m.mu.st = st
}

func (m *metadata) getPbState() pb.State {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.mu.st
}

func (m *metadata) setSnapshot(ss *pb.Snapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var buf [4]byte
	data := pb.MustMarshal(ss)
	dataLen := len(data)
	binary.LittleEndian.PutUint32(buf[:], uint32(dataLen))
	m.file.WriteAt(buf[:], fieldOffsetSnapshot)
	m.file.WriteAt(data, fieldOffsetSnapshot+4)
	m.mu.ss = ss
}

func (m *metadata) getSnapshot() *pb.Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.mu.ss
}
