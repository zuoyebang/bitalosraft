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
	"io"
	"regexp"
	"strconv"

	"github.com/zuoyebang/bitalosraft/raftio"
	pb "github.com/zuoyebang/bitalosraft/raftpb"
	"github.com/cockroachdb/errors/oserror"
	"github.com/lni/vfs"
)

var (
	bsFilenameRe    = regexp.MustCompile(`^BOOTSTRAP-([0-9]+)-([0-9]+)$`)
	tmpBSFilenameRe = regexp.MustCompile(`^BOOTSTRAP-[0-9]+-[0-9]+.tmp$`)
)

// getBootstrap returns saved bootstrap record. Bootstrap records are saved
// side by side with the tan db itself, so strictly speaking, they are not
// a part of the tan db.
func getBootstrap(fs vfs.FS, dirname string,
	clusterID uint64, nodeID uint64) (rec pb.Bootstrap, err error) {
	filename := makeBootstrapFilename(fs, dirname, clusterID, nodeID, false)
	f, err := fs.Open(filename)
	if err != nil {
		if oserror.IsNotExist(err) {
			return pb.Bootstrap{}, raftio.ErrNoBootstrapInfo
		}
		return pb.Bootstrap{}, err
	}
	defer func() {
		err = firstError(err, f.Close())
	}()
	r := newReader(f, 0)
	rr, err := r.next()
	if err != nil {
		return pb.Bootstrap{}, err
	}
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, rr); err != nil {
		return pb.Bootstrap{}, err
	}
	pb.MustUnmarshal(&rec, buf.Bytes())
	return rec, nil
}

func saveBootstrap(fs vfs.FS,
	dirname string, dataDir vfs.File,
	clusterID uint64, nodeID uint64, rec pb.Bootstrap) (err error) {
	buf := pb.MustMarshal(&rec)
	fn := makeBootstrapFilename(fs, dirname, clusterID, nodeID, true)
	ffn := makeBootstrapFilename(fs, dirname, clusterID, nodeID, false)
	f, err := fs.Create(fn)
	if err != nil {
		return err
	}
	defer func() {
		err = firstError(err, f.Sync())
		err = firstError(err, f.Close())
		if err == nil {
			err = fs.Rename(fn, ffn)
		}
		err = firstError(err, dataDir.Sync())
	}()
	w := newWriter(f)
	defer func() {
		err = firstError(err, w.close())
	}()
	if _, err = w.writeRecord(buf); err != nil {
		return err
	}
	return nil
}

func removeBootstrap(fs vfs.FS, dirname string, dataDir vfs.File,
	clusterID uint64, nodeID uint64) error {
	fn := makeBootstrapFilename(fs, dirname, clusterID, nodeID, false)
	if _, err := fs.Stat(fn); oserror.IsNotExist(err) {
		return nil
	}
	if err := fs.RemoveAll(fn); err != nil {
		return err
	}
	return dataDir.Sync()
}

func makeBootstrapFilename(fs vfs.FS,
	dirname string, clusterID uint64, nodeID uint64, tmp bool) string {
	pattern := "BOOTSTRAP-%d-%d"
	if tmp {
		pattern = "BOOTSTRAP-%d-%d.tmp"
	}
	return fs.PathJoin(dirname, fmt.Sprintf(pattern, clusterID, nodeID))
}

func parseBootstrapFilename(filename string) (uint64, uint64, bool) {
	if parts := bsFilenameRe.FindStringSubmatch(filename); len(parts) == 3 {
		clusterID, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return 0, 0, false
		}
		nodeID, err := strconv.ParseUint(parts[2], 10, 64)
		if err != nil {
			return 0, 0, false
		}
		return clusterID, nodeID, true
	}
	return 0, 0, false
}
