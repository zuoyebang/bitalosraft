// Copyright 2017-2019 Lei Ni (nilei81@gmail.com), Bitalostored author and other contributors.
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

import "encoding/binary"

const (
	entryKeySize    uint64 = 8
	snapshotKeySize uint64 = 10
)

var (
	snapshotKeyHeader = [2]byte{0x4, 0x4}
)

func setEntryKey(key []byte, index uint64) {
	binary.BigEndian.PutUint64(key[0:entryKeySize], index)
}

func getEntryKey(key []byte) uint64 {
	if len(key) != int(entryKeySize) {
		return 0
	}
	return binary.BigEndian.Uint64(key)
}

func setSnapshotKey(key []byte, index uint64) {
	key[0] = snapshotKeyHeader[0]
	key[1] = snapshotKeyHeader[1]
	binary.BigEndian.PutUint64(key[2:], index)
}
