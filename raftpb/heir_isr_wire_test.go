// Copyright 2026 The etcd Authors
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

package raftpb

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// O7: HeirSeq (17) and BeliefSeq (18) unset must leave the wire bytes
// exactly as they were before the fields existed.
func TestMessage_HeirISRFieldsUnsetWireIdentical(t *testing.T) {
	m := &Message{
		Type: MsgAppResp.Enum(), To: proto.Uint64(1), From: proto.Uint64(2), Term: proto.Uint64(5),
		Index: proto.Uint64(10), Stability: proto.Uint32(200), Heir: proto.Uint64(3),
	}
	if m.HeirSeq != nil || m.BeliefSeq != nil || m.GetHeirSeq() != 0 || m.GetBeliefSeq() != 0 {
		t.Fatal("default message has HeirSeq/BeliefSeq set")
	}
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	for rest := data; len(rest) > 0; {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		rest = rest[n:]
		if num == 17 || num == 18 {
			t.Fatalf("wire tag for field %d emitted while unset", num)
		}
		fn := protowire.ConsumeFieldValue(num, typ, rest)
		if fn < 0 {
			t.Fatal(protowire.ParseError(fn))
		}
		rest = rest[fn:]
	}

	// Set explicitly to a non-nil value: round-trips and adds bytes.
	m.HeirSeq, m.BeliefSeq = proto.Uint64(4), proto.Uint64(5)
	data2, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var got Message
	if err := proto.Unmarshal(data2, &got); err != nil {
		t.Fatal(err)
	}
	if got.GetHeirSeq() != 4 || got.GetBeliefSeq() != 5 || len(data2) != len(data)+6 {
		t.Fatalf("round trip: HeirSeq=%d BeliefSeq=%d len %d vs %d", got.GetHeirSeq(), got.GetBeliefSeq(), len(data2), len(data))
	}
}
