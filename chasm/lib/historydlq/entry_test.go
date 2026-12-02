package historydlq

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestEntryToStoredMessageMissingTask(t *testing.T) {
	t.Parallel()
	entry := &historydlqpb.Entry{State: &historydlqpb.EntryState{}}
	_, err := entryToStoredMessage(entry, MessageRef{})
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
}

func TestEntryRoundTrip(t *testing.T) {
	t.Parallel()
	for _, encoding := range []enumspb.EncodingType{enumspb.ENCODING_TYPE_PROTO3, enumspb.ENCODING_TYPE_JSON} {
		t.Run(encoding.String(), func(t *testing.T) {
			t.Parallel()
			req := testEnqueueRequest()
			req.Task.Blob.EncodingType = encoding
			entry, err := newEntry(req, firstMessageID)
			require.NoError(t, err)
			require.Equal(t, firstMessageID, entry.GetState().GetMessageId())
			ref := MessageRef{BusinessID: "segment-business", RunID: "segment-run", Queue: req.Queue, MessageID: firstMessageID, EntryKey: MessageIDToEntryKey(firstMessageID)}
			stored, err := entryToStoredMessage(entry, ref)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, req.Task, stored.Task)
			stored.Task.Blob.Data[0] = 'y'
			req.Task.Blob.Data[0] = 'x'
			again, err := entryToStoredMessage(entry, ref)
			require.NoError(t, err)
			require.Equal(t, []byte("task payload"), again.Task.Blob.Data)
			again.Task = nil
			require.Equal(t, StoredMessage{Ref: ref}, again)
		})
	}
}

func TestNewEntryRejectsInvalidInput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		change    func(*EnqueueRequest)
		messageID int64
	}{
		{"missing shard", func(r *EnqueueRequest) { r.Task.ShardId = 0 }, firstMessageID},
		{"empty payload", func(r *EnqueueRequest) { r.Task.Blob.Data = nil }, firstMessageID},
		{"unsupported encoding", func(r *EnqueueRequest) { r.Task.Blob.EncodingType = enumspb.ENCODING_TYPE_UNSPECIFIED }, firstMessageID},
		{"message ID below first", func(*EnqueueRequest) {}, firstMessageID - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := testEnqueueRequest()
			tc.change(&req)
			entry, err := newEntry(req, tc.messageID)
			require.Error(t, err)
			require.Nil(t, entry)
		})
	}
}
