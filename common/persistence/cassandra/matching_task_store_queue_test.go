package cassandra

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	p "go.temporal.io/server/common/persistence"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestStickyTaskQueueMetadataTTLQueries(t *testing.T) {
	t.Parallel()
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion1), "USING TTL ?")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion1), "(namespace_id, task_queue_name, task_queue_type, type, task_id)")
	require.NotContains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion1), "tasks_v2")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart2, matchingTaskVersion1), "USING TTL ?")
	require.NotContains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart2, matchingTaskVersion1), "pass = 0")
	require.Contains(t, switchTasksTable(templateInsertTaskQueueQueryWithTTL, matchingTaskVersion1), "USING TTL ?")
	require.NotContains(t, switchTasksTable(templateInsertTaskQueueQueryWithTTL, matchingTaskVersion1), "tasks_v2")
	require.Contains(t, switchTasksTable(templateCheckRangeIDQueryWithTTL, matchingTaskVersion1), "USING TTL ?")
	require.NotContains(t, switchTasksTable(templateCheckRangeIDQueryWithTTL, matchingTaskVersion1), "pass = 0")

	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion2), "tasks_v2")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion2), "pass, task_id")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart2, matchingTaskVersion2), "AND pass = 0")
	require.Contains(t, switchTasksTable(templateInsertTaskQueueQueryWithTTL, matchingTaskVersion2), "tasks_v2")
	require.Contains(t, switchTasksTable(templateCheckRangeIDQueryWithTTL, matchingTaskVersion2), "AND pass = 0")
}

func TestCreateTaskQueueQuery(t *testing.T) {
	t.Parallel()
	info := &commonpb.DataBlob{Data: []byte("metadata"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	for _, tc := range []struct {
		name    string
		version matchingTaskVersion
		kind    enumspb.TaskQueueKind
		wantTTL bool
	}{
		{name: "v1 normal", version: matchingTaskVersion1, kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		{name: "v1 sticky", version: matchingTaskVersion1, kind: enumspb.TASK_QUEUE_KIND_STICKY, wantTTL: true},
		{name: "v2 normal", version: matchingTaskVersion2, kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		{name: "v2 sticky", version: matchingTaskVersion2, kind: enumspb.TASK_QUEUE_KIND_STICKY, wantTTL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := &taskQueueStore{version: tc.version}
			query, args := store.createTaskQueueQuery(&p.InternalCreateTaskQueueRequest{
				RangeID:       7,
				TaskQueueInfo: info,
				TaskQueueKind: tc.kind,
				ExpiryTime:    timestamppb.New(time.Now().Add(time.Hour)),
			})
			require.Equal(t, tc.wantTTL, strings.Contains(query, "USING TTL ?"))
			require.Equal(t, tc.wantTTL, len(args) == 9)
			if tc.wantTTL {
				require.GreaterOrEqual(t, args[len(args)-1], int64(1))
			}
		})
	}
}

func TestCreateTasksMetadataQuery(t *testing.T) {
	t.Parallel()
	now := time.Now()
	info := &commonpb.DataBlob{Data: []byte("metadata"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	for _, tc := range []struct {
		name           string
		version        matchingTaskVersion
		kind           enumspb.TaskQueueKind
		updateMetadata bool
		expiry         *timestamppb.Timestamp
		wantTTL        bool
	}{
		{name: "v1 normal metadata", version: matchingTaskVersion1, kind: enumspb.TASK_QUEUE_KIND_NORMAL, updateMetadata: true},
		{name: "v1 normal fence", version: matchingTaskVersion1, kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		{name: "v1 sticky metadata", version: matchingTaskVersion1, kind: enumspb.TASK_QUEUE_KIND_STICKY, updateMetadata: true, expiry: timestamppb.New(now.Add(time.Hour)), wantTTL: true},
		{name: "v1 sticky fence", version: matchingTaskVersion1, kind: enumspb.TASK_QUEUE_KIND_STICKY, expiry: timestamppb.New(now.Add(time.Hour)), wantTTL: true},
		{name: "v2 normal metadata", version: matchingTaskVersion2, kind: enumspb.TASK_QUEUE_KIND_NORMAL, updateMetadata: true},
		{name: "v2 normal fence", version: matchingTaskVersion2, kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		{name: "v2 sticky metadata", version: matchingTaskVersion2, kind: enumspb.TASK_QUEUE_KIND_STICKY, updateMetadata: true, expiry: timestamppb.New(now.Add(time.Hour)), wantTTL: true},
		{name: "v2 sticky fence", version: matchingTaskVersion2, kind: enumspb.TASK_QUEUE_KIND_STICKY, expiry: timestamppb.New(now.Add(time.Hour)), wantTTL: true},
		{name: "v2 sticky expired metadata", version: matchingTaskVersion2, kind: enumspb.TASK_QUEUE_KIND_STICKY, updateMetadata: true, expiry: timestamppb.New(now.Add(-time.Minute)), wantTTL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := &taskQueueStore{version: tc.version}
			query, args := store.createTasksMetadataQuery(&p.InternalCreateTasksRequest{
				RangeID:        7,
				TaskQueueInfo:  info,
				UpdateMetadata: tc.updateMetadata,
				TaskQueueKind:  tc.kind,
				ExpiryTime:     tc.expiry,
			}, "namespace-id", "task-queue", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
			if tc.wantTTL {
				require.Contains(t, query, "USING TTL ?")
				require.GreaterOrEqual(t, args[0], int64(1))
				require.LessOrEqual(t, args[0], int64(3600))
			} else {
				require.NotContains(t, query, "USING TTL ?")
				require.NotContains(t, args, int64(1))
			}
			require.Equal(t, tc.version == matchingTaskVersion2, strings.Contains(query, "tasks_v2"))
			require.Equal(t, tc.updateMetadata, strings.Contains(query, "task_queue_encoding"))
		})
	}
}

/*
TestStickyTaskQueueMetadataTTL tests how metadata expiry becomes a Cassandra TTL:
1. Verify omitted expiry produces no TTL and a future expiry preserves its remaining seconds.
2. Verify fractional seconds round up and oversized TTL values are capped.
*/
func TestStickyTaskQueueMetadataTTL(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	for _, tc := range []struct {
		name   string
		expiry *timestamppb.Timestamp
		ttl    int64
	}{
		{name: "no expiry has no ttl"},
		{name: "zero timestamp has no ttl", expiry: timestamppb.New(time.Time{}), ttl: 0},
		{name: "ordinary sticky keeps ttl", expiry: timestamppb.New(now.Add(time.Hour)), ttl: 3600},
		{name: "expired ttl is minimum", expiry: timestamppb.New(now.Add(-time.Minute)), ttl: 1},
		{name: "fractional ttl rounds up", expiry: timestamppb.New(now.Add(time.Second + time.Millisecond)), ttl: 2},
		{name: "ttl is capped", expiry: timestamppb.New(now.Add(time.Duration(maxCassandraTTL+3600) * time.Second)), ttl: maxCassandraTTL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.ttl, stickyTaskQueueMetadataTTL(tc.expiry, now))
		})
	}
}
