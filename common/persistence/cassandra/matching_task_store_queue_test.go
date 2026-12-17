package cassandra

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestStickyTaskQueueMetadataTTLQueries(t *testing.T) {
	t.Parallel()
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion1), "USING TTL ?")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion1), "(namespace_id, task_queue_name, task_queue_type, type, task_id)")
	require.NotContains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion1), "tasks_v2")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart2, matchingTaskVersion1), "USING TTL ?")
	require.NotContains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart2, matchingTaskVersion1), "pass = 0")

	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion2), "tasks_v2")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart1, matchingTaskVersion2), "pass, task_id")
	require.Contains(t, switchTasksTable(templateUpdateTaskQueueQueryWithTTLPart2, matchingTaskVersion2), "AND pass = 0")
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
		{name: "ordinary sticky keeps ttl", expiry: timestamppb.New(now.Add(time.Hour)), ttl: 3600},
		{name: "fractional ttl rounds up", expiry: timestamppb.New(now.Add(time.Second + time.Millisecond)), ttl: 2},
		{name: "ttl is capped", expiry: timestamppb.New(now.Add(time.Duration(maxCassandraTTL+3600) * time.Second)), ttl: maxCassandraTTL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.ttl, stickyTaskQueueMetadataTTL(tc.expiry, now))
		})
	}
}
