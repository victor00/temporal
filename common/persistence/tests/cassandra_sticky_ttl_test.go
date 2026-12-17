package tests

import (
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	commongocql "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCassandraStickyTaskQueueTTL(t *testing.T) {
	testData, tearDown := setUpCassandraTest(t)
	defer tearDown()

	serializer := serialization.NewSerializer()
	classicStore, err := testData.Factory.NewTaskStore()
	require.NoError(t, err)
	fairStore, err := testData.Factory.NewFairTaskStore()
	require.NoError(t, err)

	session, err := commongocql.NewSession(
		func() (*gocql.ClusterConfig, error) {
			return commongocql.NewCassandraCluster(*testData.Cfg, resolver.NewNoopResolver())
		},
		testData.Logger,
		metrics.NoopMetricsHandler,
	)
	require.NoError(t, err)
	defer session.Close()

	for _, tc := range []struct {
		name    string
		fair    bool
		store   p.TaskStore
		table   string
		passArg string
	}{
		{name: "classic store", store: classicStore, table: "tasks"},
		{name: "fair store", fair: true, store: fairStore, table: "tasks_v2", passArg: "AND pass = ? "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			taskManager := p.NewTaskManager(tc.store, serializer)
			ctx := t.Context()
			namespaceID := uuid.NewString()
			taskQueueName := "sticky-ttl-" + uuid.NewString()
			now := time.Now().UTC()
			expiry := now.Add(time.Hour)
			info := &persistencespb.TaskQueueInfo{
				NamespaceId:    namespaceID,
				Name:           taskQueueName,
				TaskType:       enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				Kind:           enumspb.TASK_QUEUE_KIND_STICKY,
				ExpiryTime:     timestamppb.New(expiry),
				LastUpdateTime: timestamppb.New(now),
			}
			_, err := taskManager.CreateTaskQueue(ctx, &p.CreateTaskQueueRequest{
				RangeID:       1,
				TaskQueueInfo: info,
			})
			require.NoError(t, err)
			_, err = taskManager.UpdateTaskQueue(ctx, &p.UpdateTaskQueueRequest{
				RangeID:       2,
				PrevRangeID:   1,
				TaskQueueInfo: info,
			})
			require.NoError(t, err)

			taskPass := int64(0)
			if tc.fair {
				taskPass = 1
			}
			task := func(id int64, expiry *timestamppb.Timestamp) *persistencespb.AllocatedTaskInfo {
				return &persistencespb.AllocatedTaskInfo{
					TaskId:   id,
					TaskPass: taskPass,
					Data: &persistencespb.TaskInfo{
						NamespaceId: namespaceID,
						WorkflowId:  "wf",
						RunId:       uuid.NewString(),
						ExpiryTime:  expiry,
						CreateTime:  timestamppb.New(now),
						Clock:       &clockspb.VectorClock{},
					},
				}
			}
			for i, updateMetadata := range []bool{true, false} {
				_, err = taskManager.CreateTasks(ctx, &p.CreateTasksRequest{
					TaskQueueInfo: &p.PersistedTaskQueueInfo{RangeID: 2, Data: info},
					Tasks: []*persistencespb.AllocatedTaskInfo{
						task(int64(i+1), timestamppb.New(now.Add(time.Hour))),
						task(int64(i+100), nil),
					},
					Subqueues:      []int{0, 0},
					UpdateMetadata: updateMetadata,
				})
				require.NoError(t, err)
			}

			var taskQueueTTL, rangeIDTTL int
			metaQuery := `SELECT TTL(task_queue), TTL(range_id) FROM ` + tc.table +
				` WHERE namespace_id = ? AND task_queue_name = ? AND task_queue_type = ? ` +
				`AND type = ? ` + tc.passArg + `AND task_id = ?`
			metaArgs := []any{namespaceID, taskQueueName, int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW), 1}
			if tc.fair {
				metaArgs = append(metaArgs, 0)
			}
			metaArgs = append(metaArgs, -12345)
			require.NoError(t, session.Query(metaQuery, metaArgs...).WithContext(ctx).Scan(&taskQueueTTL, &rangeIDTTL))
			require.Greater(t, taskQueueTTL, 0)
			require.Greater(t, rangeIDTTL, 0)

			var taskTTL int
			taskQuery := `SELECT TTL(task) FROM ` + tc.table +
				` WHERE namespace_id = ? AND task_queue_name = ? AND task_queue_type = ? ` +
				`AND type = ? ` + tc.passArg + `AND task_id = ?`
			taskArgs := []any{namespaceID, taskQueueName, int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW), 0}
			if tc.fair {
				taskArgs = append(taskArgs, taskPass)
			}
			taskArgs = append(taskArgs, 1)
			require.NoError(t, session.Query(taskQuery, taskArgs...).WithContext(ctx).Scan(&taskTTL))
			require.Greater(t, taskTTL, 0)
		})
	}
}
