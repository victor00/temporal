package taskqueue

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newSubqueueTaskQueueInfo(rangeID int64, subqueues int) *p.PersistedTaskQueueInfo {
	var subqueueInfos []*persistencespb.SubqueueInfo
	for i := range subqueues {
		subqueueInfos = append(subqueueInfos, &persistencespb.SubqueueInfo{
			Key: &persistencespb.SubqueueKey{Priority: int32(i + 1)},
		})
	}
	return &p.PersistedTaskQueueInfo{
		RangeID: rangeID,
		Data: &persistencespb.TaskQueueInfo{
			NamespaceId:    "namespace-id",
			Name:           "test-task-queue",
			TaskType:       enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			Kind:           enumspb.TASK_QUEUE_KIND_STICKY,
			LastUpdateTime: timestamppb.New(time.Now().Add(-72 * time.Hour)),
			Subqueues:      subqueueInfos,
		},
	}
}

func testTask(taskID int64, taskPass int64, expired bool) *persistencespb.AllocatedTaskInfo {
	expiry := time.Now().Add(time.Hour)
	if expired {
		expiry = time.Now().Add(-time.Hour)
	}
	return &persistencespb.AllocatedTaskInfo{
		TaskId:   taskID,
		TaskPass: taskPass,
		Data: &persistencespb.TaskInfo{
			ExpiryTime: timestamppb.New(expiry),
		},
	}
}

func TestFairScavengerScansAllSubqueues(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 2)
	expired := testTask(9, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	getReq := func(subqueue int) *p.GetTasksRequest {
		return &p.GetTasksRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueue:          key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			InclusiveMinPass:   1,
			InclusiveMinTaskID: 0,
			ExclusiveMaxTaskID: math.MaxInt64,
			Subqueue:           subqueue,
			PageSize:           taskBatchSize,
			UseLimit:           true,
		}
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), getReq(0)).Return(&p.GetTasksResponse{}, nil),
		mgr.EXPECT().GetTasks(gomock.Any(), getReq(1)).Return(&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired}}, nil),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   expired.GetTaskPass(),
			ExclusiveMaxTaskID: expired.GetTaskId() + 1,
			Subqueue:           1,
			Limit:              1,
			ConditionRangeID:   7,
		}).Return(1, nil),
		mgr.EXPECT().DeleteTaskQueue(gomock.Any(), &p.DeleteTaskQueueRequest{
			TaskQueue: &key,
			RangeID:   7,
		}).Return(nil),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
}

func TestFairScavengerKeepsQueueWithLiveTask(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 2)
	live := testTask(9, 42, false)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	getReq := func(subqueue int) *p.GetTasksRequest {
		return &p.GetTasksRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueue:          key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			InclusiveMinPass:   1,
			InclusiveMinTaskID: 0,
			ExclusiveMaxTaskID: math.MaxInt64,
			Subqueue:           subqueue,
			PageSize:           taskBatchSize,
			UseLimit:           true,
		}
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), getReq(0)).Return(&p.GetTasksResponse{}, nil),
		mgr.EXPECT().GetTasks(gomock.Any(), getReq(1)).Return(&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{live}}, nil),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
}

func TestFairScavengerStopsOnRangeIDConditionFailure(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	expired := testTask(9, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), &p.GetTasksRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueue:          key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			InclusiveMinPass:   1,
			InclusiveMinTaskID: 0,
			ExclusiveMaxTaskID: math.MaxInt64,
			Subqueue:           0,
			PageSize:           taskBatchSize,
			UseLimit:           true,
		}).Return(&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired}}, nil),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   expired.GetTaskPass(),
			ExclusiveMaxTaskID: expired.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              1,
			ConditionRangeID:   7,
		}).Return(0, &p.ConditionFailedError{Msg: "task queue range id changed"}),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
}

func TestFairScavengerSkipsQueueWithinGracePeriod(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	info.Data.LastUpdateTime = timestamppb.New(time.Now().Add(-time.Hour))

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
}

func TestFairScavengerCountsUnknownRowsAsDeleted(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	first := testTask(9, 42, true)
	second := testTask(10, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{first, second}}, nil,
		),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   second.GetTaskPass(),
			ExclusiveMaxTaskID: second.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              2,
			ConditionRangeID:   7,
		}).Return(p.UnknownNumRowsAffected, nil),
		mgr.EXPECT().DeleteTaskQueue(gomock.Any(), &p.DeleteTaskQueueRequest{
			TaskQueue: &key,
			RangeID:   7,
		}).Return(nil),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
	require.Equal(t, int64(2), scavenger.stats.task.nDeleted)
}

func TestFairScavengerContinuesAfterPartialDelete(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	first := testTask(9, 42, true)
	second := testTask(10, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{first, second}}, nil,
		),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   second.GetTaskPass(),
			ExclusiveMaxTaskID: second.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              2,
			ConditionRangeID:   7,
		}).Return(1, nil),
		mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{second}}, nil,
		),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   second.GetTaskPass(),
			ExclusiveMaxTaskID: second.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              1,
			ConditionRangeID:   7,
		}).Return(1, nil),
		mgr.EXPECT().DeleteTaskQueue(gomock.Any(), &p.DeleteTaskQueueRequest{
			TaskQueue: &key,
			RangeID:   7,
		}).Return(nil),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
	require.Equal(t, int64(2), scavenger.stats.task.nDeleted)
}

func TestFairScavengerCleansExpiredSubqueueAndKeepsLiveSubqueue(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 2)
	expired := testTask(9, 42, true)
	live := testTask(10, 7, false)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	getReq := func(subqueue int) *p.GetTasksRequest {
		return &p.GetTasksRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueue:          key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			InclusiveMinPass:   1,
			InclusiveMinTaskID: 0,
			ExclusiveMaxTaskID: math.MaxInt64,
			Subqueue:           subqueue,
			PageSize:           taskBatchSize,
			UseLimit:           true,
		}
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), getReq(0)).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired}}, nil,
		),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   expired.GetTaskPass(),
			ExclusiveMaxTaskID: expired.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              1,
			ConditionRangeID:   7,
		}).Return(1, nil),
		mgr.EXPECT().GetTasks(gomock.Any(), getReq(1)).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{live}}, nil,
		),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
	require.Equal(t, int64(1), scavenger.stats.task.nDeleted)
}

func TestFairScavengerDefersWhenMaxTasksPerJobExceeded(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.maxTasksPerJob = 1
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	first := testTask(9, 42, true)
	second := testTask(10, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{first, second}}, nil,
		),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   second.GetTaskPass(),
			ExclusiveMaxTaskID: second.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              2,
			ConditionRangeID:   7,
		}).Return(2, nil),
	)

	require.Equal(t, handlerStatusDefer, scavenger.newTask(info).Run())
	require.Equal(t, int64(2), scavenger.stats.task.nDeleted)
}

func TestFairScavengerDefersAtExactlyMaxTasksPerJob(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.maxTasksPerJob = 1
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	expired := testTask(9, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired}}, nil,
		),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   expired.GetTaskPass(),
			ExclusiveMaxTaskID: expired.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              1,
			ConditionRangeID:   7,
		}).Return(1, nil),
	)

	require.Equal(t, handlerStatusDefer, scavenger.newTask(info).Run())
	require.Equal(t, int64(1), scavenger.stats.task.nDeleted)
}

func TestFairScavengerScansDefaultSubqueueWithoutMetadataSubqueues(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 0)
	expired := testTask(9, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), &p.GetTasksRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueue:          key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			InclusiveMinPass:   1,
			InclusiveMinTaskID: 0,
			ExclusiveMaxTaskID: math.MaxInt64,
			Subqueue:           0,
			PageSize:           taskBatchSize,
			UseLimit:           true,
		}).Return(&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired}}, nil),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), gomock.Any()).Return(1, nil),
		mgr.EXPECT().DeleteTaskQueue(gomock.Any(), &p.DeleteTaskQueueRequest{
			TaskQueue: &key,
			RangeID:   7,
		}).Return(nil),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
}

func TestFairScavengerDoesNotRetryConditionFailedWhileAlive(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.status.Store(common.DaemonStatusStarted)
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	expired := testTask(9, 42, true)
	key := p.TaskQueueKey{
		NamespaceID:   info.Data.NamespaceId,
		TaskQueueName: info.Data.Name,
		TaskQueueType: info.Data.TaskType,
	}
	gomock.InOrder(
		mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
			&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired}}, nil,
		),
		mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   expired.GetTaskPass(),
			ExclusiveMaxTaskID: expired.GetTaskId() + 1,
			Subqueue:           0,
			Limit:              1,
			ConditionRangeID:   7,
		}).Return(0, &p.ConditionFailedError{Msg: "task queue range id changed"}),
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
}

func TestFairScavengerReturnsErrWhenGetTasksFails(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(nil, errTest)

	require.Equal(t, handlerStatusErr, scavenger.newTask(info).Run())
}

func TestFairScavengerReturnsErrWhenCompleteFails(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	expired := testTask(9, 42, true)
	mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
		&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired}}, nil,
	)
	mgr.EXPECT().CompleteTasksLessThan(gomock.Any(), gomock.Any()).Return(0, errTest)

	require.Equal(t, handlerStatusErr, scavenger.newTask(info).Run())
}

func TestFairScavengerDefersBeforeDoneWhenLiveTaskAndLimitReached(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.maxTasksPerJob = 1
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	expired := testTask(9, 42, true)
	live := testTask(10, 42, false)
	mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
		&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{expired, live}}, nil,
	)

	require.Equal(t, handlerStatusDefer, scavenger.newTask(info).Run())
}

func TestFairScavengerStopsAtLiveTaskBeforeHigherPassExpired(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mgr := p.NewMockTaskManager(ctrl)
	var fairMgr p.FairTaskManager = mgr
	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(7, 1)
	live := testTask(10, 1, false)
	expiredBehindLive := testTask(20, 2, true)
	// The persistence interface only deletes a prefix ordered by (pass, task ID),
	// so an expired task behind a live task cannot be deleted without deleting the live task.
	mgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(
		&p.GetTasksResponse{Tasks: []*persistencespb.AllocatedTaskInfo{live, expiredBehindLive}}, nil,
	)

	require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
	require.Zero(t, scavenger.stats.task.nDeleted)
}
