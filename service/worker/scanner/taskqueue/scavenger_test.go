package taskqueue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	persistencesql "go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/sqlite"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/service/worker/scanner/executor"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	ScavengerTestSuite struct {
		suite.Suite

		controller *gomock.Controller
		taskMgr    *p.MockTaskManager

		taskQueueTable *mockTaskQueueTable
		taskTables     map[string]*mockTaskTable
		scvgr          *Scavenger
	}
)

var errTest = errors.New("transient error")

func TestScavengerTestSuite(t *testing.T) {
	suite.Run(t, new(ScavengerTestSuite))
}

func (s *ScavengerTestSuite) SetupTest() {
	s.controller = gomock.NewController(s.T())
	s.taskMgr = p.NewMockTaskManager(s.controller)
	s.taskQueueTable = &mockTaskQueueTable{}
	s.taskTables = make(map[string]*mockTaskTable)
	logger := log.NewTestLogger()
	s.scvgr = NewScavenger(s.taskMgr, nil, metrics.NoopMetricsHandler, logger)
	s.scvgr.maxTasksPerJob = 4
	s.scvgr.pollInterval = time.Millisecond * 50
}

func (s *ScavengerTestSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *ScavengerTestSuite) TestAllExpiredTasks() {
	nTasks := 32
	nTaskQueues := 3
	for i := range nTaskQueues {
		name := fmt.Sprintf("test-expired-tq-%v", i)
		s.taskQueueTable.generate(name, true)
		tt := newMockTaskTable()
		tt.generate(nTasks, true)
		s.taskTables[name] = tt
	}
	s.setupTaskMgrMocks()
	s.runScavenger()
	for tl, tbl := range s.taskTables {
		tasks := tbl.get(100)
		s.Empty(tasks, "failed to delete all expired tasks")
		s.Nil(s.taskQueueTable.get(tl), "failed to delete expired executorTask queue")
	}
}

func (s *ScavengerTestSuite) TestAllAliveTasks() {
	nTasks := 32
	nTaskQueues := 3
	for i := range nTaskQueues {
		name := fmt.Sprintf("test-Alive-tq-%v", i)
		s.taskQueueTable.generate(name, true)
		tt := newMockTaskTable()
		tt.generate(nTasks, false)
		s.taskTables[name] = tt
	}
	s.setupTaskMgrMocks()
	s.runScavenger()
	for tl, tbl := range s.taskTables {
		tasks := tbl.get(100)
		s.Len(tasks, nTasks, "scavenger deleted a non-expired executorTask")
		s.NotNil(s.taskQueueTable.get(tl), "scavenger deleted a non-expired executorTask queue")
	}
}

func (s *ScavengerTestSuite) TestExpiredTasksFollowedByAlive() {
	nTasks := 32
	nTaskQueues := 3
	for i := range nTaskQueues {
		name := fmt.Sprintf("test-Alive-tq-%v", i)
		s.taskQueueTable.generate(name, true)
		tt := newMockTaskTable()
		tt.generate(nTasks/2, true)
		tt.generate(nTasks/2, false)
		s.taskTables[name] = tt
	}
	s.setupTaskMgrMocks()
	s.runScavenger()
	for tl, tbl := range s.taskTables {
		tasks := tbl.get(100)
		s.Len(tasks, nTasks/2, "scavenger deleted non-expired tasks")
		s.Equal(int64(nTasks/2), tasks[0].GetTaskId(), "scavenger deleted wrong set of tasks")
		s.NotNil(s.taskQueueTable.get(tl), "scavenger deleted a non-expired executorTask queue")
	}
}

func (s *ScavengerTestSuite) TestAliveTasksFollowedByExpired() {
	nTasks := 32
	nTaskQueues := 3
	for i := range nTaskQueues {
		name := fmt.Sprintf("test-Alive-tl-%v", i)
		s.taskQueueTable.generate(name, true)
		tt := newMockTaskTable()
		tt.generate(nTasks/2, false)
		tt.generate(nTasks/2, true)
		s.taskTables[name] = tt
	}
	s.setupTaskMgrMocks()
	s.runScavenger()
	for tl, tbl := range s.taskTables {
		tasks := tbl.get(100)
		s.Len(tasks, nTasks, "scavenger deleted non-expired tasks")
		s.NotNil(s.taskQueueTable.get(tl), "scavenger deleted a non-expired executorTask queue")
	}
}

func (s *ScavengerTestSuite) TestAllExpiredTasksWithErrors() {
	nTasks := 32
	nTaskQueues := 3
	for i := range nTaskQueues {
		name := fmt.Sprintf("test-expired-tl-%v", i)
		s.taskQueueTable.generate(name, true)
		tt := newMockTaskTable()
		tt.generate(nTasks, true)
		s.taskTables[name] = tt
	}
	s.setupTaskMgrMocksWithErrors()
	s.runScavenger()
	for _, tbl := range s.taskTables {
		tasks := tbl.get(100)
		s.Empty(tasks, "failed to delete all expired tasks")
	}
	result, _ := s.taskQueueTable.list(nil, 10)
	s.Len(result, 1, "expected partial deletion due to transient errors")
}

func (s *ScavengerTestSuite) runScavenger() {
	s.scvgr.Start()
	timer := time.NewTimer(10 * time.Second)
	select {
	case <-s.scvgr.stopC:
		timer.Stop()
		return
	case <-timer.C:
		s.Fail("timed out waiting for scavenger to finish")
	}
}

func (s *ScavengerTestSuite) setupTaskMgrMocks() {
	s.taskMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *p.ListTaskQueueRequest) (*p.ListTaskQueueResponse, error) {
			items, next := s.taskQueueTable.list(req.PageToken, req.PageSize)
			return &p.ListTaskQueueResponse{Items: items, NextPageToken: next}, nil
		}).AnyTimes()
	s.taskMgr.EXPECT().DeleteTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *p.DeleteTaskQueueRequest) error {
			s.taskQueueTable.delete(req.TaskQueue.TaskQueueName)
			return nil
		}).AnyTimes()
	s.taskMgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *p.GetTasksRequest) (*p.GetTasksResponse, error) {
			result := s.taskTables[req.TaskQueue].get(req.PageSize)
			return &p.GetTasksResponse{Tasks: result}, nil
		}).AnyTimes()
	s.taskMgr.EXPECT().CompleteTasksLessThan(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *p.CompleteTasksLessThanRequest) (int, error) {
			return s.taskTables[req.TaskQueueName].deleteLessThan(req.ExclusiveMaxTaskID, req.Limit), nil
		}).AnyTimes()
}

func (s *ScavengerTestSuite) setupTaskMgrMocksWithErrors() {
	s.taskMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(nil, errTest)
	s.taskMgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(nil, errTest)
	s.taskMgr.EXPECT().CompleteTasksLessThan(gomock.Any(), gomock.Any()).Return(0, errTest)
	s.taskMgr.EXPECT().DeleteTaskQueue(gomock.Any(), gomock.Any()).Return(errTest)
	s.setupTaskMgrMocks()
}

/*
TestSingleSessionMetadataCleanup tests cleanup with a captured assignment value:
1. Scan old queue records with either an empty backlog or one expired task.
2. Remove expired tasks while retaining assigned sticky workflow queue metadata.
3. Delete eligible unassigned queue records using the captured RangeID.
*/
// The existing scanner suite mutates package-level job limits.
//
//parallelize:ignore
func TestSingleSessionMetadataCleanup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		assigned bool
		kind     enumspb.TaskQueueKind
		taskType enumspb.TaskQueueType
		retained bool
	}{
		{name: "assigned workflow sticky", assigned: true, kind: enumspb.TASK_QUEUE_KIND_STICKY, taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, retained: true},
		{name: "unassigned workflow sticky", kind: enumspb.TASK_QUEUE_KIND_STICKY, taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		{name: "activity sticky", kind: enumspb.TASK_QUEUE_KIND_STICKY, taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY},
		{name: "normal workflow", kind: enumspb.TASK_QUEUE_KIND_NORMAL, taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, expiredTask := range []bool{false, true} {
				name := "empty queue"
				if expiredTask {
					name = "expired task"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					tv := testvars.New(t)
					manager := p.NewMockTaskManager(gomock.NewController(t))
					scavenger := NewScavenger(manager, nil, metrics.NoopMetricsHandler, log.NewTestLogger())
					t.Cleanup(scavenger.lifecycleCancel)
					info := &p.PersistedTaskQueueInfo{
						RangeID: 7,
						Data: &persistencespb.TaskQueueInfo{
							NamespaceId: tv.NamespaceID().String(), Name: tv.StickyTaskQueue().GetName(),
							TaskType: tc.taskType, Kind: tc.kind,
							LastUpdateTime: timestamppb.New(time.Now().Add(-72 * time.Hour)),
						},
					}
					if tc.assigned {
						info.Data.ExclusiveWorkerAssignment = &persistencespb.ExclusiveWorkerAssignment{}
					}
					response := &p.GetTasksResponse{}
					if expiredTask {
						response.Tasks = []*persistencespb.AllocatedTaskInfo{{TaskId: 1, Data: &persistencespb.TaskInfo{ExpiryTime: timestamppb.New(time.Now().Add(-time.Hour))}}}
						manager.EXPECT().CompleteTasksLessThan(gomock.Any(), &p.CompleteTasksLessThanRequest{
							NamespaceID: info.Data.GetNamespaceId(), TaskQueueName: info.Data.GetName(), TaskType: tc.taskType,
							ExclusiveMaxTaskID: 2, Limit: 1,
						}).Return(1, nil)
					}
					manager.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(response, nil)
					if !tc.retained {
						manager.EXPECT().DeleteTaskQueue(gomock.Any(), &p.DeleteTaskQueueRequest{
							TaskQueue: &p.TaskQueueKey{NamespaceID: info.Data.GetNamespaceId(), TaskQueueName: info.Data.GetName(), TaskQueueType: tc.taskType},
							RangeID:   7,
						}).Return(nil)
					}
					require.Equal(t, handlerStatusDone, scavenger.newTask(info).Run())
					var expectedDeleted int64
					if !tc.retained {
						expectedDeleted = 1
					}
					require.Equal(t, expectedDeleted, scavenger.stats.taskqueue.nDeleted)
					require.Equal(t, int64(len(response.Tasks)), scavenger.stats.task.nDeleted)
				})
			}
		})
	}
}

func TestScavengerRunsClassicAndFairStores(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	classicMgr := p.NewMockTaskManager(ctrl)
	fairMgr := p.NewMockTaskManager(ctrl)
	var fair p.FairTaskManager = fairMgr
	scavenger := NewScavenger(classicMgr, fair, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.pollInterval = 10 * time.Millisecond
	t.Cleanup(scavenger.lifecycleCancel)

	classicInfo := newSubqueueTaskQueueInfo(7, 1)
	fairInfo := newSubqueueTaskQueueInfo(8, 1)
	fairInfo.Data.Name = "fair-test-task-queue"

	classicMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(
		&p.ListTaskQueueResponse{Items: []*p.PersistedTaskQueueInfo{classicInfo}}, nil,
	)
	classicMgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(&p.GetTasksResponse{}, nil)
	classicMgr.EXPECT().DeleteTaskQueue(gomock.Any(), &p.DeleteTaskQueueRequest{
		TaskQueue: &p.TaskQueueKey{
			NamespaceID:   classicInfo.Data.NamespaceId,
			TaskQueueName: classicInfo.Data.Name,
			TaskQueueType: classicInfo.Data.TaskType,
		},
		RangeID: 7,
	}).Return(nil)

	fairMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(
		&p.ListTaskQueueResponse{Items: []*p.PersistedTaskQueueInfo{fairInfo}}, nil,
	)
	fairMgr.EXPECT().GetTasks(gomock.Any(), gomock.Any()).Return(&p.GetTasksResponse{}, nil)
	fairMgr.EXPECT().DeleteTaskQueue(gomock.Any(), &p.DeleteTaskQueueRequest{
		TaskQueue: &p.TaskQueueKey{
			NamespaceID:   fairInfo.Data.NamespaceId,
			TaskQueueName: fairInfo.Data.Name,
			TaskQueueType: fairInfo.Data.TaskType,
		},
		RangeID: 8,
	}).Return(nil)

	scavenger.Start()
	select {
	case <-scavenger.stopC:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scavenger to finish")
	}
	require.Equal(t, int64(2), scavenger.stats.taskqueue.nDeleted)
}

type recordingExecutor struct {
	tasks       []executor.Task
	reject      bool
	outstanding int64
}

func (e *recordingExecutor) Start() {}
func (e *recordingExecutor) Stop()  {}
func (e *recordingExecutor) Submit(task executor.Task) bool {
	if e.reject {
		return false
	}
	e.tasks = append(e.tasks, task)
	return true
}
func (e *recordingExecutor) TaskCount() int64 { return e.outstanding }

func TestScavengerContinuesToNextStoreAfterListError(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	classicMgr := p.NewMockTaskManager(ctrl)
	fairMgr := p.NewMockTaskManager(ctrl)
	var fair p.FairTaskManager = fairMgr
	scavenger := NewScavenger(classicMgr, fair, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.status.Store(common.DaemonStatusInitialized)
	scavenger.pollInterval = time.Millisecond
	recorder := &recordingExecutor{}
	scavenger.executor = recorder
	scavenger.stopWG.Add(1)
	t.Cleanup(scavenger.lifecycleCancel)

	fairInfo := newSubqueueTaskQueueInfo(8, 1)
	fairInfo.Data.Name = "fair-test-task-queue"
	classicMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(nil, errTest)
	fairMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(
		&p.ListTaskQueueResponse{Items: []*p.PersistedTaskQueueInfo{fairInfo}}, nil,
	)

	scavenger.run()
	require.Len(t, recorder.tasks, 1)
}

func TestScavengerSkipsStoreWithUnsupportedList(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	classicMgr := p.NewMockTaskManager(ctrl)
	fairMgr := p.NewMockTaskManager(ctrl)
	var fair p.FairTaskManager = fairMgr
	scavenger := NewScavenger(classicMgr, fair, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.status.Store(common.DaemonStatusStarted)
	scavenger.pollInterval = time.Millisecond
	recorder := &recordingExecutor{}
	scavenger.executor = recorder
	scavenger.stopWG.Add(1)
	t.Cleanup(scavenger.lifecycleCancel)

	fairInfo := newSubqueueTaskQueueInfo(8, 1)
	fairInfo.Data.Name = "fair-test-task-queue"
	classicMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(
		nil, serviceerror.NewUnimplemented("ListTaskQueue is not supported"),
	)
	fairMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(
		&p.ListTaskQueueResponse{Items: []*p.PersistedTaskQueueInfo{fairInfo}}, nil,
	)

	scavenger.run()
	require.Len(t, recorder.tasks, 1)
	select {
	case <-scavenger.stopC:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scavenger to stop")
	}
}

func newSQLiteTaskManagers(t *testing.T) (p.TaskManager, p.FairTaskManager) {
	t.Helper()
	cfg := &config.SQL{
		PluginName:         "sqlite",
		DatabaseName:       uuid.NewString(),
		ConnectProtocol:    "tcp",
		TaskScanPartitions: 1,
		ConnectAttributes:  map[string]string{"mode": "memory", "cache": "private"},
	}
	logger := log.NewTestLogger()
	serializer := serialization.NewSerializer()
	factory := persistencesql.NewFactory(
		*cfg, resolver.NewNoopResolver(), "test", logger, metrics.NoopMetricsHandler, serializer,
	)
	t.Cleanup(factory.Close)
	classicStore, err := factory.NewTaskStore()
	require.NoError(t, err)
	fairStore, err := factory.NewFairTaskStore()
	require.NoError(t, err)
	return p.NewTaskManager(classicStore, serializer), p.NewTaskManager(fairStore, serializer)
}

func TestFairScavengerSQLIntegration(t *testing.T) {
	t.Parallel()
	_, fairMgr := newSQLiteTaskManagers(t)
	ctx := t.Context()
	namespaceID := uuid.NewString()
	taskQueueName := "fair-sql-scavenger"
	taskQueueInfo := &persistencespb.TaskQueueInfo{
		NamespaceId:    namespaceID,
		Name:           taskQueueName,
		TaskType:       enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		Kind:           enumspb.TASK_QUEUE_KIND_NORMAL,
		LastUpdateTime: timestamppb.New(time.Now().Add(-72 * time.Hour)),
		Subqueues: []*persistencespb.SubqueueInfo{
			{Key: &persistencespb.SubqueueKey{Priority: 2}},
			{Key: &persistencespb.SubqueueKey{Priority: 3}},
		},
	}
	_, err := fairMgr.CreateTaskQueue(ctx, &p.CreateTaskQueueRequest{
		RangeID:       7,
		TaskQueueInfo: taskQueueInfo,
	})
	require.NoError(t, err)

	expired := func(id, pass int64) *persistencespb.AllocatedTaskInfo {
		return testTask(id, pass, true)
	}
	live := testTask(20, 2000, false)
	_, err = fairMgr.CreateTasks(ctx, &p.CreateTasksRequest{
		TaskQueueInfo: &p.PersistedTaskQueueInfo{RangeID: 7, Data: taskQueueInfo},
		Tasks:         []*persistencespb.AllocatedTaskInfo{expired(1, 1000), expired(2, 1000), live},
		Subqueues:     []int{0, 0, 1},
	})
	require.NoError(t, err)

	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.pollInterval = time.Millisecond
	scavenger.Start()
	select {
	case <-scavenger.stopC:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scavenger to finish")
	}

	resp, err := fairMgr.GetTasks(ctx, &p.GetTasksRequest{
		NamespaceID:        namespaceID,
		TaskQueue:          taskQueueName,
		TaskType:           enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		InclusiveMinPass:   1,
		InclusiveMinTaskID: 0,
		ExclusiveMaxTaskID: math.MaxInt64,
		Subqueue:           1,
		PageSize:           taskBatchSize,
		UseLimit:           true,
	})
	require.NoError(t, err)
	require.Len(t, resp.Tasks, 1)
	require.Equal(t, int64(20), resp.Tasks[0].GetTaskId())
}

func TestClassicScavengerSQLScansAllSubqueues(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		liveInLast  bool
		expectAlive bool
	}{
		{name: "expired in non-zero subqueue is deleted with idle metadata"},
		{name: "live task in non-zero subqueue keeps queue metadata", liveInLast: true, expectAlive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			classicMgr, _ := newSQLiteTaskManagers(t)
			ctx := t.Context()
			namespaceID := uuid.NewString()
			taskQueueName := "classic-sql-subqueues"
			taskQueueInfo := &persistencespb.TaskQueueInfo{
				NamespaceId:    namespaceID,
				Name:           taskQueueName,
				TaskType:       enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				Kind:           enumspb.TASK_QUEUE_KIND_NORMAL,
				LastUpdateTime: timestamppb.New(time.Now().Add(-72 * time.Hour)),
				Subqueues: []*persistencespb.SubqueueInfo{
					{Key: &persistencespb.SubqueueKey{Priority: 3}},
					{Key: &persistencespb.SubqueueKey{Priority: 1}},
				},
			}
			_, err := classicMgr.CreateTaskQueue(ctx, &p.CreateTaskQueueRequest{
				RangeID:       7,
				TaskQueueInfo: taskQueueInfo,
			})
			require.NoError(t, err)

			var tasks []*persistencespb.AllocatedTaskInfo
			var subqueues []int
			if tc.liveInLast {
				tasks = append(tasks, testTask(1, 0, true))
				subqueues = append(subqueues, 0)
			}
			if tc.liveInLast {
				tasks = append(tasks, testTask(20, 0, false))
			} else {
				tasks = append(tasks, testTask(20, 0, true))
			}
			subqueues = append(subqueues, 1)
			_, err = classicMgr.CreateTasks(ctx, &p.CreateTasksRequest{
				TaskQueueInfo: &p.PersistedTaskQueueInfo{RangeID: 7, Data: taskQueueInfo},
				Tasks:         tasks,
				Subqueues:     subqueues,
			})
			require.NoError(t, err)

			scavenger := NewScavenger(classicMgr, nil, metrics.NoopMetricsHandler, log.NewTestLogger())
			scavenger.pollInterval = time.Millisecond
			scavenger.Start()
			select {
			case <-scavenger.stopC:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for scavenger to finish")
			}

			resp, err := classicMgr.GetTasks(ctx, &p.GetTasksRequest{
				NamespaceID:        namespaceID,
				TaskQueue:          taskQueueName,
				TaskType:           enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				InclusiveMinTaskID: 0,
				ExclusiveMaxTaskID: math.MaxInt64,
				Subqueue:           1,
				PageSize:           taskBatchSize,
			})
			require.NoError(t, err)
			if tc.expectAlive {
				require.Len(t, resp.Tasks, 1)
				require.Equal(t, int64(20), resp.Tasks[0].GetTaskId())
			} else {
				require.Empty(t, resp.Tasks)
			}

			_, err = classicMgr.GetTaskQueue(ctx, &p.GetTaskQueueRequest{
				NamespaceID: namespaceID,
				TaskQueue:   taskQueueName,
				TaskType:    enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			})
			if tc.expectAlive {
				require.NoError(t, err)
			} else {
				var notFound *serviceerror.NotFound
				require.ErrorAs(t, err, &notFound)
			}
		})
	}
}

func TestFairScavengerSQLDeletesExpiredPrefixBeforeLiveTask(t *testing.T) {
	t.Parallel()
	_, fairMgr := newSQLiteTaskManagers(t)
	ctx := t.Context()
	namespaceID := uuid.NewString()
	taskQueueName := "fair-sql-prefix"
	taskQueueInfo := &persistencespb.TaskQueueInfo{
		NamespaceId:    namespaceID,
		Name:           taskQueueName,
		TaskType:       enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		Kind:           enumspb.TASK_QUEUE_KIND_NORMAL,
		LastUpdateTime: timestamppb.New(time.Now().Add(-72 * time.Hour)),
	}
	_, err := fairMgr.CreateTaskQueue(ctx, &p.CreateTaskQueueRequest{
		RangeID:       9,
		TaskQueueInfo: taskQueueInfo,
	})
	require.NoError(t, err)

	expiredBeforeLive := testTask(3, 1500, true)
	live := testTask(20, 2000, false)
	expiredBehindLive := testTask(30, 2500, true)
	_, err = fairMgr.CreateTasks(ctx, &p.CreateTasksRequest{
		TaskQueueInfo: &p.PersistedTaskQueueInfo{RangeID: 9, Data: taskQueueInfo},
		Tasks:         []*persistencespb.AllocatedTaskInfo{expiredBeforeLive, live, expiredBehindLive},
	})
	require.NoError(t, err)

	scavenger := NewScavenger(nil, fairMgr, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.pollInterval = time.Millisecond
	scavenger.Start()
	select {
	case <-scavenger.stopC:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scavenger to finish")
	}

	resp, err := fairMgr.GetTasks(ctx, &p.GetTasksRequest{
		NamespaceID:        namespaceID,
		TaskQueue:          taskQueueName,
		TaskType:           enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		InclusiveMinPass:   1,
		InclusiveMinTaskID: 0,
		ExclusiveMaxTaskID: math.MaxInt64,
		Subqueue:           0,
		PageSize:           taskBatchSize,
		UseLimit:           true,
	})
	require.NoError(t, err)
	require.Len(t, resp.Tasks, 2)
	require.Equal(t, int64(20), resp.Tasks[0].GetTaskId())
	require.Equal(t, int64(30), resp.Tasks[1].GetTaskId())
	_, err = fairMgr.GetTaskQueue(ctx, &p.GetTaskQueueRequest{
		NamespaceID: namespaceID,
		TaskQueue:   taskQueueName,
		TaskType:    enumspb.TASK_QUEUE_TYPE_WORKFLOW,
	})
	require.NoError(t, err)
}

func TestScavengerStopsWhenExecutorRejectsTask(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	fairMgr := p.NewMockTaskManager(ctrl)
	var fair p.FairTaskManager = fairMgr
	scavenger := NewScavenger(nil, fair, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.status.Store(common.DaemonStatusInitialized)
	scavenger.pollInterval = time.Millisecond
	recorder := &recordingExecutor{reject: true}
	scavenger.executor = recorder
	scavenger.stopWG.Add(1)
	t.Cleanup(scavenger.lifecycleCancel)

	info := newSubqueueTaskQueueInfo(8, 1)
	fairMgr.EXPECT().ListTaskQueue(gomock.Any(), gomock.Any()).Return(
		&p.ListTaskQueueResponse{Items: []*p.PersistedTaskQueueInfo{info}}, nil,
	)
	scavenger.run()
	require.Empty(t, recorder.tasks)
}

func TestScavengerStartIgnoresNonInitializedState(t *testing.T) {
	t.Parallel()
	scavenger := NewScavenger(nil, nil, metrics.NoopMetricsHandler, log.NewTestLogger())
	scavenger.status.Store(common.DaemonStatusStopped)
	t.Cleanup(scavenger.lifecycleCancel)

	scavenger.Start()
	require.False(t, scavenger.Alive())
}

func TestScavengerAwaitExecutorStopsOnStop(t *testing.T) {
	t.Parallel()
	scavenger := NewScavenger(nil, nil, metrics.NoopMetricsHandler, log.NewTestLogger())
	t.Cleanup(scavenger.lifecycleCancel)
	scavenger.executor = &recordingExecutor{outstanding: 1}
	close(scavenger.stopC)

	scavenger.awaitExecutor()
}
