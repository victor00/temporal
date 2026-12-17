package persistence_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testvars"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

/*
TestTaskManagerSingleSessionMetadata tests how queue metadata reaches the persistence store:
1. Create and update assigned, ordinary, and activity sticky queue records.
2. Verify metadata survives serialization and only assigned updates clear backend expiry.
3. Reject missing required expiry values and propagate store errors.
*/
func TestTaskManagerSingleSessionMetadata(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"create", "update"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			for _, tc := range []struct {
				name          string
				assigned      bool
				taskType      enumspb.TaskQueueType
				expiry        bool
				invalid       bool
				invalidCreate bool
				storeError    bool
			}{
				{name: "assigned workflow without expiry", assigned: true, taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, invalidCreate: true},
				{name: "assigned workflow clears backend expiry", assigned: true, taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, expiry: true},
				{name: "ordinary sticky expires", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, expiry: true},
				{name: "activity expiry is preserved", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, expiry: true},
				{name: "unassigned requires expiry", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, invalid: true},
				{name: "activity requires expiry", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, invalid: true},
				{name: "store failure", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, expiry: true, storeError: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					invalid := tc.invalid || (operation == "create" && tc.invalidCreate)
					tv := testvars.New(t)
					store := mock.NewMockTaskStore(gomock.NewController(t))
					serializer := serialization.NewSerializer()
					manager := persistence.NewTaskManager(store, serializer)
					info := &persistencespb.TaskQueueInfo{
						NamespaceId:    tv.NamespaceID().String(),
						Name:           tv.StickyTaskQueue().GetName(),
						TaskType:       tc.taskType,
						Kind:           enumspb.TASK_QUEUE_KIND_STICKY,
						LastUpdateTime: timestamppb.New(time.Unix(42, 0)),
					}
					if tc.assigned {
						info.ExclusiveWorkerAssignment = &persistencespb.ExclusiveWorkerAssignment{}
					}
					if tc.expiry {
						info.ExpiryTime = timestamppb.New(time.Unix(3600, 0))
					}
					var storeErr error
					if tc.storeError {
						storeErr = serviceerror.NewUnavailable("store unavailable")
					}
					if !invalid {
						if operation == "create" {
							store.EXPECT().CreateTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
								func(_ context.Context, req *persistence.InternalCreateTaskQueueRequest) error {
									restored, err := serializer.TaskQueueInfoFromBlob(req.TaskQueueInfo)
									require.NoError(t, err)
									protorequire.ProtoEqual(t, info, restored)
									protorequire.ProtoEqual(t, info.GetExpiryTime(), req.ExpiryTime)
									return storeErr
								})
						} else {
							store.EXPECT().UpdateTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
								func(_ context.Context, req *persistence.InternalUpdateTaskQueueRequest) (*persistence.UpdateTaskQueueResponse, error) {
									restored, err := serializer.TaskQueueInfoFromBlob(req.TaskQueueInfo)
									require.NoError(t, err)
									protorequire.ProtoEqual(t, info, restored)
									if tc.assigned {
										require.Nil(t, req.ExpiryTime)
									} else {
										protorequire.ProtoEqual(t, info.GetExpiryTime(), req.ExpiryTime)
									}
									return &persistence.UpdateTaskQueueResponse{}, storeErr
								})
						}
					}
					invoke := func() {
						var err error
						if operation == "create" {
							_, err = manager.CreateTaskQueue(t.Context(), &persistence.CreateTaskQueueRequest{RangeID: 2, TaskQueueInfo: info})
						} else {
							_, err = manager.UpdateTaskQueue(t.Context(), &persistence.UpdateTaskQueueRequest{RangeID: 2, PrevRangeID: 1, TaskQueueInfo: info})
						}
						if tc.storeError {
							require.ErrorIs(t, err, storeErr)
						} else {
							require.NoError(t, err)
						}
					}
					if invalid {
						require.Panics(t, invoke)
					} else {
						invoke()
					}
				})
			}
		})
	}
}

func TestTaskManagerCreateTasksMetadataExpiry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		assigned bool
	}{
		{name: "ordinary sticky keeps expiry"},
		{name: "assigned sticky clears expiry", assigned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tv := testvars.New(t)
			store := mock.NewMockTaskStore(gomock.NewController(t))
			serializer := serialization.NewSerializer()
			manager := persistence.NewTaskManager(store, serializer)
			now := time.Unix(42, 0)
			info := &persistencespb.TaskQueueInfo{
				NamespaceId:    tv.NamespaceID().String(),
				Name:           tv.StickyTaskQueue().GetName(),
				TaskType:       enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				Kind:           enumspb.TASK_QUEUE_KIND_STICKY,
				ExpiryTime:     timestamppb.New(now.Add(time.Hour)),
				LastUpdateTime: timestamppb.New(now),
			}
			if tc.assigned {
				info.ExclusiveWorkerAssignment = &persistencespb.ExclusiveWorkerAssignment{}
			}
			task := &persistencespb.AllocatedTaskInfo{
				TaskId: 1,
				Data: &persistencespb.TaskInfo{
					NamespaceId:      tv.NamespaceID().String(),
					WorkflowId:       tv.WorkflowID(),
					RunId:            tv.RunID(),
					ScheduledEventId: 1,
					CreateTime:       timestamppb.New(now),
					ExpiryTime:       timestamppb.New(now.Add(time.Hour)),
				},
			}
			store.EXPECT().CreateTasks(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, req *persistence.InternalCreateTasksRequest) (*persistence.CreateTasksResponse, error) {
					require.Equal(t, enumspb.TASK_QUEUE_KIND_STICKY, req.TaskQueueKind)
					if tc.assigned {
						require.Nil(t, req.ExpiryTime)
					} else {
						protorequire.ProtoEqual(t, info.ExpiryTime, req.ExpiryTime)
					}
					return &persistence.CreateTasksResponse{UpdatedMetadata: true}, nil
				},
			)
			_, err := manager.CreateTasks(t.Context(), &persistence.CreateTasksRequest{
				TaskQueueInfo:  &persistence.PersistedTaskQueueInfo{Data: info, RangeID: 1},
				Tasks:          []*persistencespb.AllocatedTaskInfo{task},
				UpdateMetadata: true,
			})
			require.NoError(t, err)
		})
	}
}
