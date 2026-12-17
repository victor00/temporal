package matching

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tqid"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestBuildConcurrencyLimitConfig(t *testing.T) {
	updateTime := timestamppb.Now()

	t.Run("set", func(t *testing.T) {
		config := buildConcurrencyLimitConfig(
			&workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{
				ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 42},
				Reason:           "protect downstream",
			},
			updateTime,
			"test-identity",
		)

		require.Equal(t, int32(42), config.GetConcurrencyLimit().GetConcurrentTasks())
		require.Equal(t, "protect downstream", config.GetMetadata().GetReason())
		require.Equal(t, "test-identity", config.GetMetadata().GetUpdateIdentity())
		require.Equal(t, updateTime, config.GetMetadata().GetUpdateTime())
	})

	t.Run("remove", func(t *testing.T) {
		config := buildConcurrencyLimitConfig(
			&workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{Reason: "no longer needed"},
			updateTime,
			"test-identity",
		)

		require.Nil(t, config.GetConcurrencyLimit())
		require.Equal(t, "no longer needed", config.GetMetadata().GetReason())
		require.Equal(t, "test-identity", config.GetMetadata().GetUpdateIdentity())
		require.Equal(t, updateTime, config.GetMetadata().GetUpdateTime())
	})
}

func TestUpdateTaskQueueConfig_ConcurrencyLimitsDisabled(t *testing.T) {
	t.Parallel()

	engine := newConcurrencyConfigTestEngine(t, nil)
	_, err := engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(1))
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "disabled for this namespace")
}

func TestUpdateTaskQueueConfig_RejectsWorkflowTaskConcurrencyLimit(t *testing.T) {
	t.Parallel()

	engine := newConcurrencyConfigTestEngine(t, dynamicconfig.StaticClient{
		dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Key(): true,
	})
	request := newConcurrencyConfigTestRequest(1)
	request.GetUpdateTaskqueueConfig().TaskQueueType = enumspb.TASK_QUEUE_TYPE_WORKFLOW
	_, err := engine.UpdateTaskQueueConfig(t.Context(), request)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "can only be set on activity task queues")
}

func TestUpdateTaskQueueConfig_ConcurrencyLimitBounds(t *testing.T) {
	t.Parallel()

	engine := newConcurrencyConfigTestEngine(t, dynamicconfig.StaticClient{
		dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Key(): true,
	})
	_, err := engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(1001))
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "between 0 and 1000")

	engine.config = NewConfig(dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Key(): true,
		dynamicconfig.MatchingMaxTaskQueueConcurrencyLimit.Key():     20,
	}, log.NewNoopLogger()))
	_, err = engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(21))
	require.ErrorContains(t, err, "between 0 and 20")

	_, err = engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(-1))
	require.ErrorContains(t, err, "between 0 and 20")
}

func newConcurrencyConfigTestEngine(t *testing.T, config dynamicconfig.StaticClient) *matchingEngineImpl {
	t.Helper()
	registry := namespace.NewMockRegistry(gomock.NewController(t))
	registry.EXPECT().GetNamespaceName(namespace.ID("ns-id")).Return(namespace.Name("ns"), nil).AnyTimes()
	return &matchingEngineImpl{
		config:            NewConfig(dynamicconfig.NewCollection(config, log.NewNoopLogger())),
		namespaceRegistry: registry,
	}
}

func newConcurrencyConfigTestRequest(limit int32) *matchingservice.UpdateTaskQueueConfigRequest {
	return &matchingservice.UpdateTaskQueueConfigRequest{
		NamespaceId: "ns-id",
		UpdateTaskqueueConfig: &workflowservice.UpdateTaskQueueConfigRequest{
			TaskQueue:     "tq",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			UpdateQueueConcurrencyLimit: &workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{
				ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: limit},
			},
		},
	}
}

func TestStickyFairnessConfig(t *testing.T) {
	f, err := tqid.NewTaskQueueFamily("namespace-id", "test-task-queue")
	require.NoError(t, err)
	sticky := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition("sticky-1")
	normal := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition()
	workerCommands := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).WorkerCommandsPartition()

	disabledCfg := NewConfig(dynamicconfig.NewNoopCollection())
	disabledTQ := newTaskQueueConfig(sticky.TaskQueue(), disabledCfg, "test-namespace")
	require.False(t, disabledTQ.supportsFairness(sticky))
	require.True(t, disabledTQ.supportsFairness(normal))
	require.False(t, disabledTQ.supportsFairness(workerCommands))

	canMigrate, err := disabledTQ.canMigrateTaskQueue(t.Context(), normal)
	require.NoError(t, err)
	require.True(t, canMigrate)
	canMigrate, err = disabledTQ.canMigrateTaskQueue(t.Context(), sticky)
	require.NoError(t, err)
	require.False(t, canMigrate)
	canMigrate, err = disabledTQ.canMigrateTaskQueue(t.Context(), workerCommands)
	require.NoError(t, err)
	require.False(t, canMigrate)

	disabledTQ.EnableFairnessConfigured = true
	probeCalls := 0
	disabledTQ.fairTaskQueueExists = func(context.Context, tqid.Partition) (bool, error) {
		probeCalls++
		return false, nil
	}
	canMigrate, err = disabledTQ.canMigrateTaskQueue(t.Context(), sticky)
	require.NoError(t, err)
	require.False(t, canMigrate)
	require.Equal(t, 1, probeCalls)

	disabledTQ.fairTaskQueueExists = func(context.Context, tqid.Partition) (bool, error) {
		return true, nil
	}
	canMigrate, err = disabledTQ.canMigrateTaskQueue(t.Context(), sticky)
	require.NoError(t, err)
	require.True(t, canMigrate)

	enabledCfg := NewConfig(dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		dynamicconfig.MatchingEnableStickyFairness.Key(): true,
	}, log.NewNoopLogger()))
	enabledTQ := newTaskQueueConfig(sticky.TaskQueue(), enabledCfg, "test-namespace")
	require.True(t, enabledTQ.supportsFairness(sticky))
	enabledTQ.EnableFairnessConfigured = true
	enabledTQ.fairTaskQueueExists = func(context.Context, tqid.Partition) (bool, error) {
		t.Fatal("probe should not run when sticky fairness is enabled")
		return false, nil
	}
	canMigrate, err = enabledTQ.canMigrateTaskQueue(t.Context(), sticky)
	require.NoError(t, err)
	require.True(t, canMigrate)
}
