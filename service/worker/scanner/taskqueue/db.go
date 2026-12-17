package taskqueue

import (
	"context"
	"errors"
	"math"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/backoff"
	p "go.temporal.io/server/common/persistence"
)

var (
	retryForeverPolicy = backoff.NewExponentialRetryPolicy(250 * time.Millisecond).
		WithExpirationInterval(backoff.NoInterval).
		WithMaximumInterval(30 * time.Second)
)

func (s *Scavenger) completeTasks(
	ctx context.Context,
	store scavengerStore,
	key *p.TaskQueueKey,
	subqueue int,
	exclusiveMaxTaskID int64,
	limit int,
) (int, error) {
	var n int
	var err error
	err = s.retryForever(func() error {
		n, err = store.db.CompleteTasksLessThan(ctx, &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxTaskID: exclusiveMaxTaskID,
			Subqueue:           subqueue,
			Limit:              limit,
		})
		return err
	})
	return n, err
}

func (s *Scavenger) completeFairTasks(
	ctx context.Context,
	store scavengerStore,
	key *p.TaskQueueKey,
	subqueue int,
	exclusiveMaxPass int64,
	exclusiveMaxTaskID int64,
	limit int,
	rangeID int64,
) (int, error) {
	var n int
	var err error
	err = backoff.ThrottleRetry(func() error {
		n, err = store.db.CompleteTasksLessThan(ctx, &p.CompleteTasksLessThanRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueueName:      key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			ExclusiveMaxPass:   exclusiveMaxPass,
			ExclusiveMaxTaskID: exclusiveMaxTaskID,
			Subqueue:           subqueue,
			Limit:              limit,
			ConditionRangeID:   rangeID,
		})
		return err
	}, retryForeverPolicy, func(err error) bool {
		if _, ok := errors.AsType[*p.ConditionFailedError](err); ok {
			return false
		}
		return s.isRetryable(err)
	})
	return n, err
}

func (s *Scavenger) getTasks(
	ctx context.Context,
	store scavengerStore,
	key *p.TaskQueueKey,
	subqueue int,
	batchSize int,
) (*p.GetTasksResponse, error) {
	var err error
	var resp *p.GetTasksResponse
	err = s.retryForever(func() error {
		resp, err = store.db.GetTasks(ctx, &p.GetTasksRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueue:          key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			InclusiveMinTaskID: 0, // get the first N tasks sorted by taskID
			ExclusiveMaxTaskID: math.MaxInt64,
			Subqueue:           subqueue,
			PageSize:           batchSize,
		})
		return err
	})
	return resp, err
}

func (s *Scavenger) getFairTasks(
	ctx context.Context,
	store scavengerStore,
	key *p.TaskQueueKey,
	subqueue int,
	minPass int64,
	minTaskID int64,
	batchSize int,
) (*p.GetTasksResponse, error) {
	var err error
	var resp *p.GetTasksResponse
	err = s.retryForever(func() error {
		resp, err = store.db.GetTasks(ctx, &p.GetTasksRequest{
			NamespaceID:        key.NamespaceID,
			TaskQueue:          key.TaskQueueName,
			TaskType:           key.TaskQueueType,
			InclusiveMinPass:   minPass,
			InclusiveMinTaskID: minTaskID,
			ExclusiveMaxTaskID: math.MaxInt64,
			Subqueue:           subqueue,
			PageSize:           batchSize,
			UseLimit:           true,
		})
		return err
	})
	return resp, err
}

func (s *Scavenger) listTaskQueue(
	ctx context.Context,
	store scavengerStore,
	pageSize int,
	pageToken []byte,
) (*p.ListTaskQueueResponse, error) {
	var err error
	var resp *p.ListTaskQueueResponse
	err = backoff.ThrottleRetry(func() error {
		resp, err = store.db.ListTaskQueue(ctx, &p.ListTaskQueueRequest{
			PageSize:  pageSize,
			PageToken: pageToken,
		})
		return err
	}, retryForeverPolicy, func(err error) bool {
		if _, ok := errors.AsType[*serviceerror.Unimplemented](err); ok {
			return false
		}
		return s.isRetryable(err)
	})
	return resp, err
}

func (s *Scavenger) deleteTaskQueue(
	ctx context.Context,
	store scavengerStore,
	key *p.TaskQueueKey,
	rangeID int64,
) error {
	// retry only on service busy errors
	return backoff.ThrottleRetry(func() error {
		return store.db.DeleteTaskQueue(ctx, &p.DeleteTaskQueueRequest{
			TaskQueue: &p.TaskQueueKey{
				NamespaceID:   key.NamespaceID,
				TaskQueueName: key.TaskQueueName,
				TaskQueueType: key.TaskQueueType,
			},
			RangeID: rangeID,
		})
	}, retryForeverPolicy, func(err error) bool {
		_, ok := err.(*serviceerror.ResourceExhausted)
		return ok
	})
}

func (s *Scavenger) retryForever(op func() error) error {
	return backoff.ThrottleRetry(op, retryForeverPolicy, s.isRetryable)
}

func (s *Scavenger) isRetryable(err error) bool {
	return s.Alive()
}
