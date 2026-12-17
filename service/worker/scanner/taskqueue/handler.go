package taskqueue

import (
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"go.temporal.io/server/common/log/tag"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/server/service/worker/scanner/executor"
)

type handlerStatus = executor.TaskStatus

const (
	handlerStatusDone  = executor.TaskStatusDone
	handlerStatusErr   = executor.TaskStatusErr
	handlerStatusDefer = executor.TaskStatusDefer
)

const scannerTaskQueuePrefix = "temporal-sys-tl-scanner"

// deleteHandler handles deletions for a given task queue
// this handler limits the amount of tasks deleted to maxTasksPerJob
// for fairness among all the task queue in the system - when there
// is more work to do subsequently, this handler will return StatusDefer
// with the assumption that the executor will schedule this task later
//
// Each loop of the handler proceeds as follows, for every subqueue of the
// task queue (tasks are partitioned into subqueues to implement priority and
// fairness, so expired tasks must be scavenged from all of them and the queue
// itself may only be deleted once all of its subqueues are empty)
//   - Retrieve the next batch of tasks sorted by task_id for this subqueue
//   - If there are 0 tasks for this subqueue, move on to the next subqueue
//   - If the batch contains a live task, delete any expired prefix before it,
//     keep the queue metadata alive, and stop scanning this subqueue
//   - Delete the entire expired batch
//   - If the number of tasks retrieved is less than batchSize, there are no more tasks
//     in the subqueue; move to the next subqueue and delete idle metadata only when every
//     subqueue has been drained
func (s *Scavenger) deleteHandler(store scavengerStore, key *p.TaskQueueKey, state *taskQueueState) handlerStatus {
	var err error
	var nProcessed, nDeleted int

	defer func() { s.deleteHandlerLog(key, state, nProcessed, nDeleted, err) }()

	if store.fair {
		return s.deleteFairHandler(store, key, state, &nProcessed, &nDeleted, &err)
	}
	return s.deleteClassicHandler(store, key, state, &nProcessed, &nDeleted, &err)
}

func (s *Scavenger) deleteClassicHandler(
	store scavengerStore,
	key *p.TaskQueueKey,
	state *taskQueueState,
	nProcessed *int,
	nDeleted *int,
	err *error,
) handlerStatus {
	hasRemainingTasks := false
	limit := s.jobLimit()
	for subqueue := 0; subqueue < state.subqueueCount && *nDeleted < limit; subqueue++ {
		minTaskID := int64(0)
		for *nDeleted < limit {
			resp, err1 := s.getTasks(s.lifecycleCtx, store, key, subqueue, minTaskID, taskBatchSize)
			if err1 != nil {
				*err = err1
				return handlerStatusErr
			}

			nTasks := len(resp.Tasks)
			if nTasks == 0 {
				break
			}

			expiredCount := 0
			liveIndex := -1
			for i, task := range resp.Tasks {
				if !matching.IsTaskExpired(task) {
					liveIndex = i
					break
				}
				expiredCount++
			}

			if liveIndex >= 0 {
				hasRemainingTasks = true
				if expiredCount > 0 {
					live := resp.Tasks[liveIndex]
					n, err1 := s.completeTasks(
						s.lifecycleCtx,
						store,
						key,
						subqueue,
						live.GetTaskId(),
						expiredCount,
					)
					if err1 != nil {
						*err = err1
						return handlerStatusErr
					}

					deleted := n
					if deleted == p.UnknownNumRowsAffected {
						deleted = expiredCount
					}
					*nDeleted += deleted
					*nProcessed += deleted
					if deleted > 0 && deleted < expiredCount {
						lastDeleted := resp.Tasks[deleted-1]
						minTaskID = lastDeleted.GetTaskId() + 1
						continue
					}
					if deleted < expiredCount {
						// No progress was made on the expired prefix; leave it for a later run.
						*nProcessed++
						break
					}
				}
				*nProcessed++ // count the live task that stops this subqueue scan
				break
			}

			lastTask := resp.Tasks[nTasks-1]
			n, err1 := s.completeTasks(
				s.lifecycleCtx,
				store,
				key,
				subqueue,
				lastTask.GetTaskId()+1,
				nTasks,
			)
			if err1 != nil {
				*err = err1
				return handlerStatusErr
			}

			deleted := n
			if deleted == p.UnknownNumRowsAffected {
				// Cassandra cannot report row counts; all rows below the watermark were deleted.
				deleted = nTasks
			}
			*nDeleted += deleted
			if deleted < nTasks {
				*nProcessed += deleted
				if deleted == 0 {
					hasRemainingTasks = true
					break
				}
				lastDeleted := resp.Tasks[deleted-1]
				minTaskID = lastDeleted.GetTaskId() + 1
				continue
			}

			*nProcessed += nTasks
			minTaskID = lastTask.GetTaskId() + 1
			if nTasks < taskBatchSize {
				break
			}
		}
	}

	if *nDeleted >= limit {
		return handlerStatusDefer
	}
	if hasRemainingTasks {
		return handlerStatusDone
	}
	s.tryDeleteTaskQueue(store, key, state)
	return handlerStatusDone
}

func (s *Scavenger) deleteFairHandler(
	store scavengerStore,
	key *p.TaskQueueKey,
	state *taskQueueState,
	nProcessed *int,
	nDeleted *int,
	err *error,
) handlerStatus {
	// ConditionRangeID == 0 disables the ownership fence in the stores. The scanner
	// must only delete fair tasks with a range id read from ListTaskQueue.
	if state.rangeID <= 0 {
		return handlerStatusDone
	}
	// Fair passes are stride-scheduled and not monotonic with wall-clock time. Scan
	// only queues idle for the metadata grace period, when no matching owner can be
	// writing a lower pass. Matching refreshes LastUpdateTime while it owns a queue
	// and increments the range id when it takes ownership again.
	if time.Since(state.lastUpdated) < taskQueueGracePeriod {
		return handlerStatusDone
	}

	hasRemainingTasks := false
	limit := s.jobLimit()
	for subqueue := 0; subqueue < state.subqueueCount && *nDeleted < limit; subqueue++ {
		minPass, minTaskID := int64(1), int64(0)
		for *nDeleted < limit {
			resp, err1 := s.getFairTasks(s.lifecycleCtx, store, key, subqueue, minPass, minTaskID, taskBatchSize)
			if err1 != nil {
				*err = err1
				return handlerStatusErr
			}

			nTasks := len(resp.Tasks)
			if nTasks == 0 {
				break
			}

			expiredCount := 0
			liveIndex := -1
			for i, task := range resp.Tasks {
				if !matching.IsTaskExpired(task) {
					liveIndex = i
					break
				}
				expiredCount++
			}

			if liveIndex >= 0 {
				hasRemainingTasks = true
				if expiredCount > 0 {
					live := resp.Tasks[liveIndex]
					n, err1 := s.completeFairTasks(
						s.lifecycleCtx,
						store,
						key,
						subqueue,
						live.GetTaskPass(),
						live.GetTaskId(),
						expiredCount,
						state.rangeID,
					)
					if err1 != nil {
						if _, ok := errors.AsType[*p.ConditionFailedError](err1); ok {
							return handlerStatusDone
						}
						*err = err1
						return handlerStatusErr
					}

					deleted := n
					if deleted == p.UnknownNumRowsAffected {
						deleted = expiredCount
					}
					*nDeleted += deleted
					*nProcessed += deleted
					if deleted > 0 && deleted < expiredCount {
						lastDeleted := resp.Tasks[deleted-1]
						minPass, minTaskID = lastDeleted.GetTaskPass(), lastDeleted.GetTaskId()+1
						continue
					}
					if deleted < expiredCount {
						// No progress was made on the expired prefix; leave it for a later run.
						*nProcessed++
						break
					}
				}
				*nProcessed++ // count the live task that stops this subqueue scan
				break
			}

			lastTask := resp.Tasks[nTasks-1]
			n, err1 := s.completeFairTasks(
				s.lifecycleCtx,
				store,
				key,
				subqueue,
				lastTask.GetTaskPass(),
				lastTask.GetTaskId()+1,
				nTasks,
				state.rangeID,
			)
			if err1 != nil {
				if _, ok := errors.AsType[*p.ConditionFailedError](err1); ok {
					return handlerStatusDone
				}
				*err = err1
				return handlerStatusErr
			}

			deleted := n
			if deleted == p.UnknownNumRowsAffected {
				// Cassandra cannot report row counts; all rows below the watermark were deleted.
				deleted = nTasks
			}
			*nDeleted += deleted
			if deleted < nTasks {
				*nProcessed += deleted
				if deleted == 0 {
					hasRemainingTasks = true
					break
				}
				lastDeleted := resp.Tasks[deleted-1]
				minPass, minTaskID = lastDeleted.GetTaskPass(), lastDeleted.GetTaskId()+1
				continue
			}

			*nProcessed += nTasks
			minPass, minTaskID = lastTask.GetTaskPass(), lastTask.GetTaskId()+1
			if nTasks < taskBatchSize {
				break
			}
		}
	}

	if *nDeleted >= limit {
		return handlerStatusDefer
	}
	if hasRemainingTasks {
		return handlerStatusDone
	}
	s.tryDeleteTaskQueue(store, key, state)
	return handlerStatusDone
}

func (s *Scavenger) tryDeleteTaskQueue(store scavengerStore, key *p.TaskQueueKey, state *taskQueueState) {
	if state.retainMetadata || strings.HasPrefix(key.TaskQueueName, scannerTaskQueuePrefix) {
		return
	}

	delta := time.Now().UTC().Sub(state.lastUpdated)
	if delta < taskQueueGracePeriod {
		return
	}
	// usually, matching engine is the authoritative owner of a taskqueue
	// and its incorrect for any other entity to mutate executorTask queues (including deleting it)
	// the delete here is safe because of two reasons:
	//   - we delete the executorTask queue only if the lastUpdated is > 48H. If a executorTask queue is idle for
	//     this amount of time, it will no longer be owned by any host in matching engine (because
	//     of idle timeout). If any new host has to take ownership of this at this time, it can only
	//     do so by updating the rangeID
	//   - deleteTaskQueue is a conditional delete where condition is the rangeID
	if err := s.deleteTaskQueue(s.lifecycleCtx, store, key, state.rangeID); err != nil {
		s.logger.Error("deleteTaskQueue error", tag.Error(err))
		return
	}
	atomic.AddInt64(&s.stats.taskqueue.nDeleted, 1)
	s.logger.Info("taskqueue deleted", tag.WorkflowNamespaceID(key.NamespaceID), tag.TaskQueueName(key.TaskQueueName), tag.TaskQueueType(key.TaskQueueType))
}

func (s *Scavenger) deleteHandlerLog(key *p.TaskQueueKey, state *taskQueueState, nProcessed int, nDeleted int, err error) {
	atomic.AddInt64(&s.stats.task.nDeleted, int64(nDeleted))
	atomic.AddInt64(&s.stats.task.nProcessed, int64(nProcessed))
	if err != nil {
		s.logger.Error("scavenger.deleteHandler processed.",
			tag.Error(err), tag.WorkflowNamespaceID(key.NamespaceID), tag.TaskQueueName(key.TaskQueueName), tag.TaskQueueType(key.TaskQueueType), tag.NumberProcessed(nProcessed), tag.NumberDeleted(nDeleted))
		return
	}
	if nProcessed > 0 {
		s.logger.Info("scavenger.deleteHandler processed.",
			tag.WorkflowNamespaceID(key.NamespaceID), tag.TaskQueueName(key.TaskQueueName), tag.TaskQueueType(key.TaskQueueType), tag.NumberProcessed(nProcessed), tag.NumberDeleted(nDeleted))
	}
}
