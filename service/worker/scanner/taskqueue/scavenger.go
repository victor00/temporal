package taskqueue

import (
	"cmp"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/server/common"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/worker/scanner/executor"
)

type (
	scavengerStore struct {
		db   p.TaskManager
		fair bool
	}

	// Scavenger is the type that holds the state for task queue scavenger daemon
	Scavenger struct {
		stores         []scavengerStore
		executor       executor.Executor
		metricsHandler metrics.Handler
		logger         log.Logger
		stats          stats
		pollInterval   time.Duration
		maxTasksPerJob int
		status         atomic.Int32
		stopC          chan struct{}
		stopWG         sync.WaitGroup

		lifecycleCtx    context.Context
		lifecycleCancel context.CancelFunc
	}

	taskQueueState struct {
		rangeID        int64
		lastUpdated    time.Time
		retainMetadata bool
		subqueueCount  int
	}

	stats struct {
		taskqueue struct {
			nProcessed int64
			nDeleted   int64
		}
		task struct {
			nProcessed int64
			nDeleted   int64
		}
	}

	// executorTask is a runnable task that adheres to the executor.Task interface
	// for the scavenger, each of this task processes a single task queue
	executorTask struct {
		p.TaskQueueKey
		taskQueueState
		store scavengerStore
		scvg  *Scavenger
	}
)

var (
	taskQueueBatchSize       = 32             // maximum number of task queue we process concurrently
	taskBatchSize            = 16             // number of tasks we read from persistence in one call
	maxTasksPerJob           = 256            // maximum number of tasks we process for a executorTask queue as part of a single job
	taskQueueGracePeriod     = 48 * time.Hour // amount of time a executorTask queue has to be idle before it becomes a candidate for deletion
	executorPollInterval     = time.Minute
	executorMaxDeferredTasks = 10000
)

// NewScavenger returns an instance of executorTask queue scavenger daemon
// The Scavenger can be started by calling the Start() method on the
// returned object. Calling the Start() method will result in one
// complete iteration over all of the task queues in the system. For
// each task queue, the scavenger will attempt
//   - deletion of expired tasks in the task queues
//   - deletion of task queue itself, if there are no tasks and the task queue hasn't been updated for a grace period
//
// The scavenger will retry on all persistence errors infinitely and will only stop under
// two conditions
//   - either all task queues are processed successfully (or)
//   - Stop() method is called to stop the scavenger
func NewScavenger(
	db p.TaskManager,
	fairTaskManager p.FairTaskManager,
	metricsHandler metrics.Handler,
	logger log.Logger,
) *Scavenger {
	var stores []scavengerStore
	if db != nil {
		stores = append(stores, scavengerStore{db: db})
	}
	if fairTaskManager != nil {
		stores = append(stores, scavengerStore{db: fairTaskManager, fair: true})
	}
	return newScavenger(stores, metricsHandler, logger)
}

func newScavenger(stores []scavengerStore, metricsHandler metrics.Handler, logger log.Logger) *Scavenger {
	stopC := make(chan struct{})
	taskExecutor := executor.NewFixedSizePoolExecutor(
		taskQueueBatchSize, executorMaxDeferredTasks, metricsHandler, metrics.TaskQueueScavengerScope)
	lifecycleCtx, lifecycleCancel := context.WithCancel(
		headers.SetCallerInfo(
			context.Background(),
			headers.SystemBackgroundHighCallerInfo,
		),
	)
	return &Scavenger{
		stores:          stores,
		metricsHandler:  metricsHandler.WithTags(metrics.OperationTag(metrics.TaskQueueScavengerScope)),
		logger:          logger,
		stopC:           stopC,
		executor:        taskExecutor,
		lifecycleCtx:    lifecycleCtx,
		lifecycleCancel: lifecycleCancel,
	}
}

// Start starts the scavenger
func (s *Scavenger) Start() {
	if !s.status.CompareAndSwap(common.DaemonStatusInitialized, common.DaemonStatusStarted) {
		return
	}
	s.logger.Info("Taskqueue scavenger starting")
	s.stopWG.Add(1)
	s.executor.Start()
	go s.run()
	metrics.StartedCount.With(s.metricsHandler).Record(1)
	s.logger.Info("Taskqueue scavenger started")
}

// Stop stops the scavenger
func (s *Scavenger) Stop() {
	if !s.status.CompareAndSwap(common.DaemonStatusStarted, common.DaemonStatusStopped) {
		return
	}
	metrics.StoppedCount.With(s.metricsHandler).Record(1)
	s.logger.Info("Taskqueue scavenger stopping")
	s.lifecycleCancel()
	close(s.stopC)
	s.executor.Stop()
	s.stopWG.Wait()
	s.logger.Info("Taskqueue scavenger stopped")
}

// Alive returns true if the scavenger is still running
func (s *Scavenger) Alive() bool {
	return s.status.Load() == common.DaemonStatusStarted
}

func (s *Scavenger) jobLimit() int {
	return cmp.Or(s.maxTasksPerJob, maxTasksPerJob)
}

// run does a single run over all executorTask queues in every configured store.
func (s *Scavenger) run() {
	defer func() {
		s.emitStats()
		go s.Stop()
		s.stopWG.Done()
	}()

	for _, store := range s.stores {
		if !s.submitStoreTasks(store) {
			return
		}
	}

	s.awaitExecutor()
}

func (s *Scavenger) submitStoreTasks(store scavengerStore) bool {
	var pageToken []byte
	for {
		resp, err := s.listTaskQueue(s.lifecycleCtx, store, taskQueueBatchSize, pageToken)
		if err != nil {
			s.logger.Error("listTaskQueue error", tag.Error(err))
			return true
		}

		for _, item := range resp.Items {
			atomic.AddInt64(&s.stats.taskqueue.nProcessed, 1)
			if !s.executor.Submit(s.newTaskForStore(store, item)) {
				return false
			}
		}

		pageToken = resp.NextPageToken
		if pageToken == nil {
			return true
		}
	}
}

// process is a callback function that gets invoked from within the executor.Run() method
func (s *Scavenger) process(store scavengerStore, key *p.TaskQueueKey, state *taskQueueState) executor.TaskStatus {
	return s.deleteHandler(store, key, state)
}

func (s *Scavenger) awaitExecutor() {
	outstanding := s.executor.TaskCount()
	for outstanding > 0 {
		timer := time.NewTimer(cmp.Or(s.pollInterval, executorPollInterval))
		select {
		case <-timer.C:
			outstanding = s.executor.TaskCount()
			metrics.TaskQueueOutstandingCount.With(s.metricsHandler).Record(float64(outstanding))
		case <-s.stopC:
			timer.Stop()
			return
		}
	}
}

func (s *Scavenger) emitStats() {
	metrics.TaskProcessedCount.With(s.metricsHandler).Record(float64(atomic.LoadInt64(&s.stats.task.nProcessed)))
	metrics.TaskDeletedCount.With(s.metricsHandler).Record(float64(atomic.LoadInt64(&s.stats.task.nDeleted)))
	metrics.TaskQueueProcessedCount.With(s.metricsHandler).Record(float64(atomic.LoadInt64(&s.stats.taskqueue.nProcessed)))
	metrics.TaskQueueDeletedCount.With(s.metricsHandler).Record(float64(atomic.LoadInt64(&s.stats.taskqueue.nDeleted)))
}

// newTask returns an executable task for the first configured store.
func (s *Scavenger) newTask(info *p.PersistedTaskQueueInfo) executor.Task {
	return s.newTaskForStore(s.stores[0], info)
}

func (s *Scavenger) newTaskForStore(store scavengerStore, info *p.PersistedTaskQueueInfo) executor.Task {
	return &executorTask{
		TaskQueueKey: p.TaskQueueKey{
			NamespaceID:   info.Data.GetNamespaceId(),
			TaskQueueName: info.Data.Name,
			TaskQueueType: info.Data.TaskType,
		},
		taskQueueState: taskQueueState{
			rangeID:        info.RangeID,
			lastUpdated:    info.Data.LastUpdateTime.AsTime(),
			retainMetadata: info.Data.GetExclusiveWorkerAssignment() != nil,
			subqueueCount:  max(1, len(info.Data.Subqueues)),
		},
		store: store,
		scvg:  s,
	}
}

// Run runs the task
func (t *executorTask) Run() executor.TaskStatus {
	return t.scvg.process(t.store, &t.TaskQueueKey, &t.taskQueueState)
}
