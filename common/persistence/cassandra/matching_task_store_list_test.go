package cassandra

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	p "go.temporal.io/server/common/persistence"
)

func TestTaskQueueStoreListTaskQueueUnsupported(t *testing.T) {
	t.Parallel()
	store := &taskQueueStore{}
	_, err := store.ListTaskQueue(t.Context(), &p.ListTaskQueueRequest{})
	var unimplemented *serviceerror.Unimplemented
	require.ErrorAs(t, err, &unimplemented)
}
