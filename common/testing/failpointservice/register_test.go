//go:build test_dep

package failpointservice_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/testing/failpointclient"
	"go.temporal.io/server/common/testing/failpointservice"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var registerKey = failpoint.NewFaultKey("failpointservice.register", "A fault key of the test of Register.")

func TestRegister(t *testing.T) {
	t.Parallel()

	registry := failpoint.NewRegistry()
	server := grpc.NewServer()
	closeService := failpointservice.Register(server, registry)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	client, err := failpointclient.New(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	injected := errors.New("injected over gRPC")
	require.NoError(t, client.Return(ctx, registerKey.Name(), injected, failpointclient.Once()))
	require.ErrorContains(t, registerKey.Fail(ctx, registry), injected.Error())
	require.NoError(t, registerKey.Fail(ctx, registry), "the injection fires once")

	// Closing the service removes what the client left behind.
	require.NoError(t, client.Return(ctx, registerKey.Name(), injected))
	closeService()
	require.NoError(t, registerKey.Fail(ctx, registry))
}

func TestRegisterWithoutRegistry(t *testing.T) {
	t.Parallel()

	server := grpc.NewServer()
	failpointservice.Register(server, nil)()
	require.Empty(t, server.GetServiceInfo())
}
