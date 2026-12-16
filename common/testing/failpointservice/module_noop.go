//go:build !test_dep

package failpointservice

import (
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

// Module leaves remote failpoint control unavailable without the test_dep build tag.
var Module = fx.Options()

// InternodeModule leaves remote failpoint control unavailable without the test_dep build tag.
var InternodeModule = Module

// Controller is unused without the test_dep build tag.
type Controller struct{}

// Register registers nothing without the test_dep build tag.
func Register(grpc.ServiceRegistrar, *failpoint.Registry) (closeService func()) { return func() {} }

// ProcessModule leaves remote failpoint control unavailable without the test_dep build tag.
var ProcessModule = Module
