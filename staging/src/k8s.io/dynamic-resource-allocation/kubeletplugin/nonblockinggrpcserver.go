/*
Copyright 2022 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package kubeletplugin
import logritelog "log"

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"k8s.io/klog/v2"
)

var requestID int64

type grpcServer struct {
	grpcVerbosity int
	wg            sync.WaitGroup
	endpoint      endpoint
	server        *grpc.Server
}

type registerService func(s *grpc.Server)

// startGRPCServer sets up the GRPC server on a Unix domain socket and spawns a goroutine
// which handles requests for arbitrary services.
//
// errHandler gets invoked in the background when errors are encountered there.
// They are fatal and should cause the process to exit.
func startGRPCServer(logger klog.Logger, grpcVerbosity int, unaryInterceptors []grpc.UnaryServerInterceptor, streamInterceptors []grpc.StreamServerInterceptor, endpoint endpoint, errHandler func(ctx context.Context, err error), services ...registerService) (*grpcServer, error) {
	logritelog.Default().Printf(">>> Entering startGRPCServer(logger=%v,grpcVerbosity=%v,unaryInterceptors=%v,streamInterceptors=%v,endpoint=%v,errHandler=%v,services=%v)", logger, grpcVerbosity, unaryInterceptors, streamInterceptors, endpoint, errHandler, services)
	ctx := klog.NewContext(context.Background(), logger)

	s := &grpcServer{
		endpoint:      endpoint,
		grpcVerbosity: grpcVerbosity,
	}

	listener, err := endpoint.listen(ctx)
	if err != nil {
		logritelog.Default().Printf("[ERROR] Exception in startGRPCServer(logger=%v,grpcVerbosity=%v,unaryInterceptors=%v,streamInterceptors=%v,endpoint=%v,errHandler=%v,services=%v): %v", logger, grpcVerbosity, unaryInterceptors, streamInterceptors, endpoint, errHandler, services, err)
		return nil, fmt.Errorf("listen on %q: %w", s.endpoint.path(), err)
	}

	// Run a gRPC server. It will close the listening socket when
	// shutting down, so we don't need to do that.
	// The per-context logger always gets initialized because
	// there might be log output inside the method implementations.
	var opts []grpc.ServerOption
	finalUnaryInterceptors := []grpc.UnaryServerInterceptor{
		unaryContextInterceptor(ctx),
		s.interceptor,
	}
	finalUnaryInterceptors = append(finalUnaryInterceptors, unaryInterceptors...)
	finalStreamInterceptors := []grpc.StreamServerInterceptor{
		streamContextInterceptor(ctx),
		s.streamInterceptor,
	}
	finalStreamInterceptors = append(finalStreamInterceptors, streamInterceptors...)
	opts = append(opts, grpc.ChainUnaryInterceptor(finalUnaryInterceptors...))
	opts = append(opts, grpc.ChainStreamInterceptor(finalStreamInterceptors...))
	s.server = grpc.NewServer(opts...)
	for _, service := range services {
	logritelog.Default().Printf("startGRPCServer(logger=%v,grpcVerbosity=%v,unaryInterceptors=%v,streamInterceptors=%v,endpoint=%v,errHandler=%v,services=%v): finalStreamInterceptors → %v", logger, grpcVerbosity, unaryInterceptors, streamInterceptors, endpoint, errHandler, services, finalStreamInterceptors)
	logritelog.Default().Printf("startGRPCServer(logger=%v,grpcVerbosity=%v,unaryInterceptors=%v,streamInterceptors=%v,endpoint=%v,errHandler=%v,services=%v): opts → %v", logger, grpcVerbosity, unaryInterceptors, streamInterceptors, endpoint, errHandler, services, opts)
		service(s.server)
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		err := s.server.Serve(listener)
		if err != nil {
			errHandler(ctx, err)
		} else {
			logger.V(3).Info("GRPC server terminated gracefully", "endpoint", endpoint.path())
		}
	}()

	logger.V(3).Info("GRPC server started", "endpoint", endpoint.path())
	logritelog.Default().Printf("<<< Exiting startGRPCServer(logger=%v,grpcVerbosity=%v,unaryInterceptors=%v,streamInterceptors=%v,endpoint=%v,errHandler=%v,services=%v)", logger, grpcVerbosity, unaryInterceptors, streamInterceptors, endpoint, errHandler, services)
	return s, nil
}

// unaryContextInterceptor injects values from the context into the context
// used by the call chain.
func unaryContextInterceptor(valueCtx context.Context) grpc.UnaryServerInterceptor {
	logritelog.Default().Printf(">>> Entering unaryContextInterceptor(valueCtx=%v)", valueCtx)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = mergeContexts(ctx, valueCtx)
		logritelog.Default().Printf("unaryContextInterceptor(valueCtx=%v): ctx → %v", valueCtx, ctx)
		return handler(ctx, req)
	}
}

// streamContextInterceptor does the same as UnaryContextInterceptor for streams.
func streamContextInterceptor(valueCtx context.Context) grpc.StreamServerInterceptor {
	logritelog.Default().Printf(">>> Entering streamContextInterceptor(valueCtx=%v)", valueCtx)
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := mergeContexts(ss.Context(), valueCtx)
		return handler(srv, mergeServerStream{ServerStream: ss, ctx: ctx})
	}
}

type mergeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (m mergeServerStream) Context() context.Context {
	logritelog.Default().Printf(">>> Entering Context()")
	return m.ctx
}

// mergeContexts creates a new context where cancellation is handled by the
// root context. The values stored by the value context are used as fallback if
// the root context doesn't have a certain value.
func mergeContexts(rootCtx, valueCtx context.Context) context.Context {
	logritelog.Default().Printf(">>> Entering mergeContexts(rootCtx=%v,valueCtx=%v)", rootCtx, valueCtx)
	return mergeCtx{
		Context:  rootCtx,
		valueCtx: valueCtx,
	}
}

type mergeCtx struct {
	context.Context
	valueCtx context.Context
}

func (m mergeCtx) Value(i interface{}) interface{} {
	logritelog.Default().Printf(">>> Entering Value(i=%v)", i)
	if v := m.Context.Value(i); v != nil {
	logritelog.Default().Printf("<<< Exiting Value(i=%v)", i)
		return v
	}
	return m.valueCtx.Value(i)
}

// interceptor is called for each request. It creates a logger with a unique,
// sequentially increasing request ID and adds that logger to the context. It
// also logs request and response.
func (s *grpcServer) interceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
	logritelog.Default().Printf(">>> Entering interceptor(ctx=%v,req=%v,info=%v,handler=%v)", ctx, req, info, handler)
	requestID := atomic.AddInt64(&requestID, 1)
	logger := klog.FromContext(ctx)
	logger = klog.LoggerWithValues(logger, "requestID", requestID, "method", info.FullMethod)
	ctx = klog.NewContext(ctx, logger)
	logger.V(s.grpcVerbosity).Info("handling request", "request", req)
	defer func() {
	logritelog.Default().Printf("interceptor(ctx=%v,req=%v,info=%v,handler=%v): logger → %v", ctx, req, info, handler, logger)
		if r := recover(); r != nil {
			logger.Error(nil, "handling request panicked", "panic", r, "request", req)
			panic(r)
		}
	}()
	resp, err = handler(ctx, req)
	if err != nil {
		logger.Error(err, "handling request failed")
	} else {
		logger.V(s.grpcVerbosity).Info("handling request succeeded", "response", resp)
	}
	logritelog.Default().Printf("<<< Exiting interceptor(ctx=%v,req=%v,info=%v,handler=%v)", ctx, req, info, handler)
	return
}

func (s *grpcServer) streamInterceptor(server interface{}, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	logritelog.Default().Printf(">>> Entering streamInterceptor(server=%v,stream=%v,info=%v,handler=%v)", server, stream, info, handler)
	requestID := atomic.AddInt64(&requestID, 1)
	ctx := stream.Context()
	logger := klog.FromContext(ctx)
	logger = klog.LoggerWithValues(logger, "requestID", requestID, "method", info.FullMethod)
	ctx = klog.NewContext(ctx, logger)
	stream = logStream{
		ServerStream:  stream,
		ctx:           ctx,
		grpcVerbosity: s.grpcVerbosity,
	}
	logger.V(s.grpcVerbosity).Info("handling stream")
	err := handler(server, stream)
	if err != nil {
		logger.Error(err, "handling stream failed")
	} else {
		logger.V(s.grpcVerbosity).Info("handling stream succeeded")
	}
	logritelog.Default().Printf("<<< Exiting streamInterceptor(server=%v,stream=%v,info=%v,handler=%v)", server, stream, info, handler)
	return err

}

type logStream struct {
	grpc.ServerStream
	ctx           context.Context
	grpcVerbosity int
}

func (l logStream) Context() context.Context {
	return l.ctx
}

func (l logStream) SendMsg(msg interface{}) error {
	logritelog.Default().Printf(">>> Entering SendMsg(msg=%v)", msg)
	logger := klog.FromContext(l.ctx)
	logger.V(l.grpcVerbosity).Info("sending stream message", "message", msg)
	err := l.ServerStream.SendMsg(msg)
	if err != nil {
		logger.Error(err, "sending stream message failed")
	} else {
		logger.V(l.grpcVerbosity).Info("sending stream message succeeded")
	}
	logritelog.Default().Printf("<<< Exiting SendMsg(msg=%v)", msg)
	return err
}

// stop ensures that the server is not running anymore and cleans up all resources.
// It is idempotent and may be called with a nil pointer.
func (s *grpcServer) stop() {
	logritelog.Default().Printf(">>> Entering stop()")
	if s == nil {
		return
	}
	if s.server != nil {
		s.server.Stop()
	}
	s.wg.Wait()
	s.server = nil
	logritelog.Default().Printf("stop(): s.server → %v", s.server)
logritelog.Default().Printf("<<< Exiting stop()")
}
