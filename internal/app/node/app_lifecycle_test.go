package node

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func TestAppInvalidRPCConfigReturnsAndDrainsBus(t *testing.T) {
	isolatePendingApp(t)
	t.Setenv("CORSA_RPC_USERNAME", "operator")
	t.Setenv("CORSA_RPC_PASSWORD", "")
	a, err := NewFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.eventBus.Shutdown)
	const topic = "test.app.startup"
	a.eventBus.Subscribe(topic, func() {})
	if err := a.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "rpc config invalid") {
		t.Fatalf("Run = %v, want invalid RPC configuration", err)
	}
	if delivered, dropped := a.eventBus.PublishReporting(topic); delivered != 0 || dropped != 0 {
		t.Fatal("App retained subscribers after a startup refusal")
	}
}

func TestAppListenerFailureDrainsOwnedBus(t *testing.T) {
	isolatePendingApp(t)
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = occupied.Close() })
	t.Setenv("CORSA_LISTEN_ADDRESS", occupied.Addr().String())
	t.Setenv("CORSA_LISTENER", "1")
	t.Setenv("CORSA_NODE_TYPE", "full")
	t.Setenv("CORSA_D1_ROLE", "")
	t.Setenv("CORSA_BOOTSTRAP_PEERS", "127.0.0.1:0")
	t.Setenv("CORSA_BOOTSTRAP_PEER", "")
	t.Setenv("CORSA_CONNECT_ONLY", "")
	t.Setenv("CORSA_PROXY", "")
	t.Setenv("CORSA_PPROF_ADDR", "")
	t.Setenv("CORSA_RPC_USERNAME", "")
	t.Setenv("CORSA_RPC_PASSWORD", "")
	a, err := NewFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.eventBus.Shutdown)
	const topic = "test.app.lifecycle"
	handled := make(chan struct{}, 1)
	a.eventBus.Subscribe(topic, func() { handled <- struct{}{} })
	a.eventBus.Publish(topic)

	parent, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = a.Run(parent)
	var op *net.OpError
	if !errors.As(err, &op) || op.Op != "listen" || parent.Err() != nil {
		t.Fatalf("Run = %v, caller = %v, want listener failure with live caller", err, parent.Err())
	}
	select {
	case <-handled:
	default:
		t.Fatal("Run returned before the bus drained")
	}
	if delivered, dropped := a.eventBus.PublishReporting(topic); delivered != 0 || dropped != 0 {
		t.Fatal("App retained subscribers after a listener failure")
	}
}

func TestStopMetricsJoinsCollectorWithoutCancellingCaller(t *testing.T) {
	parent := t.Context()
	exited := make(chan struct{})
	stop := startMetrics(parent, func(ctx context.Context) {
		<-ctx.Done()
		close(exited)
	})
	stop()
	select {
	case <-exited:
	default:
		t.Fatal("collector was still running after stop")
	}
	if parent.Err() != nil {
		t.Fatal("stopping metrics cancelled the caller")
	}
}
