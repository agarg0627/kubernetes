/*
Copyright 2026 The Kubernetes Authors.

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

package metrics

import (
	"context"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type recordingLatency struct {
	calls atomic.Int64
}

func (r *recordingLatency) Observe(ctx context.Context, verb string, u url.URL, latency time.Duration) {
	r.calls.Add(1)
}

type recordingResult struct {
	calls atomic.Int64
}

func (r *recordingResult) Increment(ctx context.Context, code, method, host string) {
	r.calls.Add(1)
}

type recordingCalls struct {
	calls atomic.Int64
}

func (r *recordingCalls) Increment(exitCode int, callStatus string) {
	r.calls.Add(1)
}

type recordingPolicyCalls struct {
	statuses []string
	mu       sync.Mutex
}

func (r *recordingPolicyCalls) Increment(status string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statuses = append(r.statuses, status)
}

func TestRegisterMultipleProviders(t *testing.T) {
	first := &recordingLatency{}
	second := &recordingLatency{}
	firstResult := &recordingResult{}
	secondResult := &recordingResult{}

	Register(RegisterOpts{
		RequestLatency: first,
		RequestResult:  firstResult,
	})
	Register(RegisterOpts{
		RequestLatency: second,
		RequestResult:  secondResult,
	})

	RequestLatency.Observe(context.Background(), "GET", url.URL{}, time.Second)
	RequestResult.Increment(context.Background(), "200", "GET", "example.com")

	for i, r := range []*recordingLatency{first, second} {
		if got := r.calls.Load(); got != 1 {
			t.Errorf("latency provider %d observed %d calls, want 1", i, got)
		}
	}
	for i, r := range []*recordingResult{firstResult, secondResult} {
		if got := r.calls.Load(); got != 1 {
			t.Errorf("result provider %d observed %d calls, want 1", i, got)
		}
	}
}

func TestRegisterNilMetricsSkipped(t *testing.T) {
	latency := &recordingLatency{}
	Register(RegisterOpts{RequestLatency: latency})
	Register(RegisterOpts{})

	RequestLatency.Observe(context.Background(), "GET", url.URL{}, time.Second)
	if got := latency.calls.Load(); got != 1 {
		t.Errorf("latency provider observed %d calls, want 1", got)
	}
}

func TestExecPluginPolicyCallsRegistration(t *testing.T) {
	policy := &recordingPolicyCalls{}
	calls := &recordingCalls{}
	Register(RegisterOpts{
		ExecPluginCalls:       calls,
		ExecPluginPolicyCalls: policy,
	})

	ExecPluginPolicyCalls.Increment("allowed")

	policy.mu.Lock()
	defer policy.mu.Unlock()
	if len(policy.statuses) != 1 || policy.statuses[0] != "allowed" {
		t.Errorf("policy provider recorded %v, want [allowed]", policy.statuses)
	}
	if got := calls.calls.Load(); got != 0 {
		t.Errorf("calls provider observed %d calls, want 0", got)
	}
}

func TestEnsureRegisteredRunsAllRegisterFns(t *testing.T) {
	var first, second, third atomic.Int64
	Register(RegisterOpts{RegisterFn: func() { first.Add(1) }})
	Register(RegisterOpts{RegisterFn: func() { second.Add(1) }})

	EnsureRegistered()
	EnsureRegistered()
	if got := first.Load(); got != 1 {
		t.Errorf("first RegisterFn ran %d times, want 1", got)
	}
	if got := second.Load(); got != 1 {
		t.Errorf("second RegisterFn ran %d times, want 1", got)
	}

	Register(RegisterOpts{RegisterFn: func() { third.Add(1) }})
	EnsureRegistered()
	EnsureRegistered()
	if got := third.Load(); got != 1 {
		t.Errorf("third RegisterFn ran %d times, want 1", got)
	}
	if got := first.Load(); got != 1 {
		t.Errorf("first RegisterFn ran %d times after re-invocation, want 1", got)
	}
}

func TestConcurrentRegisterAndObserve(t *testing.T) {
	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					RequestLatency.Observe(context.Background(), "GET", url.URL{}, time.Second)
					RequestResult.Increment(context.Background(), "200", "GET", "example.com")
					EnsureRegistered()
				}
			}
		}()
	}

	providers := make([]*recordingLatency, 20)
	for i := range providers {
		providers[i] = &recordingLatency{}
		Register(RegisterOpts{
			RequestLatency: providers[i],
			RegisterFn:     func() {},
		})
	}
	close(stop)
	wg.Wait()

	RequestLatency.Observe(context.Background(), "GET", url.URL{}, time.Second)
	for i, r := range providers {
		if got := r.calls.Load(); got < 1 {
			t.Errorf("latency provider %d observed %d calls, want at least 1", i, got)
		}
	}
}
