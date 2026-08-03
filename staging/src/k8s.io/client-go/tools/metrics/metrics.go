/*
Copyright 2015 The Kubernetes Authors.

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

// Package metrics provides abstractions for registering which metrics
// to record.
package metrics

import (
	"context"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

var (
	registerLock sync.Mutex
	// registerFns holds the callbacks installed via RegisterOpts.RegisterFn,
	// each invoked exactly once before any rest client is constructed. Adapter
	// packages (e.g. k8s.io/component-base/metrics/prometheus/restclient)
	// install their callback in their init() so that the actual registration
	// with legacyregistry — and the metric Create() that reads
	// feature-gate-derived options like NativeHistograms — happens at
	// runtime rather than at init() time. See EnsureRegistered for the
	// caller-side contract.
	registerFns atomic.Pointer[[]*registerFn]
)

type registerFn struct {
	once sync.Once
	fn   func()
}

// EnsureRegistered invokes each callback installed via RegisterOpts.RegisterFn (if
// any) exactly once. Callers should treat it as idempotent; subsequent calls are
// effectively free.
//
// New public constructors or entry points for packages in client-go that create
// a REST client, HTTP transport, or credential provider should invoke EnsureRegistered()
// at the very beginning of the function. Adapter Observe methods
// also call EnsureRegistered(), so no observations are lost if a constructor
// forgets to invoke it, but if invoked, the entrypoint call shifts registration from
// "first-observation" to "first client construction", meaning the metric
// series is visible to Promteheus scrapes from process startup rather than
// appearing only after the first request.
func EnsureRegistered() {
	if p := registerFns.Load(); p != nil {
		for _, r := range *p {
			r.once.Do(r.fn)
		}
	}
}

// DurationMetric is a measurement of some amount of time.
type DurationMetric interface {
	Observe(duration time.Duration)
}

// ExpiryMetric sets some time of expiry. If nil, assume not relevant.
type ExpiryMetric interface {
	Set(expiry *time.Time)
}

// LatencyMetric observes client latency partitioned by verb and url.
type LatencyMetric interface {
	Observe(ctx context.Context, verb string, u url.URL, latency time.Duration)
}

type ResolverLatencyMetric interface {
	Observe(ctx context.Context, host string, latency time.Duration)
}

// SizeMetric observes client response size partitioned by verb and host.
type SizeMetric interface {
	Observe(ctx context.Context, verb string, host string, size float64)
}

// ResultMetric counts response codes partitioned by method and host.
type ResultMetric interface {
	Increment(ctx context.Context, code string, method string, host string)
}

// CallsMetric counts calls that take place for a specific exec plugin.
type CallsMetric interface {
	// Increment increments a counter per exitCode and callStatus.
	Increment(exitCode int, callStatus string)
}

// CallsMetric counts the success or failure of execution for exec plugins.
type PolicyCallsMetric interface {
	// Increment increments a counter per status { "allowed", "denied" }
	Increment(status string)
}

// RetryMetric counts the number of retries sent to the server
// partitioned by code, method, and host.
type RetryMetric interface {
	IncrementRetry(ctx context.Context, code string, method string, host string)
}

// TransportCacheMetric shows the number of entries in the internal transport cache
type TransportCacheMetric interface {
	Observe(value int)
}

// TransportCreateCallsMetric counts the number of times a transport is created
// partitioned by the result of the cache: hit, miss, miss-gc, uncacheable
type TransportCreateCallsMetric interface {
	Increment(result string)
}

// TransportCAReloadsMetric counts the number of times a CA reload is attempted,
// partitioned by the result and reason.
type TransportCAReloadsMetric interface {
	Increment(result, reason string)
}

// TransportCertRotationGCCallsMetric counts the number of times a cert rotation
// goroutine cancel func is called via GC cleanup.
type TransportCertRotationGCCallsMetric interface {
	Increment()
}

// TransportCacheGCCallsMetric counts the number of times a GC cleanup
// attempts to delete a cache entry, partitioned by the result: deleted, skipped.
type TransportCacheGCCallsMetric interface {
	Increment(result string)
}

var (
	clientCertExpiry             = &expiryMulticaster{}
	clientCertRotationAge        = &durationMulticaster{}
	requestLatency               = &latencyMulticaster{}
	resolverLatency              = &resolverLatencyMulticaster{}
	requestSize                  = &sizeMulticaster{}
	responseSize                 = &sizeMulticaster{}
	rateLimiterLatency           = &latencyMulticaster{}
	requestResult                = &resultMulticaster{}
	execPluginCalls              = &callsMulticaster{}
	execPluginPolicyCalls        = &policyCallsMulticaster{}
	requestRetry                 = &retryMulticaster{}
	transportCacheEntries        = &transportCacheMulticaster{}
	transportCreateCalls         = &transportCreateCallsMulticaster{}
	transportCAReloads           = &transportCAReloadsMulticaster{}
	transportCertRotationGCCalls = &transportCertRotationGCCallsMulticaster{}
	transportCacheGCCalls        = &transportCacheGCCallsMulticaster{}
)

var (
	// ClientCertExpiry is the expiry time of a client certificate
	ClientCertExpiry ExpiryMetric = clientCertExpiry
	// ClientCertRotationAge is the age of a certificate that has just been rotated.
	ClientCertRotationAge DurationMetric = clientCertRotationAge
	// RequestLatency is the latency metric that rest clients will update.
	RequestLatency LatencyMetric = requestLatency
	// ResolverLatency is the latency metric that DNS resolver will update
	ResolverLatency ResolverLatencyMetric = resolverLatency
	// RequestSize is the request size metric that rest clients will update.
	RequestSize SizeMetric = requestSize
	// ResponseSize is the response size metric that rest clients will update.
	ResponseSize SizeMetric = responseSize
	// RateLimiterLatency is the client side rate limiter latency metric.
	RateLimiterLatency LatencyMetric = rateLimiterLatency
	// RequestResult is the result metric that rest clients will update.
	RequestResult ResultMetric = requestResult
	// ExecPluginCalls is the number of calls made to an exec plugin, partitioned by
	// exit code and call status.
	ExecPluginCalls CallsMetric = execPluginCalls
	// ExecPluginPolicyCalls is the number of plugin policy check calls, partitioned
	// by {"allowed", "denied"}
	ExecPluginPolicyCalls PolicyCallsMetric = execPluginPolicyCalls
	// RequestRetry is the retry metric that tracks the number of
	// retries sent to the server.
	RequestRetry RetryMetric = requestRetry
	// TransportCacheEntries is the metric that tracks the number of entries in the
	// internal transport cache.
	TransportCacheEntries TransportCacheMetric = transportCacheEntries
	// TransportCreateCalls is the metric that counts the number of times a new transport
	// is created
	TransportCreateCalls TransportCreateCallsMetric = transportCreateCalls
	// TransportCAReloads is the metric that counts the number of times a CA reload is attempted
	TransportCAReloads TransportCAReloadsMetric = transportCAReloads
	// TransportCertRotationGCCalls counts the number of times a cert rotation goroutine
	// cancel func is called via GC cleanup
	TransportCertRotationGCCalls TransportCertRotationGCCallsMetric = transportCertRotationGCCalls
	// TransportCacheGCCalls counts the number of times a GC cleanup attempts
	// to delete a transport cache entry, partitioned by result: deleted, skipped.
	TransportCacheGCCalls TransportCacheGCCallsMetric = transportCacheGCCalls
)

// RegisterOpts contains all the metrics to register. Metrics may be nil.
type RegisterOpts struct {
	ClientCertExpiry             ExpiryMetric
	ClientCertRotationAge        DurationMetric
	RequestLatency               LatencyMetric
	ResolverLatency              ResolverLatencyMetric
	RequestSize                  SizeMetric
	ResponseSize                 SizeMetric
	RateLimiterLatency           LatencyMetric
	RequestResult                ResultMetric
	ExecPluginCalls              CallsMetric
	ExecPluginPolicyCalls        PolicyCallsMetric
	RequestRetry                 RetryMetric
	TransportCacheEntries        TransportCacheMetric
	TransportCreateCalls         TransportCreateCallsMetric
	TransportCAReloads           TransportCAReloadsMetric
	TransportCertRotationGCCalls TransportCertRotationGCCallsMetric
	TransportCacheGCCalls        TransportCacheGCCallsMetric

	// RegisterFn, if non-nil, is invoked exactly once by EnsureRegistered().
	// before the first rest client is constructed. Adapters use this to defer
	// registrations that depend on runtime state (eg., feature gates read my metric
	// Create() without changing the import side contract of the adapter package.)
	RegisterFn func()
}

// Register registers metrics for the rest client to use. It may be
// called multiple times; every non-nil metric in every call is
// registered, and each registered metric receives all observations.
// Callers registering the same underlying metric more than once will
// receive duplicate observations and are responsible for guarding
// against that themselves.
func Register(opts RegisterOpts) {
	registerLock.Lock()
	defer registerLock.Unlock()
	if opts.ClientCertExpiry != nil {
		clientCertExpiry.add(opts.ClientCertExpiry)
	}
	if opts.ClientCertRotationAge != nil {
		clientCertRotationAge.add(opts.ClientCertRotationAge)
	}
	if opts.RequestLatency != nil {
		requestLatency.add(opts.RequestLatency)
	}
	if opts.ResolverLatency != nil {
		resolverLatency.add(opts.ResolverLatency)
	}
	if opts.RequestSize != nil {
		requestSize.add(opts.RequestSize)
	}
	if opts.ResponseSize != nil {
		responseSize.add(opts.ResponseSize)
	}
	if opts.RateLimiterLatency != nil {
		rateLimiterLatency.add(opts.RateLimiterLatency)
	}
	if opts.RequestResult != nil {
		requestResult.add(opts.RequestResult)
	}
	if opts.ExecPluginCalls != nil {
		execPluginCalls.add(opts.ExecPluginCalls)
	}
	if opts.ExecPluginPolicyCalls != nil {
		execPluginPolicyCalls.add(opts.ExecPluginPolicyCalls)
	}
	if opts.RequestRetry != nil {
		requestRetry.add(opts.RequestRetry)
	}
	if opts.TransportCacheEntries != nil {
		transportCacheEntries.add(opts.TransportCacheEntries)
	}
	if opts.TransportCreateCalls != nil {
		transportCreateCalls.add(opts.TransportCreateCalls)
	}
	if opts.TransportCAReloads != nil {
		transportCAReloads.add(opts.TransportCAReloads)
	}
	if opts.TransportCertRotationGCCalls != nil {
		transportCertRotationGCCalls.add(opts.TransportCertRotationGCCalls)
	}
	if opts.TransportCacheGCCalls != nil {
		transportCacheGCCalls.add(opts.TransportCacheGCCalls)
	}
	if opts.RegisterFn != nil {
		var fns []*registerFn
		if p := registerFns.Load(); p != nil {
			fns = append(fns, *p...)
		}
		fns = append(fns, &registerFn{fn: opts.RegisterFn})
		registerFns.Store(&fns)
	}
}

type multicaster[T any] struct {
	impls atomic.Pointer[[]T]
}

func (m *multicaster[T]) add(impl T) {
	var impls []T
	if p := m.impls.Load(); p != nil {
		impls = append(impls, *p...)
	}
	impls = append(impls, impl)
	m.impls.Store(&impls)
}

func (m *multicaster[T]) get() []T {
	if p := m.impls.Load(); p != nil {
		return *p
	}
	return nil
}

type durationMulticaster struct{ multicaster[DurationMetric] }

func (m *durationMulticaster) Observe(duration time.Duration) {
	for _, impl := range m.get() {
		impl.Observe(duration)
	}
}

type expiryMulticaster struct{ multicaster[ExpiryMetric] }

func (m *expiryMulticaster) Set(expiry *time.Time) {
	for _, impl := range m.get() {
		impl.Set(expiry)
	}
}

type latencyMulticaster struct{ multicaster[LatencyMetric] }

func (m *latencyMulticaster) Observe(ctx context.Context, verb string, u url.URL, latency time.Duration) {
	for _, impl := range m.get() {
		impl.Observe(ctx, verb, u, latency)
	}
}

type resolverLatencyMulticaster struct {
	multicaster[ResolverLatencyMetric]
}

func (m *resolverLatencyMulticaster) Observe(ctx context.Context, host string, latency time.Duration) {
	for _, impl := range m.get() {
		impl.Observe(ctx, host, latency)
	}
}

type sizeMulticaster struct{ multicaster[SizeMetric] }

func (m *sizeMulticaster) Observe(ctx context.Context, verb string, host string, size float64) {
	for _, impl := range m.get() {
		impl.Observe(ctx, verb, host, size)
	}
}

type resultMulticaster struct{ multicaster[ResultMetric] }

func (m *resultMulticaster) Increment(ctx context.Context, code string, method string, host string) {
	for _, impl := range m.get() {
		impl.Increment(ctx, code, method, host)
	}
}

type callsMulticaster struct{ multicaster[CallsMetric] }

func (m *callsMulticaster) Increment(exitCode int, callStatus string) {
	for _, impl := range m.get() {
		impl.Increment(exitCode, callStatus)
	}
}

type policyCallsMulticaster struct{ multicaster[PolicyCallsMetric] }

func (m *policyCallsMulticaster) Increment(status string) {
	for _, impl := range m.get() {
		impl.Increment(status)
	}
}

type retryMulticaster struct{ multicaster[RetryMetric] }

func (m *retryMulticaster) IncrementRetry(ctx context.Context, code string, method string, host string) {
	for _, impl := range m.get() {
		impl.IncrementRetry(ctx, code, method, host)
	}
}

type transportCacheMulticaster struct {
	multicaster[TransportCacheMetric]
}

func (m *transportCacheMulticaster) Observe(value int) {
	for _, impl := range m.get() {
		impl.Observe(value)
	}
}

type transportCreateCallsMulticaster struct {
	multicaster[TransportCreateCallsMetric]
}

func (m *transportCreateCallsMulticaster) Increment(result string) {
	for _, impl := range m.get() {
		impl.Increment(result)
	}
}

type transportCAReloadsMulticaster struct {
	multicaster[TransportCAReloadsMetric]
}

func (m *transportCAReloadsMulticaster) Increment(result, reason string) {
	for _, impl := range m.get() {
		impl.Increment(result, reason)
	}
}

type transportCertRotationGCCallsMulticaster struct {
	multicaster[TransportCertRotationGCCallsMetric]
}

func (m *transportCertRotationGCCallsMulticaster) Increment() {
	for _, impl := range m.get() {
		impl.Increment()
	}
}

type transportCacheGCCallsMulticaster struct {
	multicaster[TransportCacheGCCallsMetric]
}

func (m *transportCacheGCCallsMulticaster) Increment(result string) {
	for _, impl := range m.get() {
		impl.Increment(result)
	}
}
