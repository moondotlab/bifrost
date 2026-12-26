package usergate

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

type quotaDecision uint8

const (
	quotaDecisionAllowed quotaDecision = iota
	quotaDecisionRPMExceeded
	quotaDecisionTPMExceeded
	quotaDecisionInsufficientBalance
	quotaDecisionModelDenied
	quotaDecisionRelayDenied
	quotaDecisionFailOpen
	quotaDecisionError
)

type quotaCounters struct {
	allowed         prometheus.Counter
	rpmExceeded     prometheus.Counter
	tpmExceeded     prometheus.Counter
	insufficientBal prometheus.Counter
	modelDenied     prometheus.Counter
	relayDenied     prometheus.Counter
	failOpen        prometheus.Counter
	errCount        prometheus.Counter
}

func bindQuotaCounters(vec *prometheus.CounterVec, surface string) quotaCounters {
	return quotaCounters{
		allowed:         vec.WithLabelValues(surface, "allowed"),
		rpmExceeded:     vec.WithLabelValues(surface, DenyReasonRPMExceeded),
		tpmExceeded:     vec.WithLabelValues(surface, DenyReasonTPMExceeded),
		insufficientBal: vec.WithLabelValues(surface, DenyReasonInsufficientBalance),
		modelDenied:     vec.WithLabelValues(surface, "model_denied"),
		relayDenied:     vec.WithLabelValues(surface, "relay_denied"),
		failOpen:        vec.WithLabelValues(surface, "fail_open"),
		errCount:        vec.WithLabelValues(surface, "error"),
	}
}

func (q *quotaCounters) inc(d quotaDecision) {
	switch d {
	case quotaDecisionAllowed:
		q.allowed.Inc()
	case quotaDecisionRPMExceeded:
		q.rpmExceeded.Inc()
	case quotaDecisionTPMExceeded:
		q.tpmExceeded.Inc()
	case quotaDecisionInsufficientBalance:
		q.insufficientBal.Inc()
	case quotaDecisionModelDenied:
		q.modelDenied.Inc()
	case quotaDecisionRelayDenied:
		q.relayDenied.Inc()
	case quotaDecisionFailOpen:
		q.failOpen.Inc()
	case quotaDecisionError:
		q.errCount.Inc()
	}
}

// metricHandles is an immutable snapshot of pre-bound Prometheus counters swapped
// atomically on registration/reload so hot-path increments are lock-free and 0-alloc.
type metricHandles struct {
	authJWTOK              prometheus.Counter
	authJWTUnauthorized    prometheus.Counter
	authAPIKeyOK           prometheus.Counter
	authAPIKeyUnauthorized prometheus.Counter
	authAPIKeyError        prometheus.Counter
	authNoneUnauthorized   prometheus.Counter

	cacheHit     prometheus.Counter
	cacheNegHit  prometheus.Counter
	cacheMiss    prometheus.Counter
	cacheL2Hit   prometheus.Counter
	cacheL2Miss  prometheus.Counter
	cacheL2Error prometheus.Counter

	quotaHTTP quotaCounters
	quotaRT   quotaCounters

	settleOK        prometheus.Counter
	settleDropped   prometheus.Counter
	settleFailed    prometheus.Counter
	settleUnmatched prometheus.Counter

	usageEnqueued prometheus.Counter
	usageDropped  prometheus.Counter
}

// userGateMetrics holds low-cardinality Prometheus counters for usergate.
// Labels never include unbounded identifiers such as user_id, request_id, or api_key.
type userGateMetrics struct {
	mu                  sync.Mutex
	authTotal           *prometheus.CounterVec
	apiKeyCacheTotal    *prometheus.CounterVec
	quotaDecisionsTotal *prometheus.CounterVec
	settlementsTotal    *prometheus.CounterVec
	usageEventsTotal    *prometheus.CounterVec
	handles             atomic.Pointer[metricHandles]
}

func newUserGateMetrics() *userGateMetrics {
	m := &userGateMetrics{
		authTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bifrost_usergate_auth_total",
			Help: "Total authentication attempts handled by usergate, partitioned by method and result.",
		}, []string{"method", "result"}),
		apiKeyCacheTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bifrost_usergate_apikey_cache_total",
			Help: "Total API key L1/L2 cache lookups performed by usergate.",
		}, []string{"result"}),
		quotaDecisionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bifrost_usergate_quota_decisions_total",
			Help: "Total quota and model-allowlist admission decisions made by usergate.",
		}, []string{"surface", "result"}),
		settlementsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bifrost_usergate_settlements_total",
			Help: "Total asynchronous balance/TPM settlement outcomes in usergate.",
		}, []string{"result"}),
		usageEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bifrost_usergate_usage_events_total",
			Help: "Total compact usage events enqueued or dropped by usergate.",
		}, []string{"result"}),
	}
	m.handles.Store(m.buildHandles(m.authTotal, m.apiKeyCacheTotal, m.quotaDecisionsTotal, m.settlementsTotal, m.usageEventsTotal))
	return m
}

func (*userGateMetrics) buildHandles(
	authTotal, apiKeyCacheTotal, quotaDecisionsTotal, settlementsTotal, usageEventsTotal *prometheus.CounterVec,
) *metricHandles {
	return &metricHandles{
		authJWTOK:              authTotal.WithLabelValues("jwt", "ok"),
		authJWTUnauthorized:    authTotal.WithLabelValues("jwt", "unauthorized"),
		authAPIKeyOK:           authTotal.WithLabelValues("apikey", "ok"),
		authAPIKeyUnauthorized: authTotal.WithLabelValues("apikey", "unauthorized"),
		authAPIKeyError:        authTotal.WithLabelValues("apikey", "error"),
		authNoneUnauthorized:   authTotal.WithLabelValues("none", "unauthorized"),

		cacheHit:     apiKeyCacheTotal.WithLabelValues("hit"),
		cacheNegHit:  apiKeyCacheTotal.WithLabelValues("neg_hit"),
		cacheMiss:    apiKeyCacheTotal.WithLabelValues("miss"),
		cacheL2Hit:   apiKeyCacheTotal.WithLabelValues("l2_hit"),
		cacheL2Miss:  apiKeyCacheTotal.WithLabelValues("l2_miss"),
		cacheL2Error: apiKeyCacheTotal.WithLabelValues("l2_error"),

		quotaHTTP: bindQuotaCounters(quotaDecisionsTotal, "http"),
		quotaRT:   bindQuotaCounters(quotaDecisionsTotal, "realtime"),

		settleOK:        settlementsTotal.WithLabelValues("ok"),
		settleDropped:   settlementsTotal.WithLabelValues("dropped"),
		settleFailed:    settlementsTotal.WithLabelValues("failed"),
		settleUnmatched: settlementsTotal.WithLabelValues("unmatched"),

		usageEnqueued: usageEventsTotal.WithLabelValues("enqueued"),
		usageDropped:  usageEventsTotal.WithLabelValues("dropped"),
	}
}

func (m *userGateMetrics) load() *metricHandles {
	if m == nil {
		return nil
	}
	return m.handles.Load()
}

func registerCounterVec(reg prometheus.Registerer, vec *prometheus.CounterVec) (*prometheus.CounterVec, error) {
	if err := reg.Register(vec); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return nil, fmt.Errorf("usergate: existing prometheus collector has unexpected type %T", are.ExistingCollector)
			}
			return existing, nil
		}
		return nil, err
	}
	return vec, nil
}

// register registers all usergate collectors onto reg atomically: all five
// registrations succeed before vector pointers and the pre-bound handle bundle
// are swapped. Already-registered vectors are reused.
func (m *userGateMetrics) register(reg prometheus.Registerer) error {
	if reg == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	authVec, err := registerCounterVec(reg, m.authTotal)
	if err != nil {
		return err
	}
	cacheVec, err := registerCounterVec(reg, m.apiKeyCacheTotal)
	if err != nil {
		return err
	}
	quotaVec, err := registerCounterVec(reg, m.quotaDecisionsTotal)
	if err != nil {
		return err
	}
	settleVec, err := registerCounterVec(reg, m.settlementsTotal)
	if err != nil {
		return err
	}
	usageVec, err := registerCounterVec(reg, m.usageEventsTotal)
	if err != nil {
		return err
	}

	m.authTotal = authVec
	m.apiKeyCacheTotal = cacheVec
	m.quotaDecisionsTotal = quotaVec
	m.settlementsTotal = settleVec
	m.usageEventsTotal = usageVec
	m.handles.Store(m.buildHandles(authVec, cacheVec, quotaVec, settleVec, usageVec))
	return nil
}

func (m *userGateMetrics) incQuotaDecision(isRealtime bool, d quotaDecision) {
	h := m.load()
	if h == nil {
		return
	}
	if isRealtime {
		h.quotaRT.inc(d)
	} else {
		h.quotaHTTP.inc(d)
	}
}

// RegisterMetrics registers usergate's low-cardinality Prometheus metrics onto reg.
// Safe to call concurrently with live traffic and across telemetry reloads;
// already-registered collectors are reused.
func (p *UserGatePlugin) RegisterMetrics(reg prometheus.Registerer) error {
	if p == nil || p.metrics == nil || reg == nil {
		return nil
	}
	return p.metrics.register(reg)
}
