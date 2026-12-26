// Companion k6 load test for Bifrost (100k -> 10M users).
// Usage:
//   k6 run -e TARGET_URL=http://127.0.0.1:8080/v1/chat/completions \
//     -e API_KEY=sk-ug-load-0 -e MODEL=openai/gpt-4o-mini \
//     -e VUS=200 -e DURATION=60s tests/loadtest/k6/bifrost-scale.js
import http from 'k6/http';
import { check } from 'k6';
import { Rate } from 'k6/metrics';

const unexpectedErrors = new Rate('bifrost_unexpected_errors');

export const options = {
  vus: Number(__ENV.VUS || 100),
  duration: __ENV.DURATION || '60s',
  thresholds: {
    bifrost_unexpected_errors: ['rate<0.01'],
    http_req_duration: ['p(99)<2000'],
  },
};

const TARGET_URL = __ENV.TARGET_URL || 'http://127.0.0.1:8080/v1/chat/completions';
const API_KEY = __ENV.API_KEY || 'sk-ug-load-0';
const AUTH_HEADER = __ENV.JWT ? `Bearer ${__ENV.JWT}` : '';
const MODEL = __ENV.MODEL || 'openai/gpt-4o-mini';
const invalidAuthCallback = http.expectedStatuses(401);

const unaryPayload = JSON.stringify({
  model: MODEL,
  stream: false,
  messages: [{ role: 'user', content: 'ping' }],
});

const ssePayload = JSON.stringify({
  model: MODEL,
  stream: true,
  messages: [{ role: 'user', content: 'ping' }],
});

export default function () {
  const roll = Math.random();

  // 5% invalid-credential flood to verify cheap 401 shedding
  if (roll >= 0.95) {
    const res = http.post(TARGET_URL, unaryPayload, {
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': 'sk-invalid-probe',
      },
      responseCallback: invalidAuthCallback,
    });
    const ok = check(res, { 'shed 401': (r) => r.status === 401 });
    unexpectedErrors.add(!ok);
    return;
  }

  const headers = { 'Content-Type': 'application/json' };
  if (AUTH_HEADER) {
    headers.Authorization = AUTH_HEADER;
  } else {
    headers['x-api-key'] = API_KEY;
  }

  const isSSE = roll < 0.6;
  const res = http.post(TARGET_URL, isSSE ? ssePayload : unaryPayload, { headers });
  const ok = check(res, {
    'status 200': (r) => r.status === 200,
    'sse done': (r) => !isSSE || (r.body && r.body.includes('[DONE]')),
  });
  unexpectedErrors.add(!ok);
}
