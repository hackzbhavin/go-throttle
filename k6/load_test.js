// k6 load test — three concurrent entities
// entity_a: normal traffic  (~50 req/s)
// entity_b: normal traffic  (~50 req/s)
// entity_c: bad actor       (~500 req/s, should get 429s)
//
// expected: entity_a and entity_b never see a 429

import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  scenarios: {
    normal_a: {
      executor: 'constant-arrival-rate',
      rate: 50,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 10,
      env: { ENTITY: 'entity_a' },
    },
    normal_b: {
      executor: 'constant-arrival-rate',
      rate: 50,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 10,
      env: { ENTITY: 'entity_b' },
    },
    bad_actor: {
      executor: 'constant-arrival-rate',
      rate: 500,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 50,
      env: { ENTITY: 'entity_c' },
    },
  },
  thresholds: {
    // entity_a and entity_b must have 0% error rate
    'http_req_failed{entity:entity_a}': ['rate==0'],
    'http_req_failed{entity:entity_b}': ['rate==0'],
    // entity_c will get throttled — that's the point
    'http_req_duration{entity:entity_c}': ['p(95)<200'],
  },
};

export default function () {
  const entity = __ENV.ENTITY;
  const res = http.get('http://localhost:8080/api/data', {
    headers: { 'X-Entity-ID': entity },
    tags: { entity },
  });

  check(res, {
    'status is 200 or 429': (r) => r.status === 200 || r.status === 429,
  });

  sleep(0.001);
}
