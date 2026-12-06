import { envConfig, hitGateway, provisionScenario } from './common.js';

const cfg = envConfig();

export const options = {
  scenarios: {
    sustained_traffic: {
      executor: 'constant-arrival-rate',
      rate: 200,
      timeUnit: '1s',
      duration: '60s',
      preAllocatedVUs: 40,
      maxVUs: 120,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<25', 'p(99)<75'],
    sentinel_unexpected_errors: ['count==0'],
  },
};

export function setup() {
  return provisionScenario(cfg, 'sustained', 5000, 1000, 100000, 300, 'BOUNDED_5');
}

export default function (data) {
  hitGateway(cfg.gatewayUrl, data.accessToken, `${__VU}-${__ITER}`);
}
