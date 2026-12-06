import { envConfig, hitGateway, provisionScenario } from './common.js';

const cfg = envConfig();

export const options = {
  stages: [
    { duration: '20s', target: 50 },
    { duration: '30s', target: 150 },
    { duration: '30s', target: 300 },
    { duration: '10s', target: 0 },
  ],
  thresholds: {
    http_req_duration: ['p(95)<40', 'p(99)<100'],
    sentinel_unexpected_errors: ['count==0'],
  },
};

export function setup() {
  return provisionScenario(cfg, 'ramp', 5000, 1000, 150000, 300, 'BOUNDED_20');
}

export default function (data) {
  hitGateway(cfg.gatewayUrl, data.accessToken, `${__VU}-${__ITER}`);
}
