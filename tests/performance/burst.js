import { envConfig, hitGateway, provisionScenario } from './common.js';

const cfg = envConfig();

export const options = {
  stages: [
    { duration: '10s', target: 50 },
    { duration: '15s', target: 500 },
    { duration: '10s', target: 500 },
    { duration: '10s', target: 50 },
  ],
  thresholds: {
    http_req_duration: ['p(99)<120'],
    sentinel_unexpected_errors: ['count==0'],
    sentinel_denied_429: ['count>0'],
  },
};

export function setup() {
  return provisionScenario(cfg, 'burst', 150, 250, 2500, 120, 'STRICT');
}

export default function (data) {
  hitGateway(cfg.gatewayUrl, data.accessToken, `${__VU}-${__ITER}`);
}
