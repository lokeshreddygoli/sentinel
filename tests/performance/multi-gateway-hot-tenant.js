import { envConfig, hitGateway, provisionScenario } from './common.js';

const cfg = envConfig();
const STRICT_QUOTA = 200;

export const options = {
  scenarios: {
    hot_tenant_writers: {
      executor: 'shared-iterations',
      vus: 30,
      iterations: 600,
      maxDuration: '45s',
    },
  },
  thresholds: {
    sentinel_unexpected_errors: ['count==0'],
    [`sentinel_allowed_200`]: [`count<=${STRICT_QUOTA}`, 'count>0'],
    sentinel_denied_429: ['count>=400'],
  },
};

export function setup() {
  return provisionScenario(cfg, 'hot-tenant', 5000, 500, STRICT_QUOTA, 120, 'STRICT');
}

export default function (data) {
  const gwUrl = cfg.gatewayUrls[(__VU + __ITER) % cfg.gatewayUrls.length];
  hitGateway(gwUrl, data.accessToken, `${__VU}-${__ITER}`);
}
