import http from 'k6/http';
import encoding from 'k6/encoding';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

export const allowedRequests = new Counter('sentinel_allowed_200');
export const rateLimitedRequests = new Counter('sentinel_denied_429');
export const unexpectedErrors = new Counter('sentinel_unexpected_errors');
export const allowedDurationMs = new Trend('sentinel_allowed_duration_ms', true);
export const rateLimitedDurationMs = new Trend('sentinel_denied_429_duration_ms', true);
export const upstreamSuccessRate = new Rate('sentinel_upstream_success_rate');

export function envConfig() {
  return {
    arbiterUrl: __ENV.ARBITER_URL || 'http://localhost:8080',
    gatewayUrl: __ENV.GATEWAY_URL || 'http://localhost:8081',
    gatewayUrls: (__ENV.GATEWAY_URLS || 'http://localhost:8081,http://localhost:8082,http://localhost:8083')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    adminUser: __ENV.ADMIN_USER || 'sentinel-admin',
    adminPass: __ENV.ADMIN_PASS || 'dev-only-admin-secret',
    upstreamTarget: __ENV.UPSTREAM_TARGET_URL || 'http://upstream:8085',
  };
}

export function provisionScenario(cfg, name, rps, burst, quotaLimit, windowSeconds, mode) {
  const basicAdmin = encoding.b64encode(`${cfg.adminUser}:${cfg.adminPass}`);
  const headers = {
    Authorization: `Basic ${basicAdmin}`,
    'Content-Type': 'application/json',
  };

  const tenantRes = http.post(
    `${cfg.arbiterUrl}/api/v1/tenants`,
    JSON.stringify({ name: `k6-${name}-${Date.now()}` }),
    { headers },
  );
  if (tenantRes.status !== 201 && tenantRes.status !== 200) {
    throw new Error(`Tenant creation failed (${tenantRes.status}): ${tenantRes.body}`);
  }
  const tenantId = tenantRes.json('id');

  const routeRes = http.post(
    `${cfg.arbiterUrl}/api/v1/tenants/${tenantId}/routes`,
    JSON.stringify({
      name: `k6-route-${name}`,
      method: 'GET',
      pathPattern: '/api/v1/perf/*',
      upstreamUrl: cfg.upstreamTarget,
      priority: 10,
      enabled: true,
    }),
    { headers },
  );
  if (routeRes.status !== 201 && routeRes.status !== 200) {
    throw new Error(`Route creation failed (${routeRes.status}): ${routeRes.body}`);
  }
  const routeId = routeRes.json('id');

  const policyRes = http.post(
    `${cfg.arbiterUrl}/api/v1/tenants/${tenantId}/policies`,
    JSON.stringify({
      routeId,
      name: `k6-policy-${name}`,
      requestsPerSecond: rps,
      burstCapacity: burst,
      quotaLimit,
      quotaWindowSeconds: windowSeconds,
      enforcementMode: mode,
      requestCost: 1,
      priority: 10,
      enabled: true,
    }),
    { headers },
  );
  if (policyRes.status !== 201 && policyRes.status !== 200) {
    throw new Error(`Policy creation failed (${policyRes.status}): ${policyRes.body}`);
  }

  const clientRes = http.post(
    `${cfg.arbiterUrl}/api/v1/tenants/${tenantId}/clients`,
    JSON.stringify({ clientName: `k6-client-${name}`, scopes: 'api:read' }),
    { headers },
  );
  if (clientRes.status !== 201 && clientRes.status !== 200) {
    throw new Error(`Client provisioning failed (${clientRes.status}): ${clientRes.body}`);
  }

  const clientId = clientRes.json('client.clientId');
  const clientSecret = clientRes.json('plainClientSecret');
  const basicClient = encoding.b64encode(`${clientId}:${clientSecret}`);
  const tokRes = http.post(
    `${cfg.arbiterUrl}/oauth2/token`,
    'grant_type=client_credentials&scope=api:read',
    {
      headers: {
        Authorization: `Basic ${basicClient}`,
        'Content-Type': 'application/x-www-form-urlencoded',
      },
    },
  );
  if (tokRes.status !== 200) {
    throw new Error(`OAuth2 token issuance failed (${tokRes.status}): ${tokRes.body}`);
  }
  const accessToken = tokRes.json('access_token');

  // Allow policy stream propagation before VU storm begins.
  sleep(1.5);
  return { tenantId, routeId, policyId: policyRes.json('id'), quotaLimit, accessToken };
}

export function hitGateway(url, accessToken, id) {
  const res = http.get(`${url}/api/v1/perf/${id}`, {
    headers: { Authorization: `Bearer ${accessToken}` },
    tags: { name: `${url}/api/v1/perf/:id` },
  });
  if (res.status === 200) {
    allowedRequests.add(1);
    allowedDurationMs.add(res.timings.duration);
    upstreamSuccessRate.add(true);
  } else if (res.status === 429) {
    rateLimitedRequests.add(1);
    rateLimitedDurationMs.add(res.timings.duration);
    upstreamSuccessRate.add(false);
  } else {
    unexpectedErrors.add(1);
    upstreamSuccessRate.add(false);
  }
  check(res, {
    'status is 200 or 429': (r) => r.status === 200 || r.status === 429,
    'has X-RateLimit-Limit header': (r) => Boolean(r.headers['X-Ratelimit-Limit'] || r.headers['X-RateLimit-Limit']),
  });
  return res;
}
