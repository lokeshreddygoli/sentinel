package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.common.trace.TraceContext;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/** Propagates W3C traceparent and X-Request-ID across HTTP requests and structured logs. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class TraceCorrelationFilter extends OncePerRequestFilter {

  public static final String TRACE_ID_ATTR = "sentinel.traceId";
  public static final String REQUEST_ID_ATTR = "sentinel.requestId";

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    TraceContext ctx = TraceContext.parseOrNew(request.getHeader("traceparent"));
    String reqId = request.getHeader("X-Request-ID");
    if (reqId == null || reqId.isBlank()) {
      reqId = UUID.randomUUID().toString();
    } else {
      reqId = reqId.replaceAll("[\\r\\n]", "").trim();
    }

    request.setAttribute(TRACE_ID_ATTR, ctx.traceId());
    request.setAttribute(REQUEST_ID_ATTR, reqId);
    MDC.put("trace_id", ctx.traceId());
    MDC.put("span_id", ctx.spanId());
    MDC.put("request_id", reqId);

    response.setHeader("traceparent", ctx.toTraceparent());
    response.setHeader("X-Request-ID", reqId);
    try {
      filterChain.doFilter(request, response);
    } finally {
      MDC.remove("trace_id");
      MDC.remove("span_id");
      MDC.remove("request_id");
    }
  }
}
