package com.sentinel.arbiter.app.grpc;

import com.sentinel.arbiter.common.trace.TraceContext;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

@Component
public class TraceServerInterceptor implements ServerInterceptor {

  private static final Metadata.Key<String> TRACEPARENT_KEY =
      Metadata.Key.of("traceparent", Metadata.ASCII_STRING_MARSHALLER);

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
    TraceContext ctx = TraceContext.parseOrNew(headers.get(TRACEPARENT_KEY));
    MDC.put("trace_id", ctx.traceId());
    MDC.put("span_id", ctx.spanId());

    ServerCall.Listener<ReqT> delegate = next.startCall(call, headers);
    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
      @Override
      public void onMessage(ReqT message) {
        MDC.put("trace_id", ctx.traceId());
        MDC.put("span_id", ctx.spanId());
        try {
          super.onMessage(message);
        } finally {
          MDC.remove("trace_id");
          MDC.remove("span_id");
        }
      }

      @Override
      public void onHalfClose() {
        MDC.put("trace_id", ctx.traceId());
        MDC.put("span_id", ctx.spanId());
        try {
          super.onHalfClose();
        } finally {
          MDC.remove("trace_id");
          MDC.remove("span_id");
        }
      }

      @Override
      public void onComplete() {
        MDC.remove("trace_id");
        MDC.remove("span_id");
        super.onComplete();
      }
    };
  }
}
