/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.transport.grpc.testkit;

import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.util.Objects;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * Client interceptor that rewrites or removes handshake metadata ({@link TransportMethods#APP_NAME}
 * and {@link TransportMethods#INSTANCE_ID}) before a call reaches the Worker's {@code TenantGate}.
 *
 * <p>Register this interceptor closer to the transport than
 * {@code MetadataUtils.newAttachHeadersInterceptor} (that is, earlier in
 * {@code ManagedChannelBuilder#intercept} order) so its mutation runs after default headers are
 * attached.
 */
public final class HandshakeFaultInterceptor implements ClientInterceptor {

  private final Consumer<Metadata> mutator;

  private HandshakeFaultInterceptor(Consumer<Metadata> mutator) {
    this.mutator = Objects.requireNonNull(mutator, "mutator must not be null");
  }

  /**
   * Discards both handshake headers and writes each non-{@code null} replacement.
   *
   * @param appName    tenant value to send, or {@code null} to omit {@link TransportMethods#APP_NAME}
   * @param instanceId instance id to send, or {@code null} to omit {@link TransportMethods#INSTANCE_ID}
   * @return an interceptor applying the override
   */
  public static HandshakeFaultInterceptor override(@Nullable String appName, @Nullable String instanceId) {
    return new HandshakeFaultInterceptor(headers -> {
      headers.discardAll(TransportMethods.APP_NAME);
      headers.discardAll(TransportMethods.INSTANCE_ID);
      if (appName != null) {
        headers.put(TransportMethods.APP_NAME, appName);
      }
      if (instanceId != null) {
        headers.put(TransportMethods.INSTANCE_ID, instanceId);
      }
    });
  }

  /** Strips {@link TransportMethods#APP_NAME} while leaving all other headers untouched. */
  public static HandshakeFaultInterceptor missingAppName() {
    return new HandshakeFaultInterceptor(headers -> headers.discardAll(TransportMethods.APP_NAME));
  }

  /** Strips {@link TransportMethods#GROUP} while leaving all other headers untouched. */
  public static HandshakeFaultInterceptor missingGroup() {
    return new HandshakeFaultInterceptor(headers -> headers.discardAll(TransportMethods.GROUP));
  }

  /** Replaces {@link TransportMethods#GROUP} with {@code group} while preserving other headers. */
  public static HandshakeFaultInterceptor wrongGroup(String group) {
    Objects.requireNonNull(group, "group must not be null");
    return new HandshakeFaultInterceptor(headers -> {
      headers.discardAll(TransportMethods.GROUP);
      headers.put(TransportMethods.GROUP, group);
    });
  }

  /** Strips {@link TransportMethods#INSTANCE_ID} while leaving all other headers untouched. */
  public static HandshakeFaultInterceptor missingInstanceId() {
    return new HandshakeFaultInterceptor(headers -> headers.discardAll(TransportMethods.INSTANCE_ID));
  }

  /** Replaces {@link TransportMethods#APP_NAME} with {@code tenant} while preserving other headers. */
  public static HandshakeFaultInterceptor wrongTenant(String tenant) {
    Objects.requireNonNull(tenant, "tenant must not be null");
    return new HandshakeFaultInterceptor(headers -> {
      headers.discardAll(TransportMethods.APP_NAME);
      headers.put(TransportMethods.APP_NAME, tenant);
    });
  }

  /** Replaces {@link TransportMethods#INSTANCE_ID} with a blank value while preserving other headers. */
  public static HandshakeFaultInterceptor blankInstanceId() {
    return new HandshakeFaultInterceptor(headers -> {
      headers.discardAll(TransportMethods.INSTANCE_ID);
      headers.put(TransportMethods.INSTANCE_ID, " ");
    });
  }

  /** Applies {@code mutator} to each outbound call's metadata immediately before {@code start}. */
  public static HandshakeFaultInterceptor mutating(Consumer<Metadata> mutator) {
    return new HandshakeFaultInterceptor(mutator);
  }

  @Override
  public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
    MethodDescriptor<ReqT, RespT> method,
    CallOptions callOptions,
    Channel next
  ) {
    return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
      @Override
      public void start(Listener<RespT> responseListener, Metadata headers) {
        mutator.accept(headers);
        super.start(responseListener, headers);
      }
    };
  }
}
