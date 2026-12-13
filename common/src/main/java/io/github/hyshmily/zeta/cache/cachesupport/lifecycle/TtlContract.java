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
package io.github.hyshmily.zeta.cache.cachesupport.lifecycle;

/**
 * The lifetime baseline one pattern declares for its cold path.
 *
 * <p>A contract is a property of a pattern, not of a value: every entry of {@code quotes} shares one
 * hard and soft baseline. The registry records declarations and resolves them against the live
 * global configuration, so a prewarm, a renewal and a peer value write can construct an entry under
 * the lifetime the application declared instead of the deployment default.
 *
 * <p><b>The cold path, not the call path.</b> An entry created by a call takes the annotation's own
 * {@code hardTtl}/{@code softTtl}, which may be a per-call expression the registry cannot see. This
 * contract is what the paths without an invocation store under; a pattern whose two declarations
 * disagree makes one key live differently depending on who wrote it, so declare one value when that
 * matters.
 *
 * @param hardTtlMs the resolved normal hard TTL (positive, or {@link Long#MAX_VALUE})
 * @param softTtlMs the resolved normal soft TTL ({@code 0} = disabled)
 */
public record TtlContract(long hardTtlMs, long softTtlMs) {}
