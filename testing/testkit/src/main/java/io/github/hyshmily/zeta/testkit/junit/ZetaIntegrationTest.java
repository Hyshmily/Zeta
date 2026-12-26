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
package io.github.hyshmily.zeta.testkit.junit;

import io.github.hyshmily.zeta.testkit.diag.DiagnosticsExtension;
import io.github.hyshmily.zeta.testkit.hygiene.ScopedThreadLeakExtension;
import io.github.hyshmily.zeta.testkit.hygiene.UncaughtExceptionExtension;
import java.lang.annotation.ElementType;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.ResourceLockTarget;

/** Marks concurrent-safe integration tests with scoped cleanup and diagnostics. */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Inherited
@Tag("integration")
@Execution(ExecutionMode.CONCURRENT)
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ, target = ResourceLockTarget.CHILDREN)
@ResourceLock(value = ZetaLocks.GLOBAL_THREADS, mode = ResourceAccessMode.READ, target = ResourceLockTarget.CHILDREN)
@ExtendWith({ ScopedThreadLeakExtension.class, UncaughtExceptionExtension.class, DiagnosticsExtension.class })
public @interface ZetaIntegrationTest {}
