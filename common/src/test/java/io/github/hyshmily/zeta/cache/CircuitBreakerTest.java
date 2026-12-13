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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.util.TimeSource;
import java.io.IOException;
import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CircuitBreaker} covering all state transitions,
 * backoff scenarios and the disabled path.
 *
 * <p>Admission is explicit-stamp only: every {@code tryAcquireStamp} result
 * is settled exactly once with its own stamp — batch (one thread, many keys)
 * and nested calls can never cross-consume probes.
 */
class CircuitBreakerTest {

  /** Exception type exercising the direct-interface filter walk: {@code Serializable} is only on this class. */
  @SuppressWarnings("serial")
  private static final class SerializableRuntimeException extends RuntimeException implements Serializable {}

  private ZetaProperties.CircuitBreaker config;
  private CircuitBreaker breaker;

  @BeforeEach
  void setUp() {
    config = new ZetaProperties.CircuitBreaker();
    config.setEnabled(true);
    config.setFailThreshold(0.5);
    config.setRequestVolumeThreshold(2);
    config.setWindowTimeMs(10_000);
    config.setWindowBuckets(10);
    config.setSingleTestIntervalMs(100);
    config.setLogEnabled(false);
    breaker = new CircuitBreaker(config);
  }

  @Test
  void tryAcquireStamp_whenDisabled_shouldReturnDisabled() {
    config.setEnabled(false);
    CircuitBreaker cb = new CircuitBreaker(config);
    assertThat(cb.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_DISABLED);
  }

  @Test
  void tryAcquireStamp_whenClosed_shouldReturnTheEpisodeGeneration() {
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.INITIAL_GENERATION);
  }

  @Test
  void tryAcquireStamp_whenOpenAndNotHalfOpen_shouldReject() throws Exception {
    triggerOpen();
    // Immediately after opening, the half-open interval has not elapsed
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
  }

  @Test
  void tryAcquireStamp_whenOpenAndHalfOpenProbe_shouldReturnGeneration() throws Exception {
    triggerOpen();
    // Advance time past the singleTestIntervalMs
    Thread.sleep(150);
    assertProbe(breaker.tryAcquireStamp());
  }

  @Test
  void onSuccess_whenDisabled_shouldDoNothing() {
    config.setEnabled(false);
    CircuitBreaker cb = new CircuitBreaker(config);
    cb.onSuccess(closedStamp(cb));
    assertThat(cb.isOpen()).isFalse();
  }

  @Test
  void onSuccess_whenClosed_shouldIncrementSuccess() throws Exception {
    config.setFailThreshold(0.4);
    config.setRequestVolumeThreshold(3);
    breaker = new CircuitBreaker(config);
    breaker.onSuccess(closedStamp(breaker));
    breaker.onSuccess(closedStamp(breaker));
    failClosedThrice(breaker);
    // rate = 3/5 = 0.6 > 0.4, volume = 5 >= 3 → open
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void onSuccess_whenOpen_shouldCloseBreaker() throws Exception {
    triggerOpen();
    Thread.sleep(config.getSingleTestIntervalMs() + 50);
    long stamp = breaker.tryAcquireStamp();
    assertProbe(stamp);
    breaker.onSuccess(stamp);
    assertThat(breaker.isOpen()).isFalse();
  }

  /**
   * The OPEN→HALF_OPEN transitioner probe owns its stamp, so its settlement
   * releases exactly its own slot and the half-open quota keeps admitting exactly
   * {@code halfOpenMaxProbes} probes.
   */
  @Test
  void halfOpenProbeQuota_notLeakedByTransitionerOnSuccess() throws Exception {
    config.setHalfOpenMaxProbes(2);
    config.setConsecutiveSuccessThreshold(100); // stay HALF_OPEN for the whole test
    breaker = new CircuitBreaker(config);
    triggerOpen();
    Thread.sleep(config.getSingleTestIntervalMs() + 50);

    long transitioner = breaker.tryAcquireStamp();
    assertProbe(transitioner);
    breaker.onSuccess(transitioner);

    // Still HALF_OPEN: exactly maxProbes further probes, then refusal.
    assertProbe(breaker.tryAcquireStamp());
    assertProbe(breaker.tryAcquireStamp());
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
  }

  /**
   * Stamps isolate batch admissions on one thread: two probes admitted under
   * the same generation settle independently — settling the first never
   * consumes the second's slot.
   */
  @Test
  void halfOpenStamps_settleIndependentlyOnOneThread() throws Exception {
    config.setHalfOpenMaxProbes(2);
    config.setConsecutiveSuccessThreshold(100); // stay HALF_OPEN for the whole test
    breaker = new CircuitBreaker(config);
    triggerOpen();
    Thread.sleep(config.getSingleTestIntervalMs() + 50);

    long first = breaker.tryAcquireStamp();
    long second = breaker.tryAcquireStamp();
    assertProbe(first);
    assertProbe(second);

    // Settling the first probe releases exactly one slot.
    breaker.onSuccess(first);
    assertProbe(breaker.tryAcquireStamp());
  }

  /**
   * A stale generation (an older HALF_OPEN episode finishing after a newer
   * one opened) is ignored — it must not decrement the live episode's quota
   * or reopen/close the breaker.
   */
  @Test
  void halfOpenStamps_staleGeneration_isIgnored() throws Exception {
    config.setHalfOpenMaxProbes(1);
    config.setConsecutiveSuccessThreshold(100);
    breaker = new CircuitBreaker(config);
    triggerOpen();
    Thread.sleep(config.getSingleTestIntervalMs() + 50);

    long stale = breaker.tryAcquireStamp();
    assertProbe(stale);
    // Fail the episode → back to OPEN with a new generation on next transition.
    breaker.onFailure(new RuntimeException("probe failed"), stale);
    assertThat(breaker.isOpen()).isTrue();

    Thread.sleep(config.getSingleTestIntervalMs() + 50);
    long live = breaker.tryAcquireStamp();
    assertProbe(live);
    assertThat(live).isNotEqualTo(stale);

    // The stale stamp settles to nothing. The episode's single probe slot is still
    // held by the live stamp, so a fresh admission is refused — proof the breaker
    // stayed HALF_OPEN (a closed breaker would hand out a bare generation stamp here).
    breaker.onSuccess(stale);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
    breaker.onSuccess(live);
  }

  @Test
  void onFailure_whenDisabled_shouldDoNothing() {
    config.setEnabled(false);
    CircuitBreaker cb = new CircuitBreaker(config);
    cb.onFailure(new RuntimeException("ignored"), closedStamp(cb));
  }

  @Test
  void onFailure_whenEnabled_shouldIncrementFail() throws Exception {
    triggerOpen();
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void isOpen_whenDisabled_shouldReturnFalse() {
    config.setEnabled(false);
    CircuitBreaker cb = new CircuitBreaker(config);
    cb.onFailure(new RuntimeException("x"), closedStamp(cb));
    cb.onFailure(new RuntimeException("x"), closedStamp(cb));
    assertThat(cb.isOpen()).isFalse();
  }

  @Test
  void isOpen_whenOpen_shouldReturnTrue() throws Exception {
    triggerOpen();
    assertThat(breaker.isOpen()).isTrue();
  }

  /**
   * Any HALF_OPEN episode is reported as degraded even though it is not OPEN: an admitted probe
   * may still run, but a surplus-probe rejection or a failed probe must serve stale instead of
   * throwing.
   */
  @Test
  void isDegraded_whenHalfOpen_shouldReturnTrueWhileIsOpenStaysFalse() throws Exception {
    config.setConsecutiveSuccessThreshold(1);
    triggerOpen();
    Thread.sleep(config.getSingleTestIntervalMs() + 50);

    assertThat(breaker.isDegraded()).as("any HALF_OPEN episode is degraded").isTrue();
    long probe = breaker.tryAcquireStamp();
    assertProbe(probe);
    assertThat(breaker.isOpen()).as("HALF_OPEN is not the fast-fail state").isFalse();
    assertThat(breaker.isDegraded()).as("an admitted probe stays in the degraded state").isTrue();

    breaker.onSuccess(probe);
    assertThat(breaker.isDegraded()).isFalse();
  }

  @Test
  void evaluateThreshold_whenBelowVolume_shouldNotOpen() {
    // Only 1 failure, need 2 (requestVolumeThreshold)
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void evaluateThreshold_whenRateBelowThreshold_shouldNotOpen() {
    // 1 success + 1 failure = 50% rate, failThreshold=0.5, strictly greater needed
    breaker.onSuccess(closedStamp(breaker));
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void fullCycle_openHalfOpenClose() throws Exception {
    triggerOpen();
    assertThat(breaker.isOpen()).isTrue();

    Thread.sleep(150);
    long stamp = breaker.tryAcquireStamp();
    assertProbe(stamp);

    breaker.onSuccess(stamp);
    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void logEnabled_shouldNotThrow() {
    config.setLogEnabled(true);
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    CircuitBreaker cb = new CircuitBreaker(config);

    cb.onFailure(new RuntimeException("trip"), closedStamp(cb));
    // tryAcquireStamp on open breaker triggers log in half-open path
    cb.tryAcquireStamp();
  }

  // ── Exception filtering: include / exclude classification ──

  /**
   * {@code includeExceptions} matches by assignable type, not exact class: a
   * subclass of an included type counts as a failure (superclass walk).
   */
  @Test
  void onFailure_includeMatchesSubclass_shouldCountAsFailure() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    config.setIncludeExceptions(List.of("java.lang.RuntimeException"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new NullPointerException("boom"), closedStamp(breaker));

    assertThat(breaker.isOpen()).isTrue();
  }

  /** An exception unrelated to the included type is ignorable (treated as success). */
  @Test
  void onFailure_includeUnrelated_shouldTreatAsIgnorable() {
    config.setIncludeExceptions(List.of("java.lang.IllegalStateException"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new NullPointerException("unrelated"), closedStamp(breaker));

    assertThat(breaker.isOpen()).isFalse();
  }

  /** A directly-declared interface of the thrown type matches the included filter. */
  @Test
  void onFailure_includeMatchesDirectInterface_shouldCountAsFailure() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    config.setIncludeExceptions(List.of(Serializable.class.getName()));
    breaker = new CircuitBreaker(config);

    // Serializable is not on RuntimeException's superclass chain — only the
    // direct-interface walk can match it.
    breaker.onFailure(new SerializableRuntimeException(), closedStamp(breaker));

    assertThat(breaker.isOpen()).isTrue();
  }

  /** A cause-chain match counts: a wrapped exception still trips via its underlying cause. */
  @Test
  void onFailure_causeChainMatched_shouldCountAsFailure() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    config.setIncludeExceptions(List.of("java.io.IOException"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new RuntimeException("wrapped", new IOException("root")), closedStamp(breaker));

    assertThat(breaker.isOpen()).isTrue();
  }

  /**
   * Cyclic cause chains (a → b → a) must not spin the classification walk
   * forever on an application thread — the depth cap terminates it.
   */
  @Test
  void onFailure_cyclicCauseChain_shouldTerminateAndClassify() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    // Include the chain's own type so the head node matches: classification
    // must COUNT the failure, and the depth cap must terminate the walk even
    // though the cycle a → b → a never produces a new node.
    config.setIncludeExceptions(List.of("java.lang.RuntimeException"));
    breaker = new CircuitBreaker(config);

    RuntimeException a = new RuntimeException("a");
    RuntimeException b = new RuntimeException("b");
    a.initCause(b);
    b.initCause(a);

    assertTimeoutPreemptively(Duration.ofSeconds(5), () -> breaker.onFailure(a, closedStamp(breaker)));
    // Head matches the include list → counted as a failure → OPEN.
    assertThat(breaker.isOpen()).isTrue();
  }

  /** An excluded type never trips the breaker, even when it recurs. */
  @Test
  void onFailure_excludeMatched_shouldBeIgnorable() {
    config.setExcludeExceptions(List.of("java.lang.IllegalStateException"));
    breaker = new CircuitBreaker(config);

    for (int i = 0; i < 5; i++) {
      breaker.onFailure(new IllegalStateException("ignored"), closedStamp(breaker));
    }

    assertThat(breaker.isOpen()).isFalse();
  }

  /** {@code excludeExceptions} wins over {@code includeExceptions} for a matched type. */
  @Test
  void onFailure_excludeWinsOverInclude_shouldBeIgnorableForExcludedType() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    config.setExcludeExceptions(List.of("java.io.IOException"));
    config.setIncludeExceptions(List.of("java.lang.Exception"));
    breaker = new CircuitBreaker(config);

    // Excluded wins: IOException ⊂ Exception, but the exclude list matched first.
    breaker.onFailure(new IOException("excluded"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();

    // A non-excluded subtype of the included type still counts.
    breaker.onFailure(new RuntimeException("included"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isTrue();
  }

  /**
   * Unresolvable filter names are skipped without breaking resolution: the
   * remaining resolvable names still classify (and the warning fires only
   * once — resolution runs exactly once per breaker).
   */
  @Test
  void onFailure_unresolvableFilterName_stillClassifiesByRemainingNames() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    config.setIncludeExceptions(List.of("com.missing.DoesNotExist", "java.lang.IllegalStateException"));
    breaker = new CircuitBreaker(config);

    // Unrelated to the only resolvable include name → ignorable.
    breaker.onFailure(new NullPointerException("unrelated"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();

    // Matches the resolvable include name → counted.
    breaker.onFailure(new IllegalStateException("matched"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isTrue();
  }

  /**
   * A configured include list whose every name fails to load matches no exception: the whitelist
   * asked for "only these trip", and none of them exist. Treating the resolution result as an
   * absent whitelist would invert the operator's intent — one typo or one optional driver missing
   * from the classpath would make every business exception trip the breaker.
   */
  @Test
  void onFailure_unresolvableOnlyInclude_shouldIgnoreEveryFailure() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    config.setIncludeExceptions(List.of("com.missing.DoesNotExist"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new NullPointerException("any"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();
  }

  // ── Asymmetric probe credit (RocksDB write_controller.cc asymmetry) ──

  /**
   * A failed recovery episode tightens the next episode's probe quota
   * (×0.8), and the credit persists across episodes: with maxProbes=2 the
   * quota drops to 1 after the first failed episode and stays there (floored,
   * never zero).
   */
  @Test
  void probeCredit_failedEpisodes_tightenQuota() throws Exception {
    config.setHalfOpenMaxProbes(2);
    config.setConsecutiveSuccessThreshold(100); // stay HALF_OPEN for the whole test
    breaker = new CircuitBreaker(config);
    triggerOpen();

    // Episode 1: the transitioner probe fails → credit 1.0 → 0.8.
    Thread.sleep(150);
    long ep1 = breaker.tryAcquireStamp();
    assertProbe(ep1);
    breaker.onFailure(new RuntimeException("probe failed"), ep1);
    assertThat(breaker.isOpen()).isTrue();

    // Episode 2: quota = (int)(2 × 0.8) = 1 — only the transitioner passes.
    Thread.sleep(150);
    long ep2 = breaker.tryAcquireStamp();
    assertProbe(ep2);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
    breaker.onFailure(new RuntimeException("probe failed"), ep2); // credit → 0.64
    assertThat(breaker.isOpen()).isTrue();

    // Episode 3: quota still 1 — the tightening persists across episodes.
    Thread.sleep(150);
    assertProbe(breaker.tryAcquireStamp());
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
  }

  /**
   * A probe success is not an episode recovery: the credit is debited once per failed
   * episode and earned once per recovered one, so a single lucky probe can never balance
   * the penalty away. Counted per probe (×1.25 each) against one ×0.8 per failed episode,
   * a failing cycle ended up with a <em>larger</em> quota than it started with.
   */
  @Test
  void probeCredit_probeSuccessDoesNotWidenQuotaMidEpisode() throws Exception {
    config.setHalfOpenMaxProbes(3);
    config.setConsecutiveSuccessThreshold(100); // stay HALF_OPEN for the whole test
    breaker = new CircuitBreaker(config);
    triggerOpen();

    // Episode 1 fails: credit 1.0 → 0.8, so the next quota is (int) (3 × 0.8) = 2.
    Thread.sleep(150);
    long failed = breaker.tryAcquireStamp();
    assertProbe(failed);
    breaker.onFailure(new RuntimeException("probe failed"), failed);

    Thread.sleep(150);
    long transitioner = breaker.tryAcquireStamp();
    assertProbe(transitioner);
    breaker.onSuccess(transitioner);

    // The quota is still 2 — two more probes after the transitioner, then refusal. A
    // per-probe reward would have restored 3 here.
    assertProbe(breaker.tryAcquireStamp());
    assertProbe(breaker.tryAcquireStamp());
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
  }

  /**
   * A failed episode is penalized exactly once, however many of its probes fail:
   * the first settlement retires the episode and every later one is a straggler.
   */
  @Test
  void probeCredit_failedEpisodePenalizesOnce() throws Exception {
    config.setHalfOpenMaxProbes(3);
    config.setConsecutiveSuccessThreshold(100);
    breaker = new CircuitBreaker(config);
    triggerOpen();

    Thread.sleep(150);
    long first = breaker.tryAcquireStamp();
    long second = breaker.tryAcquireStamp();
    long third = breaker.tryAcquireStamp();
    assertThat(List.of(first, second, third)).allMatch(stamp -> (stamp & CircuitBreaker.STAMP_PROBE_BIT) != 0L);

    breaker.onFailure(new RuntimeException("probe failed"), first);
    breaker.onFailure(new RuntimeException("probe failed"), second);
    breaker.onFailure(new RuntimeException("probe failed"), third);
    assertThat(breaker.isOpen()).isTrue();

    // One penalty (1.0 → 0.8), not three: the next episode holds 2 probes, not 1.
    Thread.sleep(150);
    assertProbe(breaker.tryAcquireStamp());
    assertProbe(breaker.tryAcquireStamp());
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
  }

  /**
   * The credit heals across clean episodes rather than snapping back: 0.8 → 0.88 → 0.968
   * → 1.0 restores the full quota after three recoveries. The reward is not reciprocal to
   * the penalty (×1.1 against ×0.8), which is what makes a source that fails more than
   * roughly one recovery episode in three keep tightening instead of oscillating.
   */
  @Test
  void probeCredit_cleanEpisodesRecoverQuotaGradually() throws Exception {
    config.setHalfOpenMaxProbes(2);
    config.setConsecutiveSuccessThreshold(1);
    config.setSingleTestIntervalMs(40);
    breaker = new CircuitBreaker(config);
    triggerOpen();

    // Episode 1 fails → credit 0.8, quota (int) (2 × 0.8) = 1.
    Thread.sleep(80);
    long failed = breaker.tryAcquireStamp();
    assertProbe(failed);
    breaker.onFailure(new RuntimeException("probe failed"), failed);

    for (int episode = 0; episode < 3; episode++) {
      Thread.sleep(80);
      long probe = breaker.tryAcquireStamp();
      assertProbe(probe);
      // The transitioner holds the only slot while the credit is below 1.5/2.
      if (episode == 0) {
        assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
      }
      breaker.onSuccess(probe);
      assertThat(breaker.isOpen()).isFalse();
      // Re-open from CLOSED (the window floor advanced on recovery): a failed episode is the
      // only thing that penalizes, and this is not one.
      breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    }

    // The quota is whole again: two probes, then refusal.
    Thread.sleep(80);
    assertProbe(breaker.tryAcquireStamp());
    assertProbe(breaker.tryAcquireStamp());
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
  }

  // ── Concurrency & lifecycle ──

  /**
   * {@code STAMP_REJECTED} settled as success must not dilute the window: counted,
   * the two refused stamps below would drop the failure rate to 1/3 (below the
   * 0.4 threshold) and a breaker that should trip stays CLOSED.
   */
  @Test
  void onSuccess_withRejectedStamp_shouldNotPolluteWindow() {
    config.setFailThreshold(0.4);
    config.setRequestVolumeThreshold(1);
    breaker = new CircuitBreaker(config);
    breaker.onSuccess(CircuitBreaker.STAMP_REJECTED);
    breaker.onSuccess(CircuitBreaker.STAMP_REJECTED);
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isTrue();
  }

  /**
   * A probe stamp settling after its episode already closed must not add a success
   * to the fresh window: counted, the failure below would land at rate 0.5 (above
   * the 0.4 threshold) over volume 2 and re-open a healed breaker.
   */
  @Test
  void onSuccess_staleProbeStampInClosed_shouldNotPolluteWindow() throws Exception {
    config.setFailThreshold(0.4);
    breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isTrue();

    Thread.sleep(config.getSingleTestIntervalMs() + 50);
    config.setConsecutiveSuccessThreshold(1);
    long first = breaker.tryAcquireStamp();
    long second = breaker.tryAcquireStamp();
    assertProbe(first);
    assertProbe(second);

    breaker.onSuccess(first); // closes: threshold 1 met
    // CLOSED admission carries the fresh episode's generation with the probe flag clear, so the
    // window can tell a probe stamp out of the episode it just retired.
    assertThat(breaker.tryAcquireStamp() & CircuitBreaker.STAMP_PROBE_BIT).isZero();

    breaker.onSuccess(second); // stale probe stamp in CLOSED
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();
  }

  /**
   * Disabling a breaker mid-incident must not flap: the forced CLOSED advances the
   * window floor, so a re-enabled breaker does not re-trip on the failure surplus that
   * was live when it was disabled (which would OPEN/CLOSED-flap and re-log until
   * the old buckets aged out).
   */
  @Test
  void disabledBreaker_doesNotFlapFromStaleWindow() throws Exception {
    config.setWindowTimeMs(200);
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isTrue();

    config.setEnabled(false);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_DISABLED);
    Thread.sleep(300);
    assertThat(breaker.isOpen()).isFalse();
  }

  /**
   * A HALF_OPEN episode whose probe never settles (all slots held by hung stamps)
   * must not pin the breaker forever: after {@code singleTestIntervalMs} without
   * any settlement the episode is force-retired and admission opens a fresh one.
   */
  @Test
  void wedgedHalfOpenEpisode_isRetiredAfterProbeTimeout() throws Exception {
    config.setHalfOpenMaxProbes(1);
    config.setConsecutiveSuccessThreshold(100); // stay HALF_OPEN for the whole test
    config.setSingleTestIntervalMs(80);
    breaker = new CircuitBreaker(config);
    triggerOpen();

    Thread.sleep(150);
    long wedged = breaker.tryAcquireStamp();
    assertProbe(wedged);

    // Never settled — the episode is wedged; the next acquire must escape to a
    // fresh episode instead of refusing forever.
    Thread.sleep(150);
    long revived = breaker.tryAcquireStamp();
    assertProbe(revived);
    assertThat(revived).isNotEqualTo(wedged);
  }

  /**
   * An idle HALF_OPEN episode must not look wedged when a burst starts. The first
   * acquisition of the burst is activity and re-anchors the clock, so the surplus
   * admission within the same interval is rejected instead of resetting the
   * episode and retiring the probes that just started.
   */
  @Test
  void idleHalfOpenEpisode_burstAdmission_doesNotResetTheEpisode() {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    config.setHalfOpenMaxProbes(2);
    config.setConsecutiveSuccessThreshold(100); // stay HALF_OPEN for the whole test
    config.setSingleTestIntervalMs(80);
    breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));

    try {
      TimeSource.setTimeOffsetForTest(0L, 100L);
      long settle = breaker.tryAcquireStamp();
      assertProbe(settle);
      breaker.onSuccess(settle); // inflight back to 0, episode stays HALF_OPEN

      // Idle past the wedged-episode interval; the next burst re-anchors on its first slot.
      TimeSource.setTimeOffsetForTest(0L, 200L);
      long first = breaker.tryAcquireStamp();
      long second = breaker.tryAcquireStamp();
      assertProbe(first);
      assertThat(second).isEqualTo(first);

      // Both slots are held and the burst is fresh: a surplus is rejected, not reset.
      assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

      breaker.onSuccess(first);
      breaker.onSuccess(second);
    } finally {
      TimeSource.setTimeOffsetForTest(0L, 0L);
    }
  }

  /** Bucket validation fails fast before any array or division happens. */
  @Test
  void constructor_rejectsInvalidWindowConfig() {
    config.setWindowBuckets(0);
    assertThatThrownBy(() -> new CircuitBreaker(config)).isInstanceOf(IllegalArgumentException.class);

    config.setWindowBuckets(10);
    config.setWindowTimeMs(9);
    assertThatThrownBy(() -> new CircuitBreaker(config))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("window-time-ms");
  }

  // ── Window accounting ──

  /**
   * The trip gate in front of the success sweep is exact, never collapsing:
   * every (success, failure) combination reaches the verdict the rate/volume
   * rule gives.
   *
   * <p>Each row feeds the whole failure count in one burst across several
   * volume/ratio shapes, including rows where a second evaluation happens at a
   * higher failure total.
   */
  @Test
  void evaluateThreshold_matchesRateRuleForEveryVolumeAndRatio() {
    config.setFailThreshold(0.5);
    config.setRequestVolumeThreshold(20);
    long[] successes = { 0, 1, 9, 19, 20, 100, 1_000 };
    long[] failures = { 1, 10, 11, 19, 20, 101 };

    for (long success : successes) {
      for (long failure : failures) {
        CircuitBreaker cb = new CircuitBreaker(config);
        for (long i = 0; i < success; i++) {
          cb.onSuccess(closedStamp(cb));
        }
        for (long i = 0; i < failure; i++) {
          cb.onFailure(new RuntimeException("trip"), closedStamp(cb));
        }

        double rate = (double) failure / (success + failure);
        boolean expected = success + failure >= config.getRequestVolumeThreshold() && rate > config.getFailThreshold();
        assertThat(cb.isOpen()).as("success=%d failure=%d rate=%s", success, failure, rate).isEqualTo(expected);
      }
    }
  }

  /**
   * A window that evaluates once, stays CLOSED, then keeps failing reaches a
   * second evaluation at the higher failure total.
   *
   * <p>Every row here crosses the gate twice while a non-zero success total is in
   * the window, so the burst terminates in a trip instead of spinning on the
   * settling thread; the first row ({@code success=1}, {@code failure=19}) is the
   * smallest such shape.
   */
  @Test
  void evaluateThreshold_repeatsAtHigherFailureTotal_terminatesAndTrips() {
    config.setFailThreshold(0.5);
    config.setRequestVolumeThreshold(20);
    long[][] rows = { { 1, 19 }, { 19, 20 }, { 20, 101 }, { 100, 101 } };

    for (long[] row : rows) {
      CircuitBreaker cb = new CircuitBreaker(config);
      for (long i = 0; i < row[0]; i++) {
        cb.onSuccess(closedStamp(cb));
      }
      for (long i = 0; i < row[1]; i++) {
        cb.onFailure(new RuntimeException("trip"), closedStamp(cb));
      }

      double rate = (double) row[1] / (row[0] + row[1]);
      assertThat(cb.isOpen()).as("success=%d failure=%d rate=%s", row[0], row[1], rate).isTrue();
    }
  }

  /**
   * The window is advanced by the clock on the write path, so a breaker that goes
   * quiet and resumes after {@code windowTimeMs} must judge only the new traffic:
   * the settled failures age out instead of pinning the rate.
   */
  @Test
  void window_agesOutWithoutTraffic() throws Exception {
    config.setWindowTimeMs(200);
    config.setWindowBuckets(4);
    config.setFailThreshold(0.5);
    config.setRequestVolumeThreshold(2);
    breaker = new CircuitBreaker(config);

    for (int i = 0; i < 3; i++) {
      breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    }
    assertThat(breaker.isOpen()).isTrue();

    config.setEnabled(false);
    breaker.tryAcquireStamp(); // forced CLOSED, window floor advanced
    config.setEnabled(true);

    Thread.sleep(300);
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();
  }

  /**
   * A bucket idle past half the 24-bit window-id range rotates to the current
   * slice instead of being mistaken for an out-of-order settlement, so a cold
   * prefix resumes with a breaker that can still trip.
   */
  @Test
  void bucketIdlePastHalfTheWindowRange_stillCountsTheNextSettlement() {
    config.setRequestVolumeThreshold(1);
    breaker = new CircuitBreaker(config);
    // Default slide is 1 s; move the monotonic clock a little past 2^23 slices.
    long offsetMs = ((1L << 23) + 1_000L) * 1_000L;
    TimeSource.setTimeOffsetForTest(0L, offsetMs);
    try {
      breaker.onFailure(new RuntimeException("resume"), closedStamp(breaker));
      assertThat(breaker.isOpen()).isTrue();
    } finally {
      TimeSource.setTimeOffsetForTest(0L, 0L);
    }
  }

  /**
   * A settlement discarded as out of order changes no bucket. With
   * {@code requestVolumeThreshold = 0} (allowed by {@code @Min(0)}), evaluating the failure rate
   * over that empty window produced {@code 0.0 / 0.0 = NaN}, and NaN compares false against every
   * threshold, so a healthy breaker opened on a failure that was never counted.
   */
  @Test
  void discardedLateFailureWithZeroVolumeThreshold_doesNotOpenAHealthyBreaker() throws Exception {
    config.setRequestVolumeThreshold(0);
    breaker = new CircuitBreaker(config);

    java.lang.reflect.Field bucketsField = CircuitBreaker.class.getDeclaredField("buckets");
    bucketsField.setAccessible(true);
    java.util.concurrent.atomic.AtomicLongArray buckets =
      (java.util.concurrent.atomic.AtomicLongArray) bucketsField.get(breaker);
    java.lang.reflect.Field sizeField = CircuitBreaker.class.getDeclaredField("bucketSize");
    sizeField.setAccessible(true);
    int size = (int) sizeField.get(breaker);
    java.lang.reflect.Field maskField = CircuitBreaker.class.getDeclaredField("WINDOW_MASK");
    maskField.setAccessible(true);
    long mask = (long) maskField.get(null);
    java.lang.reflect.Field shiftField = CircuitBreaker.class.getDeclaredField("WINDOW_SHIFT");
    shiftField.setAccessible(true);
    int shift = (int) shiftField.get(null);

    java.lang.reflect.Method windowMethod = CircuitBreaker.class.getDeclaredMethod("currentWindowIndex", long.class);
    windowMethod.setAccessible(true);
    long window = ((long) windowMethod.invoke(breaker, TimeSource.monotonicMillis())) & mask;
    // The ring index is derived from the unbounded slice, so every bucket is advanced: whichever
    // bin this settlement lands in, it is two slices behind and must be discarded. Zero counts
    // leave an empty window behind it.
    long advanced = ((window + 2) & mask) << shift;
    for (int i = 0; i < size; i++) {
      buckets.set(i, advanced);
    }

    breaker.onFailure(new RuntimeException("late"), closedStamp(breaker));

    assertThat(breaker.isOpen()).isFalse();
  }

  /**
   * Re-enabling a breaker must not inherit the window that was live when it was disabled:
   * the forced CLOSED advances the window floor in the same epoch CAS, so the first
   * failure afterwards evaluates a fresh window instead of the pre-disable surplus.
   */
  @Test
  void reEnabledBreaker_doesNotTripFromTheDisabledWindow() throws Exception {
    config.setFailThreshold(0.5);
    config.setRequestVolumeThreshold(20);
    breaker = new CircuitBreaker(config);

    for (int i = 0; i < 30; i++) {
      breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    }
    assertThat(breaker.isOpen()).isTrue();

    config.setEnabled(false);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_DISABLED); // forces CLOSED + clears
    config.setEnabled(true);
    assertThat(breaker.isOpen()).isFalse();

    // 31 stale failures would be rate 1.0 over the volume floor; the cleared window is
    // a volume-1 window, below requestVolumeThreshold.
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    assertThat(breaker.isOpen()).isFalse();
  }

  /**
   * Liveness under the wedged-episode escape. Half the threads hang their probes past
   * {@code singleTestIntervalMs} so the escape races the settling half on every episode;
   * when the retirement of a wedged episode and its reopening were separate steps, a
   * loser of that race could leave the breaker OPEN with a non-zero episode stamp and
   * never admit another probe. Progress is the assertion: the breaker must still close.
   */
  @Test
  void wedgedEpisodeStorm_neverStrandsTheBreaker() throws Exception {
    config.setFailThreshold(0.5);
    config.setRequestVolumeThreshold(1);
    config.setHalfOpenMaxProbes(2);
    config.setConsecutiveSuccessThreshold(2);
    config.setSingleTestIntervalMs(1);
    config.setLogEnabled(false);
    breaker = new CircuitBreaker(config);
    triggerOpen();

    int threads = 4;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(threads);
    for (int t = 0; t < threads; t++) {
      final int id = t;
      pool.execute(() -> {
        try {
          start.await();
          for (int i = 0; i < 20_000; i++) {
            long stamp = breaker.tryAcquireStamp();
            if (stamp <= CircuitBreaker.STAMP_DISABLED) {
              continue;
            }
            if (id % 2 == 0 && i % 3 != 0) {
              continue; // held forever: a hung probe, which is what arms the wedged escape
            }
            if ((i & 1) == 0) {
              breaker.onSuccess(stamp);
            } else {
              breaker.onFailure(new RuntimeException("probe failed"), stamp);
            }
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          done.countDown();
        }
      });
    }
    start.countDown();
    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    pool.shutdownNow();

    assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (System.nanoTime() < deadline) {
        long stamp = breaker.tryAcquireStamp();
        if (stamp <= CircuitBreaker.STAMP_DISABLED) {
          Thread.sleep(1); // OPEN: wait out the 1 ms cooldown
          continue;
        }
        if ((stamp & CircuitBreaker.STAMP_PROBE_BIT) == 0L) {
          return; // CLOSED again: the storm left no wedged episode behind
        }
        breaker.onSuccess(stamp);
      }
      throw new AssertionError("breaker stopped admitting probes after the wedged-episode storm");
    });
  }

  // ── Helpers ──

  /** Admits one {@code CLOSED}-path call and returns its stamp: the live episode generation. */
  private static long closedStamp(CircuitBreaker b) {
    return b.tryAcquireStamp();
  }

  /** Asserts the stamp was minted for a {@code HALF_OPEN} probe rather than a {@code CLOSED} call. */
  private static void assertProbe(long stamp) {
    assertThat(stamp & CircuitBreaker.STAMP_PROBE_BIT).as("expected a HALF_OPEN probe stamp").isNotZero();
  }

  private void failClosedThrice(CircuitBreaker b) {
    b.onFailure(new RuntimeException("trip"), closedStamp(b));
    b.onFailure(new RuntimeException("trip"), closedStamp(b));
    b.onFailure(new RuntimeException("trip"), closedStamp(b));
  }

  private void triggerOpen() throws Exception {
    config.setFailThreshold(0.1);
    config.setRequestVolumeThreshold(1);
    // Re-create with new config
    breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), closedStamp(breaker));
    Thread.sleep(50);
  }
}
