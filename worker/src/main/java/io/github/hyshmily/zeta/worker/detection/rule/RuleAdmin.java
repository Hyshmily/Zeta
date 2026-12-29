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
package io.github.hyshmily.zeta.worker.detection.rule;

import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Runtime rule mutations ({@code upsert}, {@code promote}, {@code discard}) serialized under
 * {@link RuleResolver}'s reload lock.
 *
 * <p>All mutations mark the published snapshot as a runtime override ({@code persisted=false}) and
 * never write back to read-only config files; the next non-override reload clears the flag.
 */
@Internal
public final class RuleAdmin {

  private final RuleCompiler ruleCompiler;
  private final RuleResolver ruleResolver;

  /**
   * Validation boundary translating an external payload into a {@link HotKeyRule} at {@code order}.
   * Implemented by the configuration layer so {@code detection} stays acyclic with {@code config}.
   */
  @FunctionalInterface
  public interface RuleCompiler {
    HotKeyRule compile(Map<String, Object> payload, int order);
  }

  /** Outcome of one runtime rule mutation. */
  public record MutationResult(
    boolean changed,
    String ruleId,
    RuleMode mode,
    List<String> replacedActiveRuleIds,
    String rulesHash,
    int rulesCount,
    long reloads,
    boolean runtimeOverride,
    boolean persisted
  ) {}

  public RuleAdmin(RuleResolver ruleResolver, RuleCompiler ruleCompiler) {
    this.ruleResolver = ruleResolver;
    this.ruleCompiler = ruleCompiler;
  }

  /**
   * Inserts a new rule or replaces the existing rule with the same {@code id}.
   *
   * @param payload external rule specification validated via {@link RuleCompiler}
   * @return mutation outcome
   */
  public MutationResult upsert(Map<String, Object> payload) {
    if (payload == null || payload.isEmpty()) {
      throw new IllegalArgumentException("upsert payload must not be empty");
    }
    return ruleResolver.mutate(current -> {
      List<HotKeyRule> rules = current.rules();
      HotKeyRule probe = ruleCompiler.compile(payload, nextOrder(rules));
      if (!probe.isShadow()) {
        throw new IllegalArgumentException("upsert only accepts SHADOW rules; use promote to activate a rule");
      }
      String id = probe.id();
      if (id.equals(current.defaultRule().id())) {
        throw new IllegalArgumentException("cannot upsert reserved default rule '" + id + "'");
      }
      List<HotKeyRule> updated = new ArrayList<>(rules.size() + 1);
      boolean replaced = false;
      for (HotKeyRule existing : rules) {
        if (existing.id().equals(id)) {
          if (!existing.isShadow()) {
            throw new IllegalArgumentException(
              "cannot overwrite ACTIVE rule '" + id + "' with upsert; use a distinct SHADOW rule id"
            );
          }
          updated.add(probe.withOrder(existing.order()));
          replaced = true;
        } else {
          updated.add(existing);
        }
      }
      if (!replaced) {
        updated.add(probe);
      }
      RuleSet next = RuleSet.of(updated, current.defaultRule());
      return new RuleResolver.MutationPlan(next, true, new PlanResult(id, probe.mode(), List.of()));
    });
  }

  /**
   * Promotes a {@link RuleMode#SHADOW} rule to {@link RuleMode#ACTIVE}, optionally removing any
   * existing {@link RuleMode#ACTIVE} rule with identical {@code (type, pattern)}.
   *
   * @param ruleId                id of the shadow rule to promote
   * @param replaceMatchingActive when {@code true}, remove active rules sharing {@code (type, pattern)}
   * @return mutation outcome listing any replaced active rule ids
   */
  public MutationResult promote(String ruleId, boolean replaceMatchingActive) {
    String id = requireRuleId(ruleId);
    return ruleResolver.mutate(current -> {
      HotKeyRule target = requireExplicitRule(current, id);
      if (!target.isShadow()) {
        throw new IllegalArgumentException("rule '" + id + "' is already ACTIVE");
      }
      List<HotKeyRule> updated = new ArrayList<>(current.rules().size());
      List<String> replacedIds = new ArrayList<>();
      for (HotKeyRule existing : current.rules()) {
        if (existing.id().equals(id)) {
          updated.add(target.withMode(RuleMode.ACTIVE));
        } else if (
          replaceMatchingActive &&
          !existing.isShadow() &&
          existing.type() == target.type() &&
          existing.pattern().equals(target.pattern())
        ) {
          replacedIds.add(existing.id());
        } else {
          updated.add(existing);
        }
      }
      RuleSet next = RuleSet.of(updated, current.defaultRule());
      return new RuleResolver.MutationPlan(next, true, new PlanResult(id, RuleMode.ACTIVE, List.copyOf(replacedIds)));
    });
  }

  /**
   * Deletes a {@link RuleMode#SHADOW} rule; refuses {@link RuleMode#ACTIVE} rules as a guardrail.
   *
   * @param ruleId id of the shadow rule to remove
   * @return mutation outcome
   */
  public MutationResult discard(String ruleId) {
    String id = requireRuleId(ruleId);
    return ruleResolver.mutate(current -> {
      HotKeyRule target = requireExplicitRule(current, id);
      if (!target.isShadow()) {
        throw new IllegalArgumentException("cannot discard ACTIVE rule '" + id + "'");
      }
      List<HotKeyRule> updated = new ArrayList<>(current.rules().size() - 1);
      for (HotKeyRule existing : current.rules()) {
        if (!existing.id().equals(id)) {
          updated.add(existing);
        }
      }
      RuleSet next = RuleSet.of(updated, current.defaultRule());
      return new RuleResolver.MutationPlan(next, true, new PlanResult(id, RuleMode.SHADOW, List.of()));
    });
  }

  private static String requireRuleId(String ruleId) {
    if (ruleId == null || ruleId.isBlank()) {
      throw new IllegalArgumentException("ruleId must not be blank");
    }
    return ruleId.trim();
  }

  private static HotKeyRule requireExplicitRule(RuleSet current, String id) {
    if (id.equals(current.defaultRule().id())) {
      throw new IllegalArgumentException("cannot modify reserved default rule '" + id + "'");
    }
    for (HotKeyRule rule : current.rules()) {
      if (rule.id().equals(id)) {
        return rule;
      }
    }
    throw new IllegalArgumentException("unknown rule: " + id);
  }

  private static int nextOrder(List<HotKeyRule> rules) {
    int max = -1;
    for (HotKeyRule rule : rules) {
      max = Math.max(max, rule.order());
    }
    return max + 1;
  }

  /** Package-private payload returned by {@link RuleResolver#mutate}. */
  record PlanResult(String ruleId, RuleMode mode, List<String> replacedActiveRuleIds) {}
}
