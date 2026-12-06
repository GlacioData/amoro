/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.amoro.controlplane.spi;

import javax.annotation.Nullable;

import java.util.Objects;

/**
 * Symmetric conflict arbitration policy determining whether a candidate table lifecycle action may
 * execute concurrently with an already active action on the same table.
 */
@FunctionalInterface
public interface ActionConflictPolicy {

  /**
   * Global baseline rule:
   *
   * <ul>
   *   <li>Actions of the same {@link TableActionClass} with overlapping scope keys conflict;
   *   <li>{@link TableActionClass#EXPIRE_VERSIONS} and {@link TableActionClass#RECLAIM_STORAGE}
   *       always conflict on the same table.
   * </ul>
   */
  ActionConflictPolicy DEFAULT_BASELINE =
      CompositeActionConflictPolicy.symmetric(ActionConflictPolicy::evaluateDefaultBaseline);

  /**
   * Lance-safe policy extending {@link #DEFAULT_BASELINE} with mutual exclusion between {@link
   * TableActionClass#REWRITE_DATA} and {@link TableActionClass#BUILD_INDEX} because fragment
   * compaction alters physical fragment IDs and row addresses relied on by vector/scalar indexes.
   */
  ActionConflictPolicy LANCE_VECTOR_INDEX_SAFE =
      DEFAULT_BASELINE.andThen(
          CompositeActionConflictPolicy.symmetric(
              (active, candidate) ->
                  isUnorderedPair(
                      active.getActionClass(),
                      candidate.getActionClass(),
                      TableActionClass.REWRITE_DATA,
                      TableActionClass.BUILD_INDEX)));

  /**
   * Returns {@code true} if {@code candidate} cannot run concurrently with {@code active} on the
   * same table.
   */
  boolean conflictsWith(ActionDescriptor active, ActionDescriptor candidate);

  /**
   * Chains {@code next} after this policy as a flat linear {@code O(N)} rule pipeline with
   * symmetric leaf evaluation and short-circuiting on the first match.
   */
  default ActionConflictPolicy andThen(ActionConflictPolicy next) {
    Objects.requireNonNull(next, "next conflict policy must not be null");
    return CompositeActionConflictPolicy.combine(this, next);
  }

  /**
   * Returns a composed commutative {@code O(N)} policy reporting a conflict if either this policy
   * or {@code other} flags a conflict in either argument order.
   */
  default ActionConflictPolicy or(ActionConflictPolicy other) {
    Objects.requireNonNull(other, "other conflict policy must not be null");
    return CompositeActionConflictPolicy.combine(this, other);
  }

  /** Returns the global baseline conflict policy enforced across all formats. */
  static ActionConflictPolicy defaultBaseline() {
    return DEFAULT_BASELINE;
  }

  /**
   * Returns the conflict policy for formats where {@code REWRITE_DATA} invalidates physical row
   * addresses used by {@code BUILD_INDEX} (e.g., Lance fragment compaction vs vector indexing).
   */
  static ActionConflictPolicy lanceVectorIndexSafe() {
    return LANCE_VECTOR_INDEX_SAFE;
  }

  static boolean conflictsWithSymmetric(
      ActionConflictPolicy policy, ActionDescriptor first, ActionDescriptor second) {
    Objects.requireNonNull(first, "first ActionDescriptor must not be null");
    Objects.requireNonNull(second, "second ActionDescriptor must not be null");
    return CompositeActionConflictPolicy.evaluateRuleSymmetrically(policy, first, second);
  }

  static boolean evaluateDefaultBaseline(ActionDescriptor active, ActionDescriptor candidate) {
    Objects.requireNonNull(active, "active ActionDescriptor must not be null");
    Objects.requireNonNull(candidate, "candidate ActionDescriptor must not be null");
    TableActionClass activeClass = active.getActionClass();
    TableActionClass candidateClass = candidate.getActionClass();
    if (activeClass == candidateClass
        && scopesOverlap(active.getScopeKey(), candidate.getScopeKey())) {
      return true;
    }
    return isUnorderedPair(
        activeClass,
        candidateClass,
        TableActionClass.EXPIRE_VERSIONS,
        TableActionClass.RECLAIM_STORAGE);
  }

  /**
   * Checks hierarchical scope overlap along {@code '/'} segment boundaries so {@code "dt=1"}
   * overlaps {@code "dt=1/bucket=2"} while remaining disjoint from {@code "dt=10"}.
   */
  static boolean scopesOverlap(@Nullable String leftScope, @Nullable String rightScope) {
    if (leftScope == null || rightScope == null) {
      return true;
    }
    return isScopePrefix(leftScope, rightScope) || isScopePrefix(rightScope, leftScope);
  }

  static boolean isScopePrefix(String prefix, String candidate) {
    if (prefix.equals(candidate)) {
      return true;
    }
    return candidate.startsWith(prefix)
        && candidate.length() > prefix.length()
        && candidate.charAt(prefix.length()) == '/';
  }

  static boolean isUnorderedPair(
      TableActionClass first,
      TableActionClass second,
      TableActionClass expectedA,
      TableActionClass expectedB) {
    return (first == expectedA && second == expectedB)
        || (first == expectedB && second == expectedA);
  }
}
