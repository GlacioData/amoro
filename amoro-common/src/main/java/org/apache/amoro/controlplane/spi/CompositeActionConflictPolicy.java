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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Flat, linear {@code O(N)} composition of {@link ActionConflictPolicy} rules preventing the {@code
 * O(2^N)} exponential re-evaluation of nested symmetric wrappers.
 */
final class CompositeActionConflictPolicy implements ActionConflictPolicy {

  private final ActionConflictPolicy[] rules;

  private CompositeActionConflictPolicy(ActionConflictPolicy[] rules) {
    this.rules = rules;
  }

  /**
   * Wraps an inherently symmetric built-in predicate so it executes at most once per evaluation.
   */
  static ActionConflictPolicy symmetric(ActionConflictPolicy rule) {
    Objects.requireNonNull(rule, "rule must not be null");
    return new SymmetricBuiltinRule(rule);
  }

  /** Flattens {@code left} and {@code right} into an ordered linear rule array. */
  static ActionConflictPolicy combine(ActionConflictPolicy left, ActionConflictPolicy right) {
    Objects.requireNonNull(left, "left conflict policy must not be null");
    Objects.requireNonNull(right, "right conflict policy must not be null");
    List<ActionConflictPolicy> flattened = new ArrayList<>();
    appendFlattened(left, flattened);
    appendFlattened(right, flattened);
    return new CompositeActionConflictPolicy(flattened.toArray(new ActionConflictPolicy[0]));
  }

  private static void appendFlattened(
      ActionConflictPolicy policy, List<ActionConflictPolicy> destination) {
    if (policy instanceof CompositeActionConflictPolicy) {
      Collections.addAll(destination, ((CompositeActionConflictPolicy) policy).rules);
    } else {
      destination.add(policy);
    }
  }

  @Override
  public boolean conflictsWith(ActionDescriptor active, ActionDescriptor candidate) {
    Objects.requireNonNull(active, "active ActionDescriptor must not be null");
    Objects.requireNonNull(candidate, "candidate ActionDescriptor must not be null");
    for (ActionConflictPolicy rule : rules) {
      if (evaluateRuleSymmetrically(rule, active, candidate)) {
        return true;
      }
    }
    return false;
  }

  static boolean evaluateRuleSymmetrically(
      ActionConflictPolicy rule, ActionDescriptor first, ActionDescriptor second) {
    if (rule instanceof SymmetricBuiltinRule || rule instanceof CompositeActionConflictPolicy) {
      return rule.conflictsWith(first, second);
    }
    if (rule.conflictsWith(first, second)) {
      return true;
    }
    return first != second && rule.conflictsWith(second, first);
  }

  private static final class SymmetricBuiltinRule implements ActionConflictPolicy {
    private final ActionConflictPolicy delegate;

    private SymmetricBuiltinRule(ActionConflictPolicy delegate) {
      this.delegate = delegate;
    }

    @Override
    public boolean conflictsWith(ActionDescriptor active, ActionDescriptor candidate) {
      Objects.requireNonNull(active, "active ActionDescriptor must not be null");
      Objects.requireNonNull(candidate, "candidate ActionDescriptor must not be null");
      return delegate.conflictsWith(active, candidate);
    }
  }
}
