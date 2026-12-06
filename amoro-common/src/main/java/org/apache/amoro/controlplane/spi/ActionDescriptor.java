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

import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Comparator;
import java.util.Objects;

/**
 * Immutable descriptor of a concrete candidate or active table lifecycle action used for conflict
 * arbitration, priority ordering, and capability-aware task dispatch.
 */
public final class ActionDescriptor implements Serializable {

  private static final long serialVersionUID = 1L;

  private static final Comparator<ActionDescriptor> ADMISSION_COMPARATOR =
      Comparator.comparing(ActionDescriptor::getUrgency, ActionUrgency.comparator())
          .thenComparingInt(ActionDescriptor::getPriorityOrder)
          .thenComparingLong(ActionDescriptor::getCreatedAtMillis)
          .thenComparing(ActionDescriptor::getActionClass)
          .thenComparing(ActionDescriptor::getActionName)
          .thenComparing(ActionDescriptor::getRequiredCapability)
          .thenComparing(
              ActionDescriptor::getScopeKey, Comparator.nullsFirst(Comparator.naturalOrder()));

  private final TableActionClass actionClass;
  private final String actionName;
  private final ActionUrgency urgency;
  private final CapabilityTag requiredCapability;
  private final int priorityOrder;
  @Nullable private final String scopeKey;
  private final long createdAtMillis;

  private ActionDescriptor(
      TableActionClass actionClass,
      String actionName,
      ActionUrgency urgency,
      CapabilityTag requiredCapability,
      int priorityOrder,
      @Nullable String scopeKey,
      long createdAtMillis) {
    this.actionClass = Objects.requireNonNull(actionClass, "actionClass must not be null");
    Preconditions.checkArgument(
        actionName != null && !actionName.trim().isEmpty(), "actionName must not be blank");
    this.actionName = actionName.trim();
    this.urgency = Objects.requireNonNull(urgency, "urgency must not be null");
    this.requiredCapability =
        Objects.requireNonNull(requiredCapability, "requiredCapability must not be null");
    this.priorityOrder = priorityOrder;
    this.scopeKey = normalizeScopeKey(scopeKey);
    Preconditions.checkArgument(
        createdAtMillis >= 0L, "createdAtMillis must be >= 0, got %s", createdAtMillis);
    this.createdAtMillis = createdAtMillis;
  }

  /** Creates an immutable {@link ActionDescriptor} with all fields explicitly specified. */
  public static ActionDescriptor of(
      TableActionClass actionClass,
      String actionName,
      ActionUrgency urgency,
      CapabilityTag requiredCapability,
      int priorityOrder,
      @Nullable String scopeKey,
      long createdAtMillis) {
    return new ActionDescriptor(
        actionClass,
        actionName,
        urgency,
        requiredCapability,
        priorityOrder,
        scopeKey,
        createdAtMillis);
  }

  /** Starts a builder with required classification, name, and urgency. */
  public static Builder builder(
      TableActionClass actionClass, String actionName, ActionUrgency urgency) {
    return new Builder(actionClass, actionName, urgency);
  }

  /**
   * Returns a deterministic admission comparator ranking descriptors by descending {@link
   * ActionUrgency}, ascending plugin {@code priorityOrder} (lower value wins), ascending {@code
   * createdAtMillis} (FIFO fairness), and deterministic identity fields.
   */
  public static Comparator<ActionDescriptor> admissionComparator() {
    return ADMISSION_COMPARATOR;
  }

  private static @Nullable String normalizeScopeKey(@Nullable String scopeKey) {
    if (scopeKey == null) {
      return null;
    }
    String trimmed = scopeKey.trim();
    int end = trimmed.length();
    while (end > 0) {
      char trailing = trimmed.charAt(end - 1);
      if (trailing != '/' && trailing > ' ') {
        break;
      }
      end--;
    }
    return end == 0 ? null : trimmed.substring(0, end);
  }

  public TableActionClass getActionClass() {
    return actionClass;
  }

  public String getActionName() {
    return actionName;
  }

  public ActionUrgency getUrgency() {
    return urgency;
  }

  public CapabilityTag getRequiredCapability() {
    return requiredCapability;
  }

  /**
   * Lower {@code priorityOrder} takes precedence when two descriptors share the same {@link
   * ActionUrgency}.
   */
  public int getPriorityOrder() {
    return priorityOrder;
  }

  @Nullable
  public String getScopeKey() {
    return scopeKey;
  }

  public long getCreatedAtMillis() {
    return createdAtMillis;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ActionDescriptor)) {
      return false;
    }
    ActionDescriptor that = (ActionDescriptor) o;
    return priorityOrder == that.priorityOrder
        && createdAtMillis == that.createdAtMillis
        && actionClass == that.actionClass
        && actionName.equals(that.actionName)
        && urgency == that.urgency
        && requiredCapability.equals(that.requiredCapability)
        && Objects.equals(scopeKey, that.scopeKey);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        actionClass,
        actionName,
        urgency,
        requiredCapability,
        priorityOrder,
        scopeKey,
        createdAtMillis);
  }

  @Override
  public String toString() {
    return "ActionDescriptor{"
        + "actionClass="
        + actionClass
        + ", actionName='"
        + actionName
        + '\''
        + ", urgency="
        + urgency
        + ", requiredCapability="
        + requiredCapability
        + ", priorityOrder="
        + priorityOrder
        + ", scopeKey='"
        + scopeKey
        + '\''
        + ", createdAtMillis="
        + createdAtMillis
        + '}';
  }

  /** Builder for {@link ActionDescriptor}. */
  public static final class Builder {
    private final TableActionClass actionClass;
    private final String actionName;
    private final ActionUrgency urgency;
    private CapabilityTag requiredCapability = CapabilityTag.CPU_GENERAL;
    private int priorityOrder = 0;
    @Nullable private String scopeKey;
    private long createdAtMillis = 0L;

    private Builder(TableActionClass actionClass, String actionName, ActionUrgency urgency) {
      this.actionClass = actionClass;
      this.actionName = actionName;
      this.urgency = urgency;
    }

    public Builder requiredCapability(CapabilityTag requiredCapability) {
      this.requiredCapability = requiredCapability;
      return this;
    }

    public Builder priorityOrder(int priorityOrder) {
      this.priorityOrder = priorityOrder;
      return this;
    }

    public Builder scopeKey(@Nullable String scopeKey) {
      this.scopeKey = scopeKey;
      return this;
    }

    public Builder createdAtMillis(long createdAtMillis) {
      this.createdAtMillis = createdAtMillis;
      return this;
    }

    public ActionDescriptor build() {
      return new ActionDescriptor(
          actionClass,
          actionName,
          urgency,
          requiredCapability,
          priorityOrder,
          scopeKey,
          createdAtMillis);
    }
  }
}
