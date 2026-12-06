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

package org.apache.amoro.controlplane;

import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;
import java.util.function.Function;

/**
 * Right-biased immutable algebraic sum type representing a value of one of two disjoint types.
 *
 * @param <L> left (typically failure) branch type
 * @param <R> right (typically success) branch type
 */
public final class Either<L, R> implements Serializable {

  private static final long serialVersionUID = 1L;

  private final boolean right;
  @Nullable private final L leftValue;
  @Nullable private final R rightValue;

  private Either(boolean right, @Nullable L leftValue, @Nullable R rightValue) {
    this.right = right;
    this.leftValue = leftValue;
    this.rightValue = rightValue;
  }

  /** Constructs a Left instance with a non-null value. */
  public static <L, R> Either<L, R> left(L value) {
    return new Either<>(false, Objects.requireNonNull(value, "Left value must not be null"), null);
  }

  /** Constructs a Right instance with a non-null value. */
  public static <L, R> Either<L, R> right(R value) {
    return new Either<>(true, null, Objects.requireNonNull(value, "Right value must not be null"));
  }

  public boolean isLeft() {
    return !right;
  }

  public boolean isRight() {
    return right;
  }

  /** Returns the Left value or throws {@link IllegalStateException} if this is a Right. */
  public L getLeft() {
    Preconditions.checkState(!right, "Cannot retrieve left value from Right");
    return leftValue;
  }

  /** Returns the Right value or throws {@link IllegalStateException} if this is a Left. */
  public R getRight() {
    Preconditions.checkState(right, "Cannot retrieve right value from Left");
    return rightValue;
  }

  /** Transforms the Right value if present, propagating Left unchanged without allocation. */
  @SuppressWarnings("unchecked")
  public <T> Either<L, T> map(Function<? super R, ? extends T> mapper) {
    Objects.requireNonNull(mapper, "mapper must not be null");
    if (!right) {
      return (Either<L, T>) this;
    }
    return right(mapper.apply(rightValue));
  }

  /** Chains a computation producing an {@code Either} when this is Right, else propagates Left. */
  @SuppressWarnings("unchecked")
  public <T> Either<L, T> flatMap(Function<? super R, ? extends Either<L, T>> mapper) {
    Objects.requireNonNull(mapper, "mapper must not be null");
    if (!right) {
      return (Either<L, T>) this;
    }
    return Objects.requireNonNull(mapper.apply(rightValue), "flatMap mapper must not return null");
  }

  /** Collapses both branches into a single value using the corresponding total mapping function. */
  public <T> T fold(
      Function<? super L, ? extends T> onLeft, Function<? super R, ? extends T> onRight) {
    Objects.requireNonNull(onLeft, "onLeft must not be null");
    Objects.requireNonNull(onRight, "onRight must not be null");
    return right ? onRight.apply(rightValue) : onLeft.apply(leftValue);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof Either)) {
      return false;
    }
    Either<?, ?> either = (Either<?, ?>) o;
    return right == either.right
        && Objects.equals(leftValue, either.leftValue)
        && Objects.equals(rightValue, either.rightValue);
  }

  @Override
  public int hashCode() {
    return Objects.hash(right, leftValue, rightValue);
  }

  @Override
  public String toString() {
    return right ? "Either.Right[" + rightValue + "]" : "Either.Left[" + leftValue + "]";
  }
}
