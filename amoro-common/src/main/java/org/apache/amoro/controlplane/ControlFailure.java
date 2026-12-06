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

/**
 * Immutable failure descriptor distinguishing transient retryable errors from terminal failures in
 * declarative control-plane transitions.
 */
public final class ControlFailure implements Serializable {

  private static final long serialVersionUID = 1L;

  private final boolean recoverable;
  private final String code;
  private final String message;
  @Nullable private final Throwable cause;

  private ControlFailure(
      boolean recoverable, String code, String message, @Nullable Throwable cause) {
    Preconditions.checkArgument(
        code != null && !code.trim().isEmpty(), "ControlFailure code must not be blank");
    this.recoverable = recoverable;
    this.code = code.trim();
    this.message = Objects.requireNonNull(message, "ControlFailure message must not be null");
    this.cause = cause;
  }

  /** Creates a transient, retryable control-plane failure without an underlying cause. */
  public static ControlFailure recoverable(String code, String message) {
    return new ControlFailure(true, code, message, null);
  }

  /** Creates a transient, retryable control-plane failure with an optional underlying cause. */
  public static ControlFailure recoverable(String code, String message, @Nullable Throwable cause) {
    return new ControlFailure(true, code, message, cause);
  }

  /** Creates a permanent, non-recoverable control-plane failure without an underlying cause. */
  public static ControlFailure nonRecoverable(String code, String message) {
    return new ControlFailure(false, code, message, null);
  }

  /**
   * Creates a permanent, non-recoverable control-plane failure with an optional underlying cause.
   */
  public static ControlFailure nonRecoverable(
      String code, String message, @Nullable Throwable cause) {
    return new ControlFailure(false, code, message, cause);
  }

  public boolean isRecoverable() {
    return recoverable;
  }

  public String getCode() {
    return code;
  }

  public String getMessage() {
    return message;
  }

  @Nullable
  public Throwable getCause() {
    return cause;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ControlFailure)) {
      return false;
    }
    ControlFailure that = (ControlFailure) o;
    return recoverable == that.recoverable
        && code.equals(that.code)
        && message.equals(that.message)
        && Objects.equals(cause, that.cause);
  }

  @Override
  public int hashCode() {
    return Objects.hash(recoverable, code, message, cause);
  }

  @Override
  public String toString() {
    String prefix = recoverable ? "Recoverable[" : "NonRecoverable[";
    return prefix
        + "code="
        + code
        + ", message="
        + message
        + (cause != null ? ", cause=" + cause.getClass().getSimpleName() : "")
        + "]";
  }
}
