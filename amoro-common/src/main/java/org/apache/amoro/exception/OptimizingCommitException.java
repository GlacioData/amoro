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

package org.apache.amoro.exception;

public class OptimizingCommitException extends Exception {

  private final boolean retryable;
  private final boolean definitelyNotPublished;

  public OptimizingCommitException(String message, boolean retryable) {
    super(message);
    this.retryable = retryable;
    this.definitelyNotPublished = false;
  }

  public OptimizingCommitException(String message, Throwable cause) {
    this(message, cause, false);
  }

  private OptimizingCommitException(
      String message, Throwable cause, boolean definitelyNotPublished) {
    super(message, cause);
    this.retryable =
        definitelyNotPublished
            && cause instanceof OptimizingCommitException
            && ((OptimizingCommitException) cause).isRetryable();
    this.definitelyNotPublished = definitelyNotPublished;
  }

  public static OptimizingCommitException beforePublication(String message, Throwable cause) {
    return new OptimizingCommitException(message, cause, true);
  }

  public boolean isDefinitelyNotPublished() {
    return definitelyNotPublished;
  }

  public boolean isRetryable() {
    return retryable;
  }
}
