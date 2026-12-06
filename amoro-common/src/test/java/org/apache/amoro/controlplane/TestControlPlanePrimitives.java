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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** Unit tests for core declarative control-plane primitives. */
public class TestControlPlanePrimitives {

  @Test
  public void testTerminalStateIsZeroStackTraceImmutableSingleton() {
    TerminalState instance = TerminalState.INSTANCE;
    assertSame(instance, TerminalState.INSTANCE);
    assertEquals(0, instance.getStackTrace().length);
    assertNull(instance.getCause());
    assertNull(instance.getMessage());

    // Suppression and stack trace capture remain disabled even after explicit calls.
    instance.addSuppressed(new RuntimeException("ignored"));
    assertEquals(0, instance.getSuppressed().length);
    assertSame(instance, instance.fillInStackTrace());
    assertEquals(0, instance.getStackTrace().length);
    assertThrows(
        IllegalStateException.class, () -> instance.initCause(new RuntimeException("blocked")));

    Controller controller =
        () -> {
          throw TerminalState.INSTANCE;
        };
    TerminalState thrown = assertThrows(TerminalState.class, controller::invoke);
    assertSame(TerminalState.INSTANCE, thrown);
  }

  @Test
  public void testControllerAndTransitionFunctionalContracts() {
    Transition transition = () -> TransitionResult.UNCOMPLETED;
    Controller controller = transition::tryTransition;
    assertEquals(TransitionResult.UNCOMPLETED, controller.invoke());
    assertEquals(4, TransitionResult.values().length);
  }

  @Test
  public void testEitherMonadicLawsAndGuards() {
    Function<Integer, Either<String, Integer>> addTen = x -> Either.right(x + 10);
    Function<Integer, Either<String, String>> stringify = x -> Either.right("v=" + x);

    // Left identity: right(x).flatMap(f) == f(x)
    assertEquals(addTen.apply(5), Either.<String, Integer>right(5).flatMap(addTen));

    // Right identity: m.flatMap(Either::right) == m
    Either<String, Integer> right = Either.right(7);
    Either<String, Integer> left = Either.left("boom");
    assertEquals(right, right.flatMap(Either::right));
    assertEquals(left, left.flatMap(Either::right));

    // Associativity: (m.flatMap(f)).flatMap(g) == m.flatMap(x -> f(x).flatMap(g))
    assertEquals(
        right.flatMap(addTen).flatMap(stringify),
        right.flatMap(x -> addTen.apply(x).flatMap(stringify)));
    assertEquals(
        left.flatMap(addTen).flatMap(stringify),
        left.flatMap(x -> addTen.apply(x).flatMap(stringify)));

    // Functor laws & short-circuit verification
    AtomicInteger invocations = new AtomicInteger();
    Either<String, Integer> mappedLeft =
        left.map(
            v -> {
              invocations.incrementAndGet();
              return v * 2;
            });
    assertSame(left, mappedLeft);
    assertEquals(0, invocations.get());

    Either<String, String> mappedRight = right.map(v -> v * 2).map(Object::toString);
    assertTrue(mappedRight.isRight());
    assertFalse(mappedRight.isLeft());
    assertEquals("14", mappedRight.getRight());
    assertEquals("err:boom", left.fold(err -> "err:" + err, val -> "ok:" + val));
    assertEquals("ok:7", right.fold(err -> "err:" + err, val -> "ok:" + val));

    // Branch access & null guards
    assertThrows(IllegalStateException.class, left::getRight);
    assertThrows(IllegalStateException.class, right::getLeft);
    assertThrows(NullPointerException.class, () -> Either.left(null));
    assertThrows(NullPointerException.class, () -> Either.right(null));
    assertThrows(NullPointerException.class, () -> right.map(null));
    assertThrows(NullPointerException.class, () -> right.flatMap(v -> null));
    assertThrows(NullPointerException.class, () -> right.fold(null, Function.identity()));
    assertThrows(NullPointerException.class, () -> right.fold(Function.identity(), null));

    assertNotEquals(Either.<String, String>left("same"), Either.<String, String>right("same"));
  }

  @Test
  public void testControlFailureSemantics() {
    IllegalStateException cause = new IllegalStateException("io timeout");
    ControlFailure retryable = ControlFailure.recoverable("S3_TIMEOUT", "transient IO", cause);
    assertTrue(retryable.isRecoverable());
    assertEquals("S3_TIMEOUT", retryable.getCode());
    assertEquals("transient IO", retryable.getMessage());
    assertSame(cause, retryable.getCause());

    ControlFailure fatal = ControlFailure.nonRecoverable("INVALID_META", "corrupt manifest");
    assertFalse(fatal.isRecoverable());
    assertEquals("INVALID_META", fatal.getCode());
    assertEquals("corrupt manifest", fatal.getMessage());
    assertNull(fatal.getCause());

    assertEquals(ControlFailure.nonRecoverable("INVALID_META", "corrupt manifest"), fatal);
    assertEquals(
        ControlFailure.nonRecoverable("INVALID_META", "corrupt manifest").hashCode(),
        fatal.hashCode());
    assertNotEquals(retryable, fatal);

    assertThrows(IllegalArgumentException.class, () -> ControlFailure.recoverable("  ", "msg"));
    assertThrows(IllegalArgumentException.class, () -> ControlFailure.nonRecoverable(null, "msg"));
    assertThrows(NullPointerException.class, () -> ControlFailure.recoverable("CODE", null));
  }
}
