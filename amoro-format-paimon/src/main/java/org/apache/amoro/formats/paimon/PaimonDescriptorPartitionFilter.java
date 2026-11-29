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

package org.apache.amoro.formats.paimon;

import org.apache.paimon.casting.CastExecutor;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.TypeUtils;

import java.util.ArrayList;
import java.util.List;

/** Matches physical partitions with the same default partition path and prunes manifest stats. */
final class PaimonDescriptorPartitionFilter implements PartitionPredicate {
  private static final long serialVersionUID = 1L;

  private final PartitionPredicate pushdown;
  private final List<Filter<BinaryRow>> aliases;

  private PaimonDescriptorPartitionFilter(
      PartitionPredicate pushdown, List<Filter<BinaryRow>> aliases) {
    this.pushdown = pushdown;
    this.aliases = aliases;
  }

  static PartitionPredicate create(
      RowType type, InternalRow target, String defaultName, boolean legacy) {
    PredicateBuilder builder = new PredicateBuilder(type);
    List<Predicate> pruning = new ArrayList<>();
    List<Filter<BinaryRow>> aliases = new ArrayList<>();
    BinaryString defaultString = BinaryString.fromString(defaultName);
    for (int i = 0; i < type.getFieldCount(); i++) {
      int field = i;
      DataType fieldType = type.getTypeAt(field);
      InternalRow.FieldGetter getter = InternalRow.createFieldGetter(fieldType, field);
      if (!target.isNullAt(field)) {
        pruning.add(builder.equal(field, getter.getFieldOrNull(target)));
        continue;
      }

      switch (fieldType.getTypeRoot()) {
        case CHAR:
        case VARCHAR:
          aliases.add(
              row -> row.isNullAt(field) || matchesDefault(row.getString(field), defaultString));
          break;
        case BOOLEAN:
        case TINYINT:
        case SMALLINT:
        case INTEGER:
        case BIGINT:
        case FLOAT:
        case DOUBLE:
        case DECIMAL:
        case DATE:
        case TIME_WITHOUT_TIME_ZONE:
          if (fieldType.getTypeRoot() != DataTypeRoot.TIME_WITHOUT_TIME_ZONE || legacy) {
            Object literal = defaultLiteral(fieldType, defaultName, legacy);
            Predicate nulls = builder.isNull(field);
            pruning.add(
                literal == null
                    ? nulls
                    : PredicateBuilder.or(nulls, builder.equal(field, literal)));
            break;
          }
          // fall through
        default:
          // TIME formatting and TIMESTAMP parsing can lose precision. Match their rendered values.
          CastExecutor<Object, ?> toString = toStringCast(fieldType, legacy);
          aliases.add(
              row ->
                  row.isNullAt(field)
                      || matchesRenderedValue(
                          toString.cast(getter.getFieldOrNull(row)), defaultName));
      }
    }

    PartitionPredicate pushdown =
        pruning.isEmpty()
            ? null
            : PartitionPredicate.fromPredicate(type, PredicateBuilder.and(pruning));
    return aliases.isEmpty() ? pushdown : new PaimonDescriptorPartitionFilter(pushdown, aliases);
  }

  private static Object defaultLiteral(DataType type, String name, boolean legacy) {
    try {
      Object literal;
      switch (type.getTypeRoot()) {
        case DATE:
        case TIME_WITHOUT_TIME_ZONE:
          literal = legacy ? Integer.valueOf(name) : TypeUtils.castFromString(name, type);
          break;
        default:
          literal = TypeUtils.castFromString(name, type);
      }
      return literal != null && name.equals(toStringCast(type, legacy).cast(literal).toString())
          ? literal
          : null;
    } catch (RuntimeException e) {
      // The default marker cannot be produced by a non-null value of this type.
      return null;
    }
  }

  @SuppressWarnings("unchecked")
  private static CastExecutor<Object, ?> toStringCast(DataType type, boolean legacy) {
    return (CastExecutor<Object, ?>)
        (legacy ? CastExecutors.identityCastExecutor() : CastExecutors.resolveToString(type));
  }

  private static boolean matchesRenderedValue(Object value, String defaultName) {
    String display = value == null ? null : value.toString();
    return defaultName.equals(display) || StringUtils.isNullOrWhitespaceOnly(display);
  }

  private static boolean matchesDefault(BinaryString value, BinaryString defaultName) {
    if (value.equals(defaultName)) {
      return true;
    }
    // Match Paimon's Character.isWhitespace rule, with an allocation-free ASCII fast path.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-common/src/main/java/org/apache/paimon/utils/InternalRowPartitionComputer.java#L70-L92
    for (int i = 0; i < value.getSizeInBytes(); i++) {
      byte next = value.byteAt(i);
      if (next < 0) {
        return StringUtils.isNullOrWhitespaceOnly(value.toString());
      }
      if (!Character.isWhitespace((char) next)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean test(BinaryRow partition) {
    if (pushdown != null && !pushdown.test(partition)) {
      return false;
    }
    for (Filter<BinaryRow> alias : aliases) {
      if (!alias.test(partition)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean test(long rowCount, InternalRow min, InternalRow max, InternalArray nullCounts) {
    return pushdown == null || pushdown.test(rowCount, min, max, nullCounts);
  }
}
