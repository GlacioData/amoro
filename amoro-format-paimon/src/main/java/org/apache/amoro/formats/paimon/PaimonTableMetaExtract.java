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

import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.descriptor.TableMetaExtract;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeVisitor;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.types.VariantType;
import org.apache.paimon.types.VectorType;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** TableMetaExtract for paimon table. */
public class PaimonTableMetaExtract implements TableMetaExtract<DataTable> {

  @Override
  public List<InternalTableMeta> extractTable(DataTable table) {
    // Use DataTable#schemaManager() so non-main branches resolve branch/branch-<name>/schema
    // instead of falling back to main. Sort schema IDs causally and read each file via
    // SchemaManager#tryFromPath so concurrent schema rollback/cleanup deleting an old schema-N
    // file after listAllIds() is skipped cleanly instead of throwing RuntimeException.
    // Source:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/DataTable.java#L48
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L167-L179
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L1329-L1345
    SchemaManager schemaManager =
        table.schemaManager() != null
            ? table.schemaManager()
            : new SchemaManager(table.fileIO(), table.location());
    List<Long> schemaIds = new ArrayList<>(schemaManager.listAllIds());
    Collections.sort(schemaIds);
    List<InternalTableMeta> result = new ArrayList<>(schemaIds.size());
    for (Long id : schemaIds) {
      try {
        TableSchema schema =
            SchemaManager.tryFromPath(table.fileIO(), schemaManager.toSchemaPath(id));
        if (schema != null) {
          result.add(
              new InternalTableMeta(
                  schema.timeMillis(), transform(schema.fields()), schema.options()));
        }
      } catch (FileNotFoundException ignored) {
        // Concurrent schema rollback or cleanup removed this historical schema file.
      }
    }
    return result;
  }

  private List<InternalSchema> transform(List<DataField> fields) {
    return transform(null, new ArrayList<>(), new RowType(fields));
  }

  private List<InternalSchema> transform(Integer parent, List<String> parentName, DataType type) {
    List<InternalSchema> result = new ArrayList<>();
    if (type instanceof RowType) {
      RowType rowType = (RowType) type;
      for (DataField field : rowType.getFields()) {
        List<String> name = Lists.newArrayList(parentName);
        name.add(field.name());
        DataType fieldType = field.type();
        String comparisonType = fieldType.accept(PaimonDdlTypeVisitor.TYPE_COMPARISON);
        result.add(
            new InternalSchema(
                field.id(),
                parent,
                formatName(name),
                comparisonType,
                field.description(),
                !fieldType.isNullable(),
                fieldType.accept(PaimonDdlTypeVisitor.ADD_COLUMN),
                requiredCollectionComponents(fieldType)));
        result.addAll(transform(field.id(), name, field.type()));
      }
    } else if (type instanceof ArrayType) {
      ArrayType arrayType = (ArrayType) type;
      List<String> name = Lists.newArrayList(parentName);
      name.add("element");
      DataType elementType = arrayType.getElementType();
      result.addAll(transform(parent, name, elementType));
    } else if (type instanceof MapType) {
      MapType mapType = (MapType) type;
      List<String> keyName = Lists.newArrayList(parentName);
      keyName.add("key");
      DataType keyType = mapType.getKeyType();
      result.addAll(transform(parent, keyName, keyType));

      List<String> valueName = Lists.newArrayList(parentName);
      valueName.add("value");
      DataType valueType = mapType.getValueType();
      result.addAll(transform(parent, valueName, valueType));
    }
    return result;
  }

  private String formatName(List<String> names) {
    return String.join(".", names);
  }

  private static Map<String, Boolean> requiredCollectionComponents(DataType type) {
    if (!(type instanceof ArrayType) && !(type instanceof MapType)) {
      return Collections.emptyMap();
    }
    Map<String, Boolean> required = new LinkedHashMap<>();
    String path = "";
    // Struct children have their own field IDs and are compared separately.
    while (type instanceof ArrayType || type instanceof MapType) {
      if (type instanceof ArrayType) {
        path += "element";
        type = ((ArrayType) type).getElementType();
      } else {
        path += "value";
        type = ((MapType) type).getValueType();
      }
      required.put(path, !type.isNullable());
      path += ".";
    }
    return required;
  }

  /**
   * Lossless Spark-style DDL type formatter preserving Paimon length/precision metadata (such as
   * {@code char(n)}, {@code varchar(n)}, {@code timestamp(p)}, {@code timestamp_ltz(p)}, {@code
   * time(p)}, {@code variant}, {@code blob}, and {@code vector<elem,len>}) that Spark's coarse
   * {@code DataType#catalogString()} collapses. The add-column form preserves struct child
   * constraints. For comparisons, field and collection component flags are compared separately so a
   * nullability change does not appear as a type change.
   *
   * <p>Source:
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/types/DataTypeVisitor.java#L31-L78
   */
  private static final class PaimonDdlTypeVisitor implements DataTypeVisitor<String> {

    private static final PaimonDdlTypeVisitor TYPE_COMPARISON = new PaimonDdlTypeVisitor(false);
    private static final PaimonDdlTypeVisitor ADD_COLUMN = new PaimonDdlTypeVisitor(true);

    private final boolean includeStructNullability;

    private PaimonDdlTypeVisitor(boolean includeStructNullability) {
      this.includeStructNullability = includeStructNullability;
    }

    @Override
    public String visit(CharType charType) {
      return "char(" + charType.getLength() + ")";
    }

    @Override
    public String visit(VarCharType varCharType) {
      return varCharType.getLength() == VarCharType.MAX_LENGTH
          ? "string"
          : "varchar(" + varCharType.getLength() + ")";
    }

    @Override
    public String visit(BooleanType booleanType) {
      return "boolean";
    }

    @Override
    public String visit(BinaryType binaryType) {
      return binaryType.getLength() == BinaryType.DEFAULT_LENGTH
          ? "binary"
          : "binary(" + binaryType.getLength() + ")";
    }

    @Override
    public String visit(VarBinaryType varBinaryType) {
      return varBinaryType.getLength() == VarBinaryType.MAX_LENGTH
          ? "binary"
          : "varbinary(" + varBinaryType.getLength() + ")";
    }

    @Override
    public String visit(DecimalType decimalType) {
      return "decimal(" + decimalType.getPrecision() + "," + decimalType.getScale() + ")";
    }

    @Override
    public String visit(TinyIntType tinyIntType) {
      return "tinyint";
    }

    @Override
    public String visit(SmallIntType smallIntType) {
      return "smallint";
    }

    @Override
    public String visit(IntType intType) {
      return "int";
    }

    @Override
    public String visit(BigIntType bigIntType) {
      return "bigint";
    }

    @Override
    public String visit(FloatType floatType) {
      return "float";
    }

    @Override
    public String visit(DoubleType doubleType) {
      return "double";
    }

    @Override
    public String visit(DateType dateType) {
      return "date";
    }

    @Override
    public String visit(TimeType timeType) {
      return timeType.getPrecision() == TimeType.DEFAULT_PRECISION
          ? "time"
          : "time(" + timeType.getPrecision() + ")";
    }

    @Override
    public String visit(TimestampType timestampType) {
      return timestampType.getPrecision() == TimestampType.DEFAULT_PRECISION
          ? "timestamp"
          : "timestamp(" + timestampType.getPrecision() + ")";
    }

    @Override
    public String visit(LocalZonedTimestampType localZonedTimestampType) {
      return localZonedTimestampType.getPrecision() == LocalZonedTimestampType.DEFAULT_PRECISION
          ? "timestamp_ltz"
          : "timestamp_ltz(" + localZonedTimestampType.getPrecision() + ")";
    }

    @Override
    public String visit(VariantType variantType) {
      return "variant";
    }

    @Override
    public String visit(BlobType blobType) {
      return "blob";
    }

    @Override
    public String visit(ArrayType arrayType) {
      return "array<" + arrayType.getElementType().accept(this) + ">";
    }

    @Override
    public String visit(VectorType vectorType) {
      return "vector<"
          + vectorType.getElementType().accept(this)
          + ","
          + vectorType.getLength()
          + ">";
    }

    @Override
    public String visit(MultisetType multisetType) {
      return "map<" + multisetType.getElementType().accept(this) + ",int>";
    }

    @Override
    public String visit(MapType mapType) {
      return "map<"
          + mapType.getKeyType().accept(this)
          + ","
          + mapType.getValueType().accept(this)
          + ">";
    }

    @Override
    public String visit(RowType rowType) {
      return "struct<"
          + rowType.getFields().stream()
              .map(
                  field ->
                      field.name()
                          + ":"
                          + field.type().accept(this)
                          + (includeStructNullability && !field.type().isNullable()
                              ? " not null"
                              : ""))
              .collect(Collectors.joining(","))
          + ">";
    }
  }
}
