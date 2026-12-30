/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.arrow.vector.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.arrow.memory.util.Float16;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

/** Utility class for validating arrow data structures. */
public class Validator {

  /**
   * Validate two arrow schemas are equal.
   *
   * @param schema1 the 1st schema to compare
   * @param schema2 the 2nd schema to compare
   * @throws IllegalArgumentException if they are different.
   */
  public static void compareSchemas(Schema schema1, Schema schema2) {
    if (!schema2.equals(schema1)) {
      throw new IllegalArgumentException("Different schemas:\n" + schema2 + "\n" + schema1);
    }
  }

  /** Validate two Dictionary encodings and dictionaries with id's from the encodings. */
  public static void compareDictionaries(
      List<DictionaryEncoding> encodings1,
      List<DictionaryEncoding> encodings2,
      DictionaryProvider provider1,
      DictionaryProvider provider2) {

    if (encodings1.size() != encodings2.size()) {
      throw new IllegalArgumentException(
          "Different dictionary encoding count:\n" + encodings1.size() + "\n" + encodings2.size());
    }

    for (int i = 0; i < encodings1.size(); i++) {
      if (!encodings1.get(i).equals(encodings2.get(i))) {
        throw new IllegalArgumentException(
            "Different dictionary encodings:\n" + encodings1.get(i) + "\n" + encodings2.get(i));
      }

      long id = encodings1.get(i).getId();
      Dictionary dict1 = provider1.lookup(id);
      Dictionary dict2 = provider2.lookup(id);

      if (dict1 == null || dict2 == null) {
        throw new IllegalArgumentException(
            "The DictionaryProvider did not contain the required "
                + "dictionary with id: "
                + id
                + "\n"
                + dict1
                + "\n"
                + dict2);
      }

      try {
        compareFieldVectors(dict1.getVector(), dict2.getVector());
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Different dictionaries:\n" + dict1 + "\n" + dict2, e);
      }
    }
  }

  /** Validate two dictionary providers are equal in structure and contents. */
  public static void compareDictionaryProviders(
      DictionaryProvider provider1, DictionaryProvider provider2) {
    List<Long> ids1 = new ArrayList(provider1.getDictionaryIds());
    List<Long> ids2 = new ArrayList(provider2.getDictionaryIds());
    java.util.Collections.sort(ids1);
    java.util.Collections.sort(ids2);
    if (!ids1.equals(ids2)) {
      throw new IllegalArgumentException(
          "Different ids in dictionary providers:\n" + ids1 + "\n" + ids2);
    }
    for (long id : ids1) {
      Dictionary dict1 = provider1.lookup(id);
      Dictionary dict2 = provider2.lookup(id);
      try {
        compareFieldVectors(dict1.getVector(), dict2.getVector());
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Different dictionaries:\n" + dict1 + "\n" + dict2, e);
      }
    }
  }

  /**
   * Validate two arrow vectorSchemaRoot are equal.
   *
   * @param root1 the 1st schema to compare
   * @param root2 the 2nd schema to compare
   * @throws IllegalArgumentException if they are different.
   */
  public static void compareVectorSchemaRoot(VectorSchemaRoot root1, VectorSchemaRoot root2) {
    compareSchemas(root2.getSchema(), root1.getSchema());
    if (root1.getRowCount() != root2.getRowCount()) {
      throw new IllegalArgumentException(
          "Different row count:\n" + root1.getRowCount() + " != " + root2.getRowCount());
    }
    List<FieldVector> vectors1 = root1.getFieldVectors();
    List<FieldVector> vectors2 = root2.getFieldVectors();
    if (vectors1.size() != vectors2.size()) {
      throw new IllegalArgumentException(
          "Different column count:\n" + vectors1.toString() + "\n!=\n" + vectors2.toString());
    }
    for (int i = 0; i < vectors1.size(); i++) {
      compareFieldVectors(vectors1.get(i), vectors2.get(i));
    }
  }

  /**
   * Validate two arrow FieldVectors are equal.
   *
   * @param vector1 the 1st VectorField to compare
   * @param vector2 the 2nd VectorField to compare
   * @throws IllegalArgumentException if they are different
   */
  public static void compareFieldVectors(FieldVector vector1, FieldVector vector2) {
    Field field1 = vector1.getField();
    if (!field1.equals(vector2.getField())) {
      throw new IllegalArgumentException(
          "Different Fields:\n" + field1 + "\n!=\n" + vector2.getField());
    }
    int valueCount = vector1.getValueCount();
    if (valueCount != vector2.getValueCount()) {
      throw new IllegalArgumentException(
          "Different value count for field "
              + field1
              + " : "
              + valueCount
              + " != "
              + vector2.getValueCount());
    }
    for (int j = 0; j < valueCount; j++) {
      Object obj1 = vector1.getObject(j);
      Object obj2 = vector2.getObject(j);
      if (!equals(field1, obj1, obj2)) {
        throw new IllegalArgumentException(
            "Different values in column:\n"
                + field1
                + " at index "
                + j
                + ": "
                + obj1
                + " != "
                + obj2);
      }
    }
  }

  /**
   * Compares two values returned by {@code getObject} for vectors of the given field. The values of
   * lists, maps, structs and run-end encoded vectors are compared one by one with the type of the
   * child they come from, so that nested floating point and binary values are compared the same way
   * as top-level ones. Union values are compared with {@link Objects#equals}, because they do not
   * say which child they come from.
   */
  static boolean equals(Field field, final Object o1, final Object o2) {
    final List<Field> children = field.getChildren();
    switch (field.getType().getTypeID()) {
      case List:
      case LargeList:
      case FixedSizeList:
      case ListView:
      case LargeListView:
      case Map:
        if (o1 instanceof List && o2 instanceof List && children.size() == 1) {
          return listEquals(children.get(0), (List<?>) o1, (List<?>) o2);
        }
        break;
      case Struct:
        if (o1 instanceof Map && o2 instanceof Map) {
          return structEquals(children, (Map<?, ?>) o1, (Map<?, ?>) o2);
        }
        break;
      case RunEndEncoded:
        if (children.size() == 2) {
          return equals(children.get(1), o1, o2);
        }
        break;
      default:
        break;
    }
    return equals(field.getType(), o1, o2);
  }

  private static boolean listEquals(Field child, List<?> l1, List<?> l2) {
    if (l1.size() != l2.size()) {
      return false;
    }
    for (int i = 0; i < l1.size(); i++) {
      if (!equals(child, l1.get(i), l2.get(i))) {
        return false;
      }
    }
    return true;
  }

  private static boolean structEquals(List<Field> children, Map<?, ?> m1, Map<?, ?> m2) {
    if (!m1.keySet().equals(m2.keySet())) {
      return false;
    }
    Set<String> names = new HashSet<>();
    for (Field child : children) {
      names.add(child.getName());
    }
    if (names.size() != children.size() || !names.containsAll(m1.keySet())) {
      // The values cannot be matched with their child: compare them as they are.
      return m1.equals(m2);
    }
    for (Field child : children) {
      if (!equals(child, m1.get(child.getName()), m2.get(child.getName()))) {
        return false;
      }
    }
    return true;
  }

  static boolean equals(ArrowType type, final Object o1, final Object o2) {
    if (type instanceof ArrowType.FloatingPoint) {
      ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) type;
      switch (fpType.getPrecision()) {
        case DOUBLE:
          return equalEnough((Double) o1, (Double) o2);
        case SINGLE:
          return equalEnough((Float) o1, (Float) o2);
        case HALF:
          return equalEnough((Short) o1, (Short) o2);
        default:
          throw new UnsupportedOperationException("unsupported precision: " + fpType);
      }
    } else if (type instanceof ArrowType.Binary
        || type instanceof ArrowType.LargeBinary
        || type instanceof ArrowType.FixedSizeBinary) {
      return Arrays.equals((byte[]) o1, (byte[]) o2);
    } else if (o1 instanceof byte[] && o2 instanceof byte[]) {
      return Arrays.equals((byte[]) o1, (byte[]) o2);
    }

    return Objects.equals(o1, o2);
  }

  static boolean equalEnough(Short f1, Short f2) {
    if (f1 == null || f2 == null) {
      return f1 == null && f2 == null;
    }
    float v1 = Float16.toFloat(f1);
    float v2 = Float16.toFloat(f2);
    if (Float.isNaN(v1)) {
      return Float.isNaN(v2);
    }
    return v1 == v2;
  }

  static boolean equalEnough(Float f1, Float f2) {
    if (f1 == null || f2 == null) {
      return f1 == null && f2 == null;
    }
    if (f1.isNaN()) {
      return f2.isNaN();
    }
    if (f1.isInfinite()) {
      return f2.isInfinite() && Math.signum(f1) == Math.signum(f2);
    }
    float average = Math.abs((f1 + f2) / 2);
    float differenceScaled = Math.abs(f1 - f2) / (average == 0.0f ? 1f : average);
    return differenceScaled < 1.0E-6f;
  }

  static boolean equalEnough(Double f1, Double f2) {
    if (f1 == null || f2 == null) {
      return f1 == null && f2 == null;
    }
    if (f1.isNaN()) {
      return f2.isNaN();
    }
    if (f1.isInfinite()) {
      return f2.isInfinite() && Math.signum(f1) == Math.signum(f2);
    }
    double average = Math.abs((f1 + f2) / 2);
    double differenceScaled = Math.abs(f1 - f2) / (average == 0.0d ? 1d : average);
    return differenceScaled < 1.0E-12d;
  }
}
