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
package org.apache.arrow.driver.jdbc.accessor.impl.numeric;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLDataException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.arrow.driver.jdbc.accessor.ArrowFlightJdbcAccessorFactory;
import org.apache.arrow.driver.jdbc.utils.AccessorTestUtils;
import org.apache.arrow.driver.jdbc.utils.RootAllocatorTestExtension;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class ArrowFlightJdbcBaseIntVectorAccessorTest {

  @RegisterExtension
  public static RootAllocatorTestExtension rootAllocatorTestExtension =
      new RootAllocatorTestExtension();

  private BaseIntVector vector;

  private final AccessorTestUtils.AccessorSupplier<ArrowFlightJdbcBaseIntVectorAccessor>
      accessorSupplier =
          (vector, getCurrentRow) -> {
            ArrowFlightJdbcAccessorFactory.WasNullConsumer noOpWasNullConsumer =
                (boolean wasNull) -> {};
            if (vector instanceof UInt1Vector) {
              return new ArrowFlightJdbcBaseIntVectorAccessor(
                  (UInt1Vector) vector, getCurrentRow, noOpWasNullConsumer);
            } else if (vector instanceof UInt2Vector) {
              return new ArrowFlightJdbcBaseIntVectorAccessor(
                  (UInt2Vector) vector, getCurrentRow, noOpWasNullConsumer);
            } else {
              if (vector instanceof UInt4Vector) {
                return new ArrowFlightJdbcBaseIntVectorAccessor(
                    (UInt4Vector) vector, getCurrentRow, noOpWasNullConsumer);
              } else if (vector instanceof UInt8Vector) {
                return new ArrowFlightJdbcBaseIntVectorAccessor(
                    (UInt8Vector) vector, getCurrentRow, noOpWasNullConsumer);
              } else if (vector instanceof TinyIntVector) {
                return new ArrowFlightJdbcBaseIntVectorAccessor(
                    (TinyIntVector) vector, getCurrentRow, noOpWasNullConsumer);
              } else if (vector instanceof SmallIntVector) {
                return new ArrowFlightJdbcBaseIntVectorAccessor(
                    (SmallIntVector) vector, getCurrentRow, noOpWasNullConsumer);
              } else if (vector instanceof IntVector) {
                return new ArrowFlightJdbcBaseIntVectorAccessor(
                    (IntVector) vector, getCurrentRow, noOpWasNullConsumer);
              } else if (vector instanceof BigIntVector) {
                return new ArrowFlightJdbcBaseIntVectorAccessor(
                    (BigIntVector) vector, getCurrentRow, noOpWasNullConsumer);
              }
            }
            throw new UnsupportedOperationException();
          };

  private final AccessorTestUtils.AccessorIterator<ArrowFlightJdbcBaseIntVectorAccessor>
      accessorIterator = new AccessorTestUtils.AccessorIterator<>(accessorSupplier);

  public static Stream<Arguments> data() {
    return Stream.of(
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createIntVector(),
            "IntVector"),
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createSmallIntVector(),
            "SmallIntVector"),
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createTinyIntVector(),
            "TinyIntVector"),
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createBigIntVector(),
            "BigIntVector"),
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createUInt1Vector(),
            "UInt1Vector"),
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createUInt2Vector(),
            "UInt2Vector"),
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createUInt4Vector(),
            "UInt4Vector"),
        Arguments.of(
            (Supplier<BaseIntVector>) () -> rootAllocatorTestExtension.createUInt8Vector(),
            "UInt8Vector"));
  }

  public void setup(Supplier<BaseIntVector> vectorSupplier) {
    this.vector = vectorSupplier.get();
  }

  /**
   * The value stored at {@code row}, read from the vector itself; unsigned values stay positive.
   */
  private BigDecimal exactValue(int row) {
    return vector instanceof UInt8Vector
        ? new BigDecimal(((UInt8Vector) vector).getObjectNoOverflow(row))
        : BigDecimal.valueOf(vector.getValueAsLong(row));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetBigDecimalMethodFromBaseIntVector(Supplier<BaseIntVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        ArrowFlightJdbcBaseIntVectorAccessor::getBigDecimal,
        (accessor, currentRow) -> equalTo(exactValue(currentRow)));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetStringMethodFromBaseIntVector(Supplier<BaseIntVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        ArrowFlightJdbcBaseIntVectorAccessor::getString,
        (accessor, currentRow) -> equalTo(exactValue(currentRow).toPlainString()));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetBigIntegerFromBaseIntVector(Supplier<BaseIntVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        accessor -> accessor.getObject(BigInteger.class),
        (accessor, currentRow) -> equalTo(exactValue(currentRow).toBigIntegerExact()));
  }

  /**
   * Asserts that {@code getter} returns the exact value when it is within {@code [min, max]} and
   * throws {@link SQLDataException} with SQLState 22003 otherwise, instead of wrapping.
   */
  private <R extends Number> void assertNarrowingGetter(
      AccessorTestUtils.CheckedFunction<ArrowFlightJdbcBaseIntVectorAccessor, R> getter,
      long min,
      long max,
      Function<BigDecimal, R> narrow)
      throws Exception {
    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final BigDecimal expected = exactValue(currentRow);
          if (fits(expected, min, max)) {
            assertEquals(narrow.apply(expected), getter.apply(accessor));
          } else {
            assertOutOfRange(() -> getter.apply(accessor));
          }
        });
  }

  private static boolean fits(BigDecimal value, long min, long max) {
    return value.compareTo(BigDecimal.valueOf(min)) >= 0
        && value.compareTo(BigDecimal.valueOf(max)) <= 0;
  }

  private static void assertOutOfRange(Executable getter) {
    final SQLDataException exception = assertThrows(SQLDataException.class, getter);
    assertEquals("22003", exception.getSQLState());
  }

  @AfterEach
  public void tearDown() {
    this.vector.close();
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldConvertToByteMethodFromBaseIntVector(Supplier<BaseIntVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    assertNarrowingGetter(
        ArrowFlightJdbcBaseIntVectorAccessor::getByte,
        Byte.MIN_VALUE,
        Byte.MAX_VALUE,
        BigDecimal::byteValue);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldConvertToShortMethodFromBaseIntVector(
      Supplier<BaseIntVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    assertNarrowingGetter(
        ArrowFlightJdbcBaseIntVectorAccessor::getShort,
        Short.MIN_VALUE,
        Short.MAX_VALUE,
        BigDecimal::shortValue);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldConvertToIntegerMethodFromBaseIntVector(
      Supplier<BaseIntVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    assertNarrowingGetter(
        ArrowFlightJdbcBaseIntVectorAccessor::getInt,
        Integer.MIN_VALUE,
        Integer.MAX_VALUE,
        BigDecimal::intValue);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldConvertToLongMethodFromBaseIntVector(Supplier<BaseIntVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    assertNarrowingGetter(
        ArrowFlightJdbcBaseIntVectorAccessor::getLong,
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        BigDecimal::longValue);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldConvertToFloatMethodFromBaseIntVector(
      Supplier<BaseIntVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        ArrowFlightJdbcBaseIntVectorAccessor::getFloat,
        (accessor, currentRow) -> equalTo(exactValue(currentRow).floatValue()));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldConvertToDoubleMethodFromBaseIntVector(
      Supplier<BaseIntVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        ArrowFlightJdbcBaseIntVectorAccessor::getDouble,
        (accessor, currentRow) -> equalTo(exactValue(currentRow).doubleValue()));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldConvertToBooleanMethodFromBaseIntVector(
      Supplier<BaseIntVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        ArrowFlightJdbcBaseIntVectorAccessor::getBoolean,
        (accessor, currentRow) -> equalTo(exactValue(currentRow).signum() != 0));
  }

  /**
   * {@code getObject()} returns the same-width class for signed types and the next wider class that
   * holds every value for unsigned types; it throws only for a UInt64 above {@link Long#MAX_VALUE}.
   */
  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectFromBaseIntVector(Supplier<BaseIntVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    final Class<? extends Number> expectedClass;
    if (vector instanceof TinyIntVector) {
      expectedClass = Byte.class;
    } else if (vector instanceof SmallIntVector) {
      expectedClass = Short.class;
    } else if (vector instanceof IntVector
        || vector instanceof UInt1Vector
        || vector instanceof UInt2Vector) {
      expectedClass = Integer.class;
    } else {
      expectedClass = Long.class;
    }
    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final BigDecimal expected = exactValue(currentRow);
          if (fits(expected, Long.MIN_VALUE, Long.MAX_VALUE)) {
            final Object value = accessor.getObject();
            assertInstanceOf(expectedClass, value);
            assertEquals(expected, new BigDecimal(value.toString()));
          } else {
            assertOutOfRange(accessor::getObject);
          }
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectClass(Supplier<BaseIntVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector, ArrowFlightJdbcBaseIntVectorAccessor::getObjectClass, equalTo(Long.class));
  }
}
