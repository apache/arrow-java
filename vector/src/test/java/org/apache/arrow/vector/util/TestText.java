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

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

class TestText {

  private static final byte[] E_ACUTE = {(byte) 0xC3, (byte) 0xA9}; // U+00E9
  private static final byte[] EURO = {(byte) 0xE2, (byte) 0x82, (byte) 0xAC}; // U+20AC

  @Test
  void charAtDecodesMultiByteCharacterEndingAtEndOfValue() {
    Text text = new Text(new byte[] {'a', E_ACUTE[0], E_ACUTE[1], EURO[0], EURO[1], EURO[2]});
    assertEquals('a', text.charAt(0));
    assertEquals(0xE9, text.charAt(1));
    assertEquals(-1, text.charAt(2));
    assertEquals(0x20AC, text.charAt(3));
  }

  @Test
  void charAtRejectsTruncatedCharacterInExactSizeBuffer() {
    Text text = new Text(new byte[] {E_ACUTE[0]});
    assertEquals(-1, text.charAt(0));
  }

  @Test
  void charAtIgnoresStaleBytesAfterShorterValueIsSet() {
    Text text = new Text(E_ACUTE);
    text.set(new byte[] {E_ACUTE[0]});
    assertEquals(-1, text.charAt(0));
  }

  @Test
  void charAtIgnoresStaleBytesOfThreeByteCharacter() {
    Text text = new Text(EURO);
    text.set(new byte[] {EURO[0], EURO[1]});
    assertEquals(-1, text.charAt(0));
    assertEquals(-1, text.charAt(1));
  }

  @Test
  void bytesToCodePointRejectsTruncatedCharacter() {
    assertEquals(-1, Text.bytesToCodePoint(ByteBuffer.wrap(new byte[] {EURO[0], EURO[1]})));
    assertEquals(0x20AC, Text.bytesToCodePoint(ByteBuffer.wrap(EURO)));
  }
}
