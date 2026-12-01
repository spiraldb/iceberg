/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.vortex;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.Files;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.vortex.GenericVortexReader;
import org.apache.iceberg.data.vortex.GenericVortexWriter;
import org.apache.iceberg.encryption.AesGcmInputFile;
import org.apache.iceberg.encryption.AesGcmOutputFile;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.encryption.NativeEncryptionOutputFile;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestVortexEncryption {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()),
          optional(2, "data", Types.StringType.get()),
          required(3, "score", Types.DoubleType.get()));

  @TempDir private Path temp;

  @ParameterizedTest
  @ValueSource(ints = {16, 24, 32})
  void roundTripByKeyLength(int keyLength) throws IOException {
    byte[] dek = keyBytes(keyLength, 0x11);
    byte[] aad = keyBytes(16, 0x77);
    NativeEncryptionKeyMetadata keyMetadata = keyMetadata(dek, aad);

    OutputFile rawOut = Files.localOutput(temp.resolve("enc-" + keyLength + ".vortex").toFile());
    EncryptedOutputFile encryptedOut = nativeOutput(rawOut, keyMetadata);

    List<Record> expected =
        List.of(record(1L, "alpha", 1.5d), record(2L, "bravo", 2.5d), record(3L, "charlie", 3.5d));

    long fileLength;
    Metrics writtenMetrics;
    try (FileAppender<Record> appender =
        formatModel()
            .writeBuilder(encryptedOut)
            .schema(SCHEMA)
            .content(FileContent.DATA)
            .meta("custom.key", "secret-meta")
            .build()) {
      expected.forEach(appender::add);
      appender.close();
      fileLength = appender.length();
      writtenMetrics = appender.metrics();
    }

    InputFile rawIn = rawOut.toInputFile();
    assertThat(rawIn.getLength()).isEqualTo(fileLength);

    assertThatThrownBy(() -> readAll(rawIn, SCHEMA))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("encrypted");
    assertThatThrownBy(() -> VortexFiles.metadata(rawIn))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("encrypted");
    assertThatThrownBy(() -> VortexFiles.fileMetrics(rawIn, MetricsConfig.getDefault()))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("encrypted");

    InputFile decryptedIn = nativeInput(rawIn, keyMetadata);
    assertThat(readAll(decryptedIn, SCHEMA)).isEqualTo(expected);

    Metrics readMetrics = VortexFiles.fileMetrics(decryptedIn, MetricsConfig.getDefault());
    assertThat(readMetrics.recordCount()).isEqualTo(writtenMetrics.recordCount());
    assertThat(readMetrics.columnSizes()).isEqualTo(writtenMetrics.columnSizes());
    assertThat(readMetrics.valueCounts()).isEqualTo(writtenMetrics.valueCounts());
    assertThat(readMetrics.nullValueCounts()).isEqualTo(writtenMetrics.nullValueCounts());
    assertThat(readMetrics.lowerBounds()).isEqualTo(writtenMetrics.lowerBounds());
    assertThat(readMetrics.upperBounds()).isEqualTo(writtenMetrics.upperBounds());

    Map<String, byte[]> metadata = VortexFiles.metadata(decryptedIn);
    assertThat(new String(metadata.get("custom.key"), StandardCharsets.UTF_8))
        .isEqualTo("secret-meta");

    try (CloseableIterable<Record> filtered =
        formatModel()
            .readBuilder(decryptedIn)
            .project(SCHEMA)
            .split(0, fileLength)
            .filter(Expressions.greaterThan("id", 1L))
            .build()) {
      assertThat(ImmutableList.copyOf(filtered)).isEqualTo(expected.subList(1, 3));
    }
  }

  @Test
  void aadPrefixValidation() throws IOException {
    byte[] dek = keyBytes(32, 0x22);
    byte[] aad = "expected-aad-001".getBytes(StandardCharsets.UTF_8);
    byte[] wrongAad = "wrong-aad-prefix".getBytes(StandardCharsets.UTF_8);

    OutputFile rawOut = Files.localOutput(temp.resolve("aad.vortex").toFile());
    try (FileAppender<Record> appender =
        formatModel()
            .writeBuilder(EncryptedFiles.plainAsEncryptedOutput(rawOut))
            .schema(SCHEMA)
            .content(FileContent.DATA)
            .withFileEncryptionKey(ByteBuffer.wrap(dek))
            .withAADPrefix(ByteBuffer.wrap(aad))
            .build()) {
      appender.add(record(10L, "bound", 4.0d));
    }

    InputFile rawIn = rawOut.toInputFile();
    assertThatThrownBy(() -> readAll(nativeInput(rawIn, keyMetadata(dek, null)), SCHEMA))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("AAD prefix");
    assertThatThrownBy(() -> readAll(nativeInput(rawIn, keyMetadata(dek, wrongAad)), SCHEMA))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("decrypt");

    assertThat(readAll(nativeInput(rawIn, keyMetadata(dek, aad)), SCHEMA))
        .containsExactly(record(10L, "bound", 4.0d));

    assertThatThrownBy(
            () ->
                formatModel()
                    .writeBuilder(
                        EncryptedFiles.plainAsEncryptedOutput(
                            Files.localOutput(temp.resolve("missing-key.vortex").toFile())))
                    .schema(SCHEMA)
                    .content(FileContent.DATA)
                    .withAADPrefix(ByteBuffer.wrap(aad))
                    .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("AAD prefix set with null encryption key");
  }

  @Test
  void renamedColumnBindsByFieldIdWhenEncrypted() throws IOException {
    byte[] dek = keyBytes(32, 0x44);
    byte[] aad = keyBytes(16, 0x55);
    NativeEncryptionKeyMetadata keyMetadata = keyMetadata(dek, aad);

    OutputFile rawOut = Files.localOutput(temp.resolve("renamed.vortex").toFile());
    try (FileAppender<Record> appender =
        formatModel()
            .writeBuilder(nativeOutput(rawOut, keyMetadata))
            .schema(SCHEMA)
            .content(FileContent.DATA)
            .build()) {
      appender.add(record(7L, "payload-value", 9.25d));
    }

    Schema renamed =
        new Schema(
            required(1, "row_id", Types.LongType.get()),
            optional(2, "payload", Types.StringType.get()),
            required(3, "points", Types.DoubleType.get()));

    List<Record> rows = readAll(nativeInput(rawOut.toInputFile(), keyMetadata), renamed);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getField("row_id")).isEqualTo(7L);
    assertThat(rows.get(0).getField("payload")).isEqualTo("payload-value");
    assertThat(rows.get(0).getField("points")).isEqualTo(9.25d);
  }

  @Test
  void aesStreamEncryptionFallback() throws IOException {
    byte[] dek = keyBytes(16, 0x61);
    byte[] aad = keyBytes(16, 0x62);
    OutputFile rawOut = Files.localOutput(temp.resolve("stream.vortex").toFile());
    AesGcmOutputFile streamOut = new AesGcmOutputFile(rawOut, dek, aad);
    EncryptedOutputFile nonNativeOut =
        EncryptedFiles.encryptedOutput(streamOut, EncryptionKeyMetadata.empty());

    List<Record> expected = List.of(record(1L, "s1", 1.0d), record(2L, "s2", 2.0d));
    FileAppender<Record> appender =
        formatModel().writeBuilder(nonNativeOut).schema(SCHEMA).content(FileContent.DATA).build();
    try (FileAppender<Record> closing = appender) {
      expected.forEach(closing::add);
    }

    InputFile rawIn = rawOut.toInputFile();
    assertThat(appender.length()).isEqualTo(rawIn.getLength());

    AesGcmInputFile streamIn = new AesGcmInputFile(rawIn, dek, aad, appender.length());
    assertThat(readAll(streamIn, SCHEMA)).isEqualTo(expected);
  }

  private static NativeEncryptionKeyMetadata keyMetadata(byte[] key, byte[] aadPrefix) {
    return new NativeEncryptionKeyMetadata() {
      @Override
      public ByteBuffer encryptionKey() {
        return ByteBuffer.wrap(key);
      }

      @Override
      public ByteBuffer aadPrefix() {
        return aadPrefix != null ? ByteBuffer.wrap(aadPrefix) : null;
      }

      @Override
      public ByteBuffer buffer() {
        return ByteBuffer.allocate(0);
      }

      @Override
      public EncryptionKeyMetadata copy() {
        return this;
      }
    };
  }

  private static NativeEncryptionOutputFile nativeOutput(
      OutputFile raw, NativeEncryptionKeyMetadata keyMetadata) {
    return new NativeEncryptionOutputFile() {
      @Override
      public NativeEncryptionKeyMetadata keyMetadata() {
        return keyMetadata;
      }

      @Override
      public OutputFile encryptingOutputFile() {
        throw new AssertionError("Native encryption must use plainOutputFile()");
      }

      @Override
      public OutputFile plainOutputFile() {
        return raw;
      }
    };
  }

  private static NativeEncryptionInputFile nativeInput(
      InputFile raw, NativeEncryptionKeyMetadata keyMetadata) {
    return new NativeEncryptionInputFile() {
      @Override
      public InputFile encryptedInputFile() {
        return raw;
      }

      @Override
      public NativeEncryptionKeyMetadata keyMetadata() {
        return keyMetadata;
      }

      @Override
      public long getLength() {
        return raw.getLength();
      }

      @Override
      public SeekableInputStream newStream() {
        return raw.newStream();
      }

      @Override
      public String location() {
        return raw.location();
      }

      @Override
      public boolean exists() {
        return raw.exists();
      }
    };
  }

  private static List<Record> readAll(InputFile inputFile, Schema schema) throws IOException {
    try (CloseableIterable<Record> iterable =
        formatModel().readBuilder(inputFile).project(schema).build()) {
      return ImmutableList.copyOf(iterable);
    }
  }

  private static Record record(long id, String data, double score) {
    GenericRecord record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    record.setField("score", score);
    return record;
  }

  private static byte[] keyBytes(int length, int seed) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (seed + i * 5);
    }

    return bytes;
  }

  private static VortexFormatModel<Record, StructType, VortexRowReader<?>> formatModel() {
    return VortexFormatModel.create(
        Record.class,
        StructType.class,
        (icebergSchema, fileSchema, engineSchema) -> GenericVortexWriter.buildWriter(icebergSchema),
        (VortexFormatModel.ReaderFunction<Record>) GenericVortexReader::buildReader);
  }
}
