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

import dev.vortex.api.FileDecryption;
import dev.vortex.api.FileEncryption;
import java.nio.ByteBuffer;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.ByteBuffers;

final class VortexEncryption {
  private VortexEncryption() {}

  static InputFile rawInputFile(InputFile inputFile) {
    if (inputFile instanceof NativeEncryptionInputFile nativeFile) {
      return nativeFile.encryptedInputFile();
    }

    return inputFile;
  }

  static FileDecryption fileDecryption(InputFile inputFile) {
    if (!(inputFile instanceof NativeEncryptionInputFile nativeFile)) {
      return null;
    }

    NativeEncryptionKeyMetadata keyMetadata = nativeFile.keyMetadata();
    if (keyMetadata == null || keyMetadata.encryptionKey() == null) {
      return null;
    }

    FileDecryption.Builder builder =
        FileDecryption.builder(ByteBuffers.toByteArray(keyMetadata.encryptionKey()));
    if (keyMetadata.aadPrefix() != null) {
      builder.aadPrefix(ByteBuffers.toByteArray(keyMetadata.aadPrefix()));
    }

    return builder.build();
  }

  static FileEncryption fileEncryption(ByteBuffer encryptionKey, ByteBuffer aadPrefix) {
    if (encryptionKey == null) {
      Preconditions.checkState(aadPrefix == null, "AAD prefix set with null encryption key");
      return null;
    }

    FileEncryption.Builder builder = FileEncryption.builder(ByteBuffers.toByteArray(encryptionKey));
    if (aadPrefix != null) {
      builder.aadPrefix(ByteBuffers.toByteArray(aadPrefix));
    }

    return builder.build();
  }
}
