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

package org.apache.seatunnel.transform.encrypt.encryptor;

import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AesCbcEncryptorTest {

    private AesCbcEncryptor encryptor;

    private static final String TEST_KEY =
            "base64:"
                    + Base64.getEncoder()
                            .encodeToString("1234567890123456".getBytes(StandardCharsets.UTF_8));

    @BeforeEach
    void setUp() {
        encryptor = new AesCbcEncryptor();
        encryptor.init(TEST_KEY);
    }

    @Test
    void testEncryptAndDecrypt() {
        String plain = "test-text";

        String cipher = encryptor.encrypt(plain);

        assertEquals(plain, encryptor.decrypt(cipher));
    }

    @Test
    void testDecryptWithInvalidBase64CipherText() {
        String invalidCipherText = "not-base64!!!";
        SeaTunnelRuntimeException ex =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> encryptor.decrypt(invalidCipherText));

        assertEquals(CommonErrorCode.ILLEGAL_ARGUMENT, ex.getSeaTunnelErrorCode());
        assertTrue(ex.getMessage().contains("Invalid Base64 encoding in encrypted value"));
        assertFalse(ex.getMessage().contains(invalidCipherText));
    }
}
