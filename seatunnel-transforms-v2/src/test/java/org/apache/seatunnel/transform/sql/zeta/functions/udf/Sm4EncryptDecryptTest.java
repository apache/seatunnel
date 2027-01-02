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

package org.apache.seatunnel.transform.sql.zeta.functions.udf;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Sm4EncryptDecryptTest {

    private static final String KEY = "mySecretPass";
    private static final String IV = "1234567890123456";

    private static List<SeaTunnelDataType<?>> argsType() {
        return Arrays.asList(BasicType.STRING_TYPE, BasicType.STRING_TYPE);
    }

    @Test
    public void testFunctionNamesAndResultTypes() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Assertions.assertEquals("SM4_ENCRYPT", encrypt.functionName());
        Assertions.assertEquals(PrimitiveByteArrayType.INSTANCE, encrypt.resultType(argsType()));

        Sm4Decrypt decrypt = new Sm4Decrypt();
        Assertions.assertEquals("SM4_DECRYPT", decrypt.functionName());
        Assertions.assertEquals(BasicType.STRING_TYPE, decrypt.resultType(argsType()));
    }

    @Test
    public void testEncryptRandomIvDecryptRoundTrip() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Sm4Decrypt decrypt = new Sm4Decrypt();

        Object cipher = encrypt.evaluate(Arrays.asList("seatunnel-transform", KEY));
        Assertions.assertTrue(cipher instanceof byte[]);
        // Random-IV envelope: 16-byte IV prefix plus at least one padded block.
        Assertions.assertTrue(((byte[]) cipher).length > 16);
        Assertions.assertEquals(
                "seatunnel-transform", decrypt.evaluate(Arrays.asList(cipher, KEY)));
    }

    @Test
    public void testEncryptExplicitIvDecryptRoundTrip() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Sm4Decrypt decrypt = new Sm4Decrypt();

        Object cipher = encrypt.evaluate(Arrays.asList("seatunnel-transform", KEY, IV));
        Assertions.assertTrue(cipher instanceof byte[]);
        // Bare-ciphertext envelope: no IV prefix, only the padded block(s).
        Assertions.assertEquals(32, ((byte[]) cipher).length);
        Assertions.assertEquals(
                "seatunnel-transform", decrypt.evaluate(Arrays.asList(cipher, KEY, IV)));
    }

    @Test
    public void testNullValueEncryptsAndDecryptsToNull() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Sm4Decrypt decrypt = new Sm4Decrypt();

        Assertions.assertNull(encrypt.evaluate(Arrays.asList(null, KEY)));
        Assertions.assertNull(encrypt.evaluate(Arrays.asList(null, KEY, IV)));
        Assertions.assertNull(decrypt.evaluate(Arrays.asList(null, KEY)));
        Assertions.assertNull(decrypt.evaluate(Arrays.asList(null, KEY, IV)));
    }

    @Test
    public void testWrongArgumentCountRejected() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> encrypt.evaluate(Collections.singletonList("only-one")));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> encrypt.evaluate(Arrays.asList("v", KEY, IV, "extra")));
        Sm4Decrypt decrypt = new Sm4Decrypt();
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> decrypt.evaluate(Arrays.asList("cipher-as-string", KEY, IV, "extra")));
    }

    @Test
    public void testNullKeyRejected() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> encrypt.evaluate(Arrays.asList("v", null)));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> encrypt.evaluate(Arrays.asList("v", null, IV)));

        Sm4Decrypt decrypt = new Sm4Decrypt();
        byte[] cipher = (byte[]) encrypt.evaluate(Arrays.asList("v", KEY));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> decrypt.evaluate(Arrays.asList(cipher, null)));
    }

    @Test
    public void testNullIvRejected() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> encrypt.evaluate(Arrays.asList("v", KEY, null)));

        Sm4Decrypt decrypt = new Sm4Decrypt();
        byte[] cipher = (byte[]) encrypt.evaluate(Arrays.asList("v", KEY, IV));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> decrypt.evaluate(Arrays.asList(cipher, KEY, null)));
    }

    @Test
    public void testNonScalarValueRejected() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Map<String, String> mapValue = new HashMap<>();
        mapValue.put("k", "v");
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> encrypt.evaluate(Arrays.asList(mapValue, KEY)));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> encrypt.evaluate(Arrays.asList(new String[] {"a"}, KEY)));
    }

    @Test
    public void testStringCiphertextRejectedWithHint() {
        Sm4Decrypt decrypt = new Sm4Decrypt();
        SeaTunnelRuntimeException error =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> decrypt.evaluate(Arrays.asList("ciphertext-as-string", KEY)));
        Assertions.assertTrue(
                error.getMessage().contains("must be BINARY"),
                "error should reject non-binary ciphertext: " + error.getMessage());
    }

    @Test
    public void testDecryptWrongKeyFails() {
        Sm4Encrypt encrypt = new Sm4Encrypt();
        Sm4Decrypt decrypt = new Sm4Decrypt();
        byte[] cipher = (byte[]) encrypt.evaluate(Arrays.asList("seatunnel", KEY, IV));
        for (int attempt = 0; attempt < 8; attempt++) {
            try {
                decrypt.evaluate(Arrays.asList(cipher, KEY + "-wrong-" + attempt, IV));
                // A wrong key that accidentally produces valid padding is expected about once
                // in 256; retrying with a different key keeps this test deterministic.
            } catch (SeaTunnelRuntimeException expected) {
                return;
            }
        }
        Assertions.fail("decryption with wrong keys should fail");
    }
}
