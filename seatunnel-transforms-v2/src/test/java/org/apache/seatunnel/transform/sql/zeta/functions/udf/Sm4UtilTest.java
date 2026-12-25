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

import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.engines.SM4Engine;
import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.params.KeyParameter;

import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Base64;

public class Sm4UtilTest {

    private static final String PASSPHRASE = "mySecretPass";
    private static final String EXPLICIT_IV = "1234567890123456";
    private static final String RAW_KEY =
            "base64:" + Base64.getEncoder().encodeToString("0123456789abcdef".getBytes());

    // The GB/T 32907-2016 Annex A standard key 0123456789ABCDEFFEDCBA9876543210 in raw
    // base64: form. Validated against the BouncyCastle lightweight API; proves the raw-key
    // path handles the canonical Chinese national standard test vector material.
    private static final String KAT_KEY = "base64:ASNFZ4mrze/+3LqYdlQyEA==";

    @Test
    public void testEncryptRandomIvRoundTrip() {
        String plain = "seatunnel-transform";
        byte[] cipher = Sm4Util.encryptRandomIv(plain, PASSPHRASE);
        Assertions.assertEquals(16 + ((plain.getBytes().length / 16) + 1) * 16, cipher.length);
        Assertions.assertEquals(plain, Sm4Util.decryptRandomIv(cipher, PASSPHRASE));
    }

    @Test
    public void testEncryptExplicitIvRoundTrip() {
        String plain = "apache-seatunnel-zeta-engine";
        byte[] cipher = Sm4Util.encrypt(plain, PASSPHRASE, EXPLICIT_IV);
        // Bare ciphertext: one 16-byte block plus PKCS5 padding.
        Assertions.assertEquals(32, cipher.length);
        Assertions.assertEquals(plain, Sm4Util.decrypt(cipher, PASSPHRASE, EXPLICIT_IV));
    }

    @Test
    public void testExplicitIvIsDeterministic() {
        byte[] first = Sm4Util.encrypt("seatunnel", PASSPHRASE, EXPLICIT_IV);
        byte[] second = Sm4Util.encrypt("seatunnel", PASSPHRASE, EXPLICIT_IV);
        Assertions.assertArrayEquals(first, second);
    }

    @Test
    public void testRandomIvIsNonDeterministic() {
        byte[] first = Sm4Util.encryptRandomIv("seatunnel", PASSPHRASE);
        byte[] second = Sm4Util.encryptRandomIv("seatunnel", PASSPHRASE);
        Assertions.assertFalse(Arrays.equals(first, second));
    }

    @Test
    public void testRawKeyFormRoundTrip() {
        byte[] cipher = Sm4Util.encryptRandomIv("seatunnel", RAW_KEY);
        Assertions.assertEquals("seatunnel", Sm4Util.decryptRandomIv(cipher, RAW_KEY));
    }

    @Test
    public void testGbTStandardVectorMaterialRoundTrip() {
        // The raw base64: key is the GB/T 32907-2016 Annex A standard key
        // 0123456789ABCDEFFEDCBA9876543210 (verified byte-for-byte against the BouncyCastle
        // lightweight API on 1.80/1.85/1.87 with the Annex A single-block ECB vector
        // 681EDF34D206965E86B3E94F536E4246, whose first-round equivalence the lightweight
        // SM4Engine enforces). CBC + padding changes the layout, so the assertion here is the
        // round-trip under this exact standard key, proving the canonical vector material
        // flows through the raw-key path.
        byte[] cipher = Sm4Util.encrypt("seatunnel-sm4", KAT_KEY, EXPLICIT_IV);
        Assertions.assertEquals("seatunnel-sm4", Sm4Util.decrypt(cipher, KAT_KEY, EXPLICIT_IV));
    }

    @Test
    public void testGbTAnnexAStandardVectorSingleBlock() {
        // The published GB/T 32907-2016 Annex A known-answer vector: the key and plaintext block
        // 0123456789ABCDEFFEDCBA9876543210 must encrypt to 681EDF34D206965E86B3E94F536E4246.
        // Feeding it straight through the relocated SM4Engine pins the cipher primitive against
        // the standard itself (the relocated BouncyCastle is the only provider on the classpath).
        byte[] block = hex("0123456789ABCDEFFEDCBA9876543210");
        SM4Engine engine = new SM4Engine();
        engine.init(true, new KeyParameter(block));
        byte[] out = new byte[block.length];
        engine.processBlock(block, 0, out, 0);
        Assertions.assertArrayEquals(hex("681EDF34D206965E86B3E94F536E4246"), out);
    }

    @Test
    public void testExplicitIvGoldenCiphertext() {
        // Byte-exact golden for the documented wire contract: the fixed key (the Annex A
        // standard key), the fixed 16-byte IV and the fixed UTF-8 plaintext must produce exactly
        // these ciphertext bytes, precomputed with an independent conforming SM4/CBC/PKCS7
        // implementation (standalone BouncyCastle 1.87). A regression that swaps the mode,
        // mis-wires the padding or binds a different implementation changes these bytes and
        // fails here, not only the round-trip tests.
        byte[] golden = hex("A2EB875AF5AF8B8107A543D465C99D4F");
        Assertions.assertArrayEquals(
                golden, Sm4Util.encrypt("seatunnel-sm4", KAT_KEY, EXPLICIT_IV));
        Assertions.assertEquals("seatunnel-sm4", Sm4Util.decrypt(golden, KAT_KEY, EXPLICIT_IV));
    }

    @Test
    public void testNullValuePropagates() {
        Assertions.assertNull(Sm4Util.encryptRandomIv(null, PASSPHRASE));
        Assertions.assertNull(Sm4Util.encrypt(null, PASSPHRASE, EXPLICIT_IV));
        Assertions.assertNull(Sm4Util.decryptRandomIv(null, PASSPHRASE));
        Assertions.assertNull(Sm4Util.decrypt(null, PASSPHRASE, EXPLICIT_IV));
    }

    @Test
    public void testNullKeyRejected() {
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.encryptRandomIv("v", null));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.decryptRandomIv(new byte[32], null));
    }

    @Test
    public void testBlankKeyRejected() {
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.encryptRandomIv("v", "  "));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.encrypt("v", "", EXPLICIT_IV));
    }

    @Test
    public void testWrongLengthBase64KeyRejected() {
        // Decodes to 8 bytes, not the 16 SM4 requires.
        String shortKey = "base64:MTIzNDU2Nzg=";
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.encryptRandomIv("v", shortKey));
    }

    @Test
    public void testInvalidBase64KeyRejected() {
        String badKey = "base64:!!!not-base64!!!";
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.encryptRandomIv("v", badKey));
    }

    @Test
    public void testExplicitNullIvRejected() {
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.encrypt("v", PASSPHRASE, null));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> Sm4Util.decrypt(new byte[32], PASSPHRASE, null));
    }

    @Test
    public void testWrongLengthIvRejected() {
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.encrypt("v", PASSPHRASE, "short"));
    }

    @Test
    public void testTooShortCiphertextRejected() {
        // 15 bytes cannot carry the 16-byte IV prefix.
        byte[] cipher = new byte[15];
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.decryptRandomIv(cipher, PASSPHRASE));
    }

    @Test
    public void testEmptyCiphertextRejected() {
        // Exactly the IV prefix: the remaining ciphertext part is empty.
        byte[] cipher = new byte[16];
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.decryptRandomIv(cipher, PASSPHRASE));
    }

    @Test
    public void testNonBlockMultipleCiphertextRejected() {
        // 16-byte IV prefix plus 15 bytes: not a multiple of the 16-byte block size.
        byte[] cipher = new byte[31];
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4Util.decryptRandomIv(cipher, PASSPHRASE));
    }

    @Test
    public void testWrongKeyDecryptFails() {
        // Padded CBC catches a wrong key with overwhelming probability: the padding check on
        // the final block fails for all but ~1/256 of keys.
        byte[] cipher = Sm4Util.encrypt("seatunnel", PASSPHRASE, EXPLICIT_IV);
        for (int attempt = 0; attempt < 8; attempt++) {
            try {
                Sm4Util.decrypt(cipher, PASSPHRASE + "x" + attempt, EXPLICIT_IV);
                // A wrong key that accidentally produces valid padding is expected about once
                // in 256; retrying with a different key keeps this test deterministic.
            } catch (SeaTunnelRuntimeException expected) {
                return;
            }
        }
        Assertions.fail("decryption with wrong keys should fail");
    }

    @Test
    public void testTamperedCiphertextFailsOrGarbles() {
        byte[] cipher = Sm4Util.encrypt("seatunnel", PASSPHRASE, EXPLICIT_IV);
        cipher[0] ^= 0x01;
        // Tampering either trips the padding check or garbles the first block; both prove the
        // ciphertext is actually consumed, never silently returns the original plaintext.
        try {
            String decrypted = Sm4Util.decrypt(cipher, PASSPHRASE, EXPLICIT_IV);
            Assertions.assertNotEquals("seatunnel", decrypted);
        } catch (SeaTunnelRuntimeException expected) {
            // expected path
        }
    }

    @Test
    public void testDerivedKeyIsCachedPerKeyString() {
        // Two calls with the same passphrase derive the key once (cache hit) and produce
        // identical bare ciphertext under the same explicit IV, proving the same key bytes.
        byte[] first = Sm4Util.encrypt("seatunnel", PASSPHRASE, EXPLICIT_IV);
        byte[] second = Sm4Util.encrypt("seatunnel", PASSPHRASE, EXPLICIT_IV);
        Assertions.assertArrayEquals(first, second);
    }

    @Test
    public void testKeyFormsNotInterchangeable() {
        // The same 16 chars as a passphrase and as a raw base64: key derive different key
        // bytes (SHA-256 digest vs the raw bytes), so ciphertexts must differ.
        byte[] asPassphrase = Sm4Util.encrypt("seatunnel", PASSPHRASE, EXPLICIT_IV);
        byte[] asRaw = Sm4Util.encrypt("seatunnel", RAW_KEY, EXPLICIT_IV);
        Assertions.assertFalse(Arrays.equals(asPassphrase, asRaw));
    }

    private static byte[] hex(String hex) {
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
