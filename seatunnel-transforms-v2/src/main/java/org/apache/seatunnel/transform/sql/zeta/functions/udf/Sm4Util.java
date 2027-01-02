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

import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.InvalidCipherTextException;
import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.engines.SM4Engine;
import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.modes.CBCBlockCipher;
import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.paddings.PKCS7Padding;
import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.paddings.PaddedBufferedBlockCipher;
import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.params.KeyParameter;
import org.apache.seatunnel.shade.transform.org.bouncycastle.crypto.params.ParametersWithIV;

import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.transform.exception.TransformCommonError;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Shared SM4 engine for the {@code SM4_ENCRYPT} / {@code SM4_DECRYPT} SQL functions. Used by both
 * the Zeta SQL transform UDFs and the Calcite SQL transform UDFs, so the two engines expose the
 * same contract.
 *
 * <p>Wire format: fixed {@code SM4/CBC/PKCS5Padding} (PKCS#5 and PKCS#7 padding are identical for a
 * 16-byte block). The result of {@link #encrypt} and {@link #encryptRandomIv} is raw ciphertext
 * bytes (BYTES), intentionally different from the Base64 string envelope of the existing {@code
 * AES_ENCRYPT}:
 *
 * <ul>
 *   <li>explicit-IV form ({@link #encrypt}): the output is the bare ciphertext, byte-for-byte
 *       interchangeable with any conforming external SM4/CBC implementation;
 *   <li>no-IV form ({@link #encryptRandomIv}): a fresh random 16-byte IV is generated per call and
 *       returned as an {@code IV || ciphertext} prefix, so {@link #decryptRandomIv} can recover it
 *       without an explicit IV.
 * </ul>
 *
 * <p>Key conventions (mirroring the AES functions):
 *
 * <ul>
 *   <li>a key prefixed with {@code base64:} is decoded as a raw SM4 key and must decode to exactly
 *       16 bytes (SM4 is 128-bit only, no 192/256 variants); the length is validated, never
 *       silently zero-padded or folded to fit;
 *   <li>any other key is treated as a passphrase and derived via a single unsalted SHA-256 whose
 *       first 16 bytes are used; derived keys are cached (bounded) so a constant key is derived
 *       once, not per row. The two key forms are not interchangeable.
 * </ul>
 *
 * <p>Failure semantics: only a NULL input value yields NULL. Every other failure (null or blank
 * key, a {@code base64:} key of the wrong length, an explicit NULL IV in the three-argument form,
 * non-scalar input, a string passed where binary ciphertext is expected, malformed ciphertext) is
 * an explicit error; a string ciphertext fed to {@link #decryptRandomIv} or {@link #decrypt} is
 * rejected with a hint pointing at {@code TO_BASE64} storage being display-only. CBC is
 * unauthenticated: a wrong key or corrupted ciphertext may (about once in 256) decrypt to garbage
 * instead of throwing.
 *
 * <p>Error paths never embed the key, plaintext, ciphertext or IV into the exception message; only
 * non-sensitive metadata (argument count, byte length, type name) is included, following the {@link
 * CommonError#illegalArgument(String, String)} convention used across the codebase.
 */
public class Sm4Util {

    private static final String OPERATION_ENCRYPT = "SM4_ENCRYPT";
    private static final String OPERATION_DECRYPT = "SM4_DECRYPT";

    private static final int BLOCK_SIZE = 16;
    private static final int KEY_SIZE = 16;
    private static final String BASE64_PREFIX = "base64:";

    // Bounded cache for derived keys, keyed by the key string. A constant key (the common case)
    // is derived once instead of on every row. Cache hits are lock-free (ConcurrentHashMap.get);
    // only a miss derives and inserts, and eviction removes a single entry when the cap is
    // exceeded rather than clearing the whole map, so residency stays at most roughly
    // KEY_CACHE_MAX_SIZE.
    private static final int KEY_CACHE_MAX_SIZE = 64;
    private static final ConcurrentHashMap<String, byte[]> KEY_CACHE =
            new ConcurrentHashMap<>(KEY_CACHE_MAX_SIZE);

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    private Sm4Util() {}

    /**
     * Encrypts a UTF-8 string with SM4/CBC/PKCS5Padding using a fresh random 16-byte IV.
     *
     * @param value the plaintext, null propagates as null
     * @param key base64-prefixed raw key or passphrase
     * @return {@code IV || ciphertext} raw bytes, or null if the value is null
     */
    public static byte[] encryptRandomIv(String value, String key) {
        if (value == null) {
            return null;
        }
        byte[] keyBytes = resolveKey(key, OPERATION_ENCRYPT);
        byte[] plainBytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] generatedIv = new byte[BLOCK_SIZE];
        SECURE_RANDOM.nextBytes(generatedIv);
        byte[] cipherBytes = process(true, plainBytes, keyBytes, generatedIv);
        byte[] ivAndCipher = new byte[BLOCK_SIZE + cipherBytes.length];
        System.arraycopy(generatedIv, 0, ivAndCipher, 0, BLOCK_SIZE);
        System.arraycopy(cipherBytes, 0, ivAndCipher, BLOCK_SIZE, cipherBytes.length);
        return ivAndCipher;
    }

    /**
     * Encrypts a UTF-8 string with SM4/CBC/PKCS5Padding under an explicit 16-byte IV.
     *
     * @param value the plaintext, null propagates as null
     * @param key base64-prefixed raw key or passphrase
     * @param iv explicit 16-byte IV (its UTF-8 bytes), must not be null
     * @return bare ciphertext raw bytes, or null if the value is null
     */
    public static byte[] encrypt(String value, String key, String iv) {
        if (value == null) {
            return null;
        }
        byte[] keyBytes = resolveKey(key, OPERATION_ENCRYPT);
        byte[] ivBytes = requireExplicitIv(iv, OPERATION_ENCRYPT);
        return process(true, value.getBytes(StandardCharsets.UTF_8), keyBytes, ivBytes);
    }

    /**
     * Decrypts the {@code IV || ciphertext} layout produced by {@link #encryptRandomIv}.
     *
     * @param cipherText raw ciphertext bytes, null propagates as null
     * @param key base64-prefixed raw key or passphrase, must match the encryption key
     * @return the decrypted plaintext, or null if the ciphertext is null
     */
    public static String decryptRandomIv(byte[] cipherText, String key) {
        if (cipherText == null) {
            return null;
        }
        byte[] keyBytes = resolveKey(key, OPERATION_DECRYPT);
        if (cipherText.length < BLOCK_SIZE) {
            throw CommonError.illegalArgument(
                    String.valueOf(cipherText.length),
                    OPERATION_DECRYPT
                            + ": ciphertext too short to carry a 16-byte IV (a Base64 string is "
                            + "not accepted; TO_BASE64 is display-only storage, decode it "
                            + "before calling SM4_DECRYPT)");
        }
        byte[] ivBytes = new byte[BLOCK_SIZE];
        byte[] encrypted = new byte[cipherText.length - BLOCK_SIZE];
        System.arraycopy(cipherText, 0, ivBytes, 0, BLOCK_SIZE);
        System.arraycopy(cipherText, BLOCK_SIZE, encrypted, 0, encrypted.length);
        return decryptBlocks(encrypted, keyBytes, ivBytes);
    }

    /**
     * Decrypts bare SM4/CBC/PKCS5Padding ciphertext bytes under an explicit 16-byte IV.
     *
     * @param cipherText raw ciphertext bytes, null propagates as null
     * @param key base64-prefixed raw key or passphrase, must match the encryption key
     * @param iv explicit 16-byte IV (its UTF-8 bytes), must not be null
     * @return the decrypted plaintext, or null if the ciphertext is null
     */
    public static String decrypt(byte[] cipherText, String key, String iv) {
        if (cipherText == null) {
            return null;
        }
        byte[] keyBytes = resolveKey(key, OPERATION_DECRYPT);
        byte[] ivBytes = requireExplicitIv(iv, OPERATION_DECRYPT);
        return decryptBlocks(cipherText, keyBytes, ivBytes);
    }

    /**
     * Rejects array / map SQL values that would otherwise be stringified and silently encrypted (or
     * used as a key/IV) as garbage. Shared by the Zeta UDFs, which receive untyped argument lists.
     */
    static void rejectNonScalar(Object value, String argName, String operation) {
        if (value.getClass().isArray() || value instanceof Map) {
            throw CommonError.illegalArgument(
                    value.getClass().getName(),
                    operation
                            + ": unsupported input type, "
                            + argName
                            + " must be a scalar string");
        }
    }

    /**
     * Runs the padded CBC transformation over whole blocks. Cipher objects are plain per-use
     * constructions: the BouncyCastle lightweight API holds no global state, so relocation under
     * the SeaTunnel shade package is safe.
     */
    private static byte[] process(
            boolean forEncryption, byte[] input, byte[] keyBytes, byte[] ivBytes) {
        String operation = forEncryption ? OPERATION_ENCRYPT : OPERATION_DECRYPT;
        PaddedBufferedBlockCipher cipher =
                new PaddedBufferedBlockCipher(
                        new CBCBlockCipher(new SM4Engine()), new PKCS7Padding());
        cipher.init(forEncryption, new ParametersWithIV(new KeyParameter(keyBytes), ivBytes));
        try {
            byte[] buffer = new byte[cipher.getOutputSize(input.length)];
            int produced = cipher.processBytes(input, 0, input.length, buffer, 0);
            produced += cipher.doFinal(buffer, produced);
            byte[] output = new byte[produced];
            System.arraycopy(buffer, 0, output, 0, produced);
            return output;
        } catch (InvalidCipherTextException e) {
            // Wrong key or tampered padding; the message never embeds key or ciphertext material.
            throw TransformCommonError.encryptionError(
                    operation
                            + ": decryption failed (wrong key, wrong IV, or corrupted ciphertext)",
                    e);
        } catch (Exception e) {
            throw TransformCommonError.encryptionError(
                    operation + ": " + (forEncryption ? "encryption" : "decryption") + " failed",
                    e);
        }
    }

    /** Validates whole-block ciphertext and runs the padded CBC decryption. */
    private static String decryptBlocks(byte[] encrypted, byte[] keyBytes, byte[] ivBytes) {
        if (encrypted.length == 0) {
            throw CommonError.illegalArgument(
                    String.valueOf(encrypted.length), OPERATION_DECRYPT + ": ciphertext is empty");
        }
        if (encrypted.length % BLOCK_SIZE != 0) {
            throw CommonError.illegalArgument(
                    String.valueOf(encrypted.length),
                    OPERATION_DECRYPT
                            + ": ciphertext length must be a multiple of the 16-byte block size");
        }
        byte[] plainBytes = process(false, encrypted, keyBytes, ivBytes);
        return new String(plainBytes, StandardCharsets.UTF_8);
    }

    /**
     * Resolves the key from either a raw Base64 key or a passphrase, with a bounded cache so a
     * constant key is derived once. See the class Javadoc for the key conventions.
     */
    private static byte[] resolveKey(String key, String operation) {
        if (key == null || key.trim().isEmpty()) {
            throw CommonError.illegalArgument("key", operation + ": key must not be null or blank");
        }
        // Lock-free fast path on a hit; on a miss, putIfAbsent atomically inserts (per-key, not
        // a global lock). A concurrent double-derivation is harmless since the derivation is
        // deterministic.
        byte[] cached = KEY_CACHE.get(key);
        if (cached != null) {
            return cached;
        }
        byte[] derived = buildKey(key, operation);
        byte[] prior = KEY_CACHE.putIfAbsent(key, derived);
        if (prior != null) {
            return prior;
        }
        if (KEY_CACHE.size() > KEY_CACHE_MAX_SIZE) {
            evictOne();
        }
        return derived;
    }

    private static byte[] buildKey(String key, String operation) {
        byte[] keyBytes;
        if (key.startsWith(BASE64_PREFIX)) {
            String base64 = key.substring(BASE64_PREFIX.length()).trim();
            try {
                keyBytes = Base64.getDecoder().decode(base64);
            } catch (IllegalArgumentException e) {
                throw CommonError.illegalArgument(
                        "key", operation + ": base64: key is not valid Base64");
            }
            if (keyBytes.length != KEY_SIZE) {
                throw CommonError.illegalArgument(
                        String.valueOf(keyBytes.length),
                        operation + ": base64: key must be 16 bytes (SM4 is 128-bit only)");
            }
        } else {
            keyBytes = derivePassphraseKey(key, operation);
        }
        return keyBytes;
    }

    private static byte[] derivePassphraseKey(String passphrase, String operation) {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            byte[] digest = sha256.digest(passphrase.getBytes(StandardCharsets.UTF_8));
            byte[] keyBytes = new byte[KEY_SIZE];
            System.arraycopy(digest, 0, keyBytes, 0, KEY_SIZE);
            return keyBytes;
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is mandated by every JDK; if it is missing the runtime is unusable.
            throw TransformCommonError.encryptionError(operation, e);
        }
    }

    /** An explicit IV is required: a null IV is an error, never a fallback to a random IV. */
    private static byte[] requireExplicitIv(String iv, String operation) {
        if (iv == null) {
            throw CommonError.illegalArgument(
                    "iv",
                    operation + ": iv must not be null (omit the argument to use a random IV)");
        }
        byte[] ivBytes = iv.getBytes(StandardCharsets.UTF_8);
        if (ivBytes.length != BLOCK_SIZE) {
            throw CommonError.illegalArgument(
                    String.valueOf(ivBytes.length), operation + ": iv must be 16 bytes");
        }
        return ivBytes;
    }

    private static void evictOne() {
        // Weakly-consistent iterator; removing one entry keeps residency approximately bounded
        // without a global lock and without strict LRU ordering.
        Iterator<String> it = KEY_CACHE.keySet().iterator();
        if (it.hasNext()) {
            it.next();
            it.remove();
        }
    }
}
