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

package org.apache.seatunnel.transform.calcite.udf;

import org.apache.seatunnel.transform.sql.zeta.functions.udf.Sm4Util;

import com.google.auto.service.AutoService;

/**
 * SM4 decryption UDF for the Calcite SQL transform. Accepts raw ciphertext bytes (VARBINARY through
 * Calcite's byte[] bridge) and returns the decrypted UTF-8 plaintext; a Base64 string is not
 * accepted. See {@link Sm4Util} for the full wire contract.
 *
 * <p>Null-aware: a NULL key or an explicit NULL IV must fail the call instead of silently
 * short-circuiting to NULL, so eval is registered with null passthrough ({@link
 * NullAwareCalciteUdf}) and rejects those inputs itself.
 */
@AutoService(CalciteUdf.class)
public class Sm4DecryptFunction implements NullAwareCalciteUdf {

    @Override
    public String functionName() {
        return "SM4_DECRYPT";
    }

    /**
     * Two-argument form: the IV is recovered from the 16-byte prefix of the ciphertext.
     *
     * @param cipherText {@code IV || ciphertext} raw bytes, null propagates as null
     * @param key base64-prefixed raw key or passphrase, must match the encryption key
     * @return the decrypted plaintext
     */
    public static String eval(byte[] cipherText, String key) {
        return Sm4Util.decryptRandomIv(cipherText, key);
    }

    /**
     * Three-argument form: the caller supplies the 16-byte IV for the bare-ciphertext layout.
     *
     * @param cipherText bare ciphertext raw bytes, null propagates as null
     * @param key base64-prefixed raw key or passphrase, must match the encryption key
     * @param iv explicit 16-byte IV (UTF-8 bytes)
     * @return the decrypted plaintext
     */
    public static String eval(byte[] cipherText, String key, String iv) {
        return Sm4Util.decrypt(cipherText, key, iv);
    }
}
