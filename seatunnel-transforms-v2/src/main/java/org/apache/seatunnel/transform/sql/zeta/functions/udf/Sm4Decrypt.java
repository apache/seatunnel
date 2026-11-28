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
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.transform.sql.zeta.ZetaUDF;

import com.google.auto.service.AutoService;

import java.util.List;

/**
 * SM4 decryption UDF for the Zeta SQL transform. Accepts raw ciphertext bytes (BYTES) and returns
 * the decrypted UTF-8 plaintext as a string; a Base64 string is not accepted. See {@link Sm4Util}
 * for the full wire contract.
 */
@AutoService(ZetaUDF.class)
public class Sm4Decrypt implements ZetaUDF {

    private static final String OPERATION = "SM4_DECRYPT";

    @Override
    public String functionName() {
        return OPERATION;
    }

    @Override
    public SeaTunnelDataType<?> resultType(List<SeaTunnelDataType<?>> argsType) {
        return BasicType.STRING_TYPE;
    }

    /**
     * Decrypts raw SM4/CBC/PKCS5Padding ciphertext bytes.
     *
     * @param args [ciphertext, key[, iv]]
     * @return the decrypted plaintext, or null if the ciphertext is null
     */
    @Override
    public Object evaluate(List<Object> args) {
        if (args.size() < 2 || args.size() > 3) {
            throw CommonError.illegalArgument(
                    String.valueOf(args.size()), OPERATION + " expects 2 or 3 arguments");
        }
        Object value = args.get(0);
        if (value == null) {
            return null;
        }
        if (!(value instanceof byte[])) {
            throw CommonError.illegalArgument(
                    value.getClass().getName(),
                    OPERATION
                            + ": ciphertext must be BINARY (a Base64 string is not accepted; "
                            + "TO_BASE64 is display-only storage, decode it before calling "
                            + "SM4_DECRYPT)");
        }
        Object keyArg = args.get(1);
        if (keyArg == null) {
            throw CommonError.illegalArgument("key", OPERATION + ": key must not be null");
        }
        Sm4Util.rejectNonScalar(keyArg, "key", OPERATION);
        if (args.size() == 3) {
            Object ivArg = args.get(2);
            if (ivArg == null) {
                throw CommonError.illegalArgument(
                        "iv",
                        OPERATION + ": iv must not be null (omit the argument to use a random IV)");
            }
            Sm4Util.rejectNonScalar(ivArg, "iv", OPERATION);
            return Sm4Util.decrypt((byte[]) value, keyArg.toString(), ivArg.toString());
        }
        return Sm4Util.decryptRandomIv((byte[]) value, keyArg.toString());
    }
}
