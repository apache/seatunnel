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

package org.apache.seatunnel.api.serialization;

import org.apache.seatunnel.common.exception.CommonError;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * How a text based format, such as CSV or text, represents a BYTES value. The writer and the reader
 * must use the same encoding, because an encoded value cannot be told apart from plain text.
 */
public enum BytesEncoding {
    /** Plain UTF-8 text. Bytes that are not valid UTF-8 are replaced and cannot be restored. */
    UTF8 {
        @Override
        public String encode(byte[] value) {
            return new String(value, StandardCharsets.UTF_8);
        }

        @Override
        public byte[] decode(String value, String fieldName) {
            return value.getBytes(StandardCharsets.UTF_8);
        }
    },

    /** Standard Base64, as the JSON format writes it. Every value can be restored. */
    BASE64 {
        @Override
        public String encode(byte[] value) {
            return Base64.getEncoder().encodeToString(value);
        }

        @Override
        public byte[] decode(String value, String fieldName) {
            try {
                return Base64.getDecoder().decode(value);
            } catch (IllegalArgumentException e) {
                // The value itself is left out, it can be sensitive.
                throw CommonError.illegalArgument(
                        fieldName, "decode Base64 bytes, " + e.getMessage());
            }
        }
    };

    public abstract String encode(byte[] value);

    /**
     * Restores the bytes written by {@link #encode(byte[])}.
     *
     * @param value the text read for the field
     * @param fieldName the field name, used in the error message
     */
    public abstract byte[] decode(String value, String fieldName);
}
