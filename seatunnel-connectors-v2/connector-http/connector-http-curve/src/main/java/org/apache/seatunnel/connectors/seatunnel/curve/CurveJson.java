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
package org.apache.seatunnel.connectors.seatunnel.curve;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonToken;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;

/**
 * Extracts one complete chain object without materializing the protocol response.
 *
 * <p>The parser visits the entire document and the generator preserves numeric token text and
 * native field order in the selected object.
 */
final class CurveJson {
    private final JsonFactory json =
            new JsonFactory()
                    .disable(JsonFactory.Feature.CANONICALIZE_FIELD_NAMES)
                    .disable(JsonFactory.Feature.INTERN_FIELD_NAMES)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .setStreamReadConstraints(
                            StreamReadConstraints.builder()
                                    .maxNestingDepth(90)
                                    .maxNumberLength(1000)
                                    .maxStringLength(16777216)
                                    .build());
    private final int recordLimit;

    CurveJson(int recordLimit) {
        this.recordLimit = recordLimit;
    }

    /**
     * Reads to EOF before returning the selected chain.
     *
     * <p>This prevents a valid chain prefix from masking a truncated or malformed suffix.
     */
    String select(Reader input) throws IOException {
        try (JsonParser parser = json.createParser(input)) {
            expect(parser.nextToken(), JsonToken.START_OBJECT, "expected a protocol object");
            String selected = null;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = fieldValue(parser);
                if ("chainTvls".equals(field)) {
                    selected = selectChain(parser);
                } else {
                    parser.skipChildren();
                }
            }
            if (parser.nextToken() != null) {
                throw malformed("unexpected trailing JSON");
            }
            if (selected == null) {
                throw malformed("missing Plume Mainnet chain");
            }
            return selected;
        }
    }

    /**
     * Recognizes the provider's permanent Pro authentication failure.
     *
     * <p>The transport supplies a separately bounded error body and keeps its text private.
     */
    boolean rejectedProKey(Reader input) throws IOException {
        try (JsonParser parser = json.createParser(input)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return false;
            }
            boolean rejected = false;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = fieldValue(parser);
                if ("error".equals(field) && parser.currentToken() == JsonToken.VALUE_STRING) {
                    rejected = "API Key is wrong".equals(parser.getText());
                } else {
                    parser.skipChildren();
                }
            }
            return parser.nextToken() == null && rejected;
        }
    }

    private String selectChain(JsonParser parser) throws IOException {
        expect(parser.currentToken(), JsonToken.START_OBJECT, "chainTvls must be an object");
        String selected = null;
        while (parser.nextToken() != JsonToken.END_OBJECT) {
            String field = fieldValue(parser);
            if (CurveConfig.CHAIN.equals(field)) {
                selected = readRecord(parser);
            } else {
                parser.skipChildren();
            }
        }
        return selected;
    }

    private String readRecord(JsonParser parser) throws IOException {
        expect(parser.currentToken(), JsonToken.START_OBJECT, "Plume Mainnet must be an object");
        RecordBuffer buffer = new RecordBuffer(recordLimit);
        try (JsonGenerator out = json.createGenerator(buffer)) {
            out.writeStartObject();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String key = fieldValue(parser);
                out.writeFieldName(key);
                if ("tvl".equals(key) && parser.currentToken() != JsonToken.VALUE_NULL) {
                    writeTvl(parser, out);
                } else {
                    writeValue(parser, out);
                }
            }
            out.writeEndObject();
        }
        return buffer.toString(StandardCharsets.UTF_8);
    }

    /**
     * Validates native TVL types and preserves nullable array entries and extension fields.
     *
     * <p>Dates retain the provider's seconds representation. Liquidity retains original precision.
     */
    private static void writeTvl(JsonParser parser, JsonGenerator out) throws IOException {
        expect(parser.currentToken(), JsonToken.START_ARRAY, "tvl must be an array or null");
        out.writeStartArray();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (parser.currentToken() == JsonToken.VALUE_NULL) {
                out.writeNull();
                continue;
            }
            expect(
                    parser.currentToken(),
                    JsonToken.START_OBJECT,
                    "TVL point must be an object or null");
            out.writeStartObject();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String key = fieldValue(parser);
                JsonToken value = parser.currentToken();
                if (("date".equals(key) || "totalLiquidityUSD".equals(key))
                        && value != JsonToken.VALUE_NULL
                        && !value.isNumeric()) {
                    throw malformed("TVL date and liquidity must be numeric or null");
                }
                out.writeFieldName(key);
                writeValue(parser, out);
            }
            out.writeEndObject();
        }
        out.writeEndArray();
    }

    private static String fieldValue(JsonParser parser) throws IOException {
        expect(parser.currentToken(), JsonToken.FIELD_NAME, "expected a JSON object field");
        String key = parser.currentName();
        if (parser.nextToken() == null) {
            throw malformed("missing JSON field value");
        }
        return key;
    }

    private static void writeValue(JsonParser parser, JsonGenerator out) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == null) {
            throw malformed("incomplete selected JSON value");
        }
        switch (token) {
            case START_OBJECT:
                out.writeStartObject();
                while (parser.nextToken() != JsonToken.END_OBJECT) {
                    out.writeFieldName(fieldValue(parser));
                    writeValue(parser, out);
                }
                out.writeEndObject();
                break;
            case START_ARRAY:
                out.writeStartArray();
                while (parser.nextToken() != JsonToken.END_ARRAY) {
                    writeValue(parser, out);
                }
                out.writeEndArray();
                break;
            case VALUE_STRING:
                out.writeString(parser.getText());
                break;
            case VALUE_NUMBER_INT:
            case VALUE_NUMBER_FLOAT:
                out.writeNumber(parser.getText());
                break;
            case VALUE_TRUE:
                out.writeBoolean(true);
                break;
            case VALUE_FALSE:
                out.writeBoolean(false);
                break;
            case VALUE_NULL:
                out.writeNull();
                break;
            default:
                throw malformed("unexpected selected JSON value");
        }
    }

    private static void expect(JsonToken actual, JsonToken expected, String reason) {
        if (actual != expected) {
            throw malformed(reason);
        }
    }

    private static CurveException malformed(String reason) {
        return new CurveException(reason);
    }

    /**
     * Caps the selected object before any UTF-8 bytes can exceed the independent record limit.
     *
     * <p>Large unrelated branches are consumed directly from the parser's stream.
     */
    private static final class RecordBuffer extends ByteArrayOutputStream {
        private final int limit;

        RecordBuffer(int limit) {
            super(Math.min(limit, 8192));
            this.limit = limit;
        }

        @Override
        public synchronized void write(int item) {
            requireRoom(1);
            super.write(item);
        }

        @Override
        public synchronized void write(byte[] items, int offset, int length) {
            requireRoom(length);
            super.write(items, offset, length);
        }

        private void requireRoom(int length) {
            if (length > limit - size()) {
                throw new CurveException("selected chain exceeds max_record_bytes");
            }
        }
    }
}
