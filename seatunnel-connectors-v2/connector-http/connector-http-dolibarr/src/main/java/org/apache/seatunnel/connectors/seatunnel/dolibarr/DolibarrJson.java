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

package org.apache.seatunnel.connectors.seatunnel.dolibarr;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrConfig.Resource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Validates one bounded Dolibarr API response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class DolibarrJson {
    private static final int MAX_TOKENS = 2_000_000;
    private static final ObjectMapper JSON =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxNestingDepth(80)
                                                    .maxNumberLength(256)
                                                    .maxStringLength(32 * 1024 * 1024)
                                                    .build())
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    private DolibarrJson() {}

    /**
     * Parses one bounded UTF-8 response envelope.
     *
     * <p>A streaming token limit caps sparse input that would otherwise allocate many tree nodes
     * even within the wire-byte budget.
     */
    static JsonNode parse(byte[] bytes) throws Failure {
        JsonNode root;
        try {
            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes));
            try (JsonParser parser = JSON.getFactory().createParser(bytes)) {
                int count = 0;
                while (parser.nextToken() != null) {
                    if (++count > MAX_TOKENS) {
                        throw failure("response exceeds the JSON token limit");
                    }
                }
            }
            root = JSON.readTree(bytes);
        } catch (CharacterCodingException ignored) {
            throw failure("response is not valid UTF-8 JSON");
        } catch (Failure error) {
            throw error;
        } catch (IOException | RuntimeException ignored) {
            throw failure("invalid JSON response");
        }
        if (root == null || !(root.isObject() || root.isArray())) {
            throw failure("response must be a JSON object or array");
        }
        return root;
    }

    private static final Pattern DIGITS = Pattern.compile("[0-9]{1,19}");

    static JsonNode emptyCollection(byte[] body, String expected) throws Failure {
        JsonNode error = parse(body).path("error");
        JsonNode code = error.path("code");
        String message = error.path("message").textValue();
        if (code.isIntegralNumber()
                && code.canConvertToInt()
                && code.intValue() == 404
                && (expected.equals(message) || ("Not Found: " + expected).equals(message))) {
            return JSON.createArrayNode();
        }
        return null;
    }

    /**
     * Validates one native page or child collection before publishing any row.
     *
     * <p>Inventory digests cover parent identity and timestamp. Leaf digests cover the exact
     * projected data and whether the current page has more rows.
     */
    static Page page(
            JsonNode root,
            DolibarrConfig config,
            Resource route,
            int number,
            boolean inventory,
            String parent,
            Long parentModified)
            throws Failure {
        List<JsonNode> rows = new ArrayList<>();
        boolean next = false;
        int maximum = route.paged() ? config.pageSize : 10000;
        if (route == Resource.COMPANY) {
            if (!root.isObject()
                    || root.has("error")
                    || !(root.has("name") || root.has("id") || root.has("entity"))) {
                throw failure("company endpoint must return a profile object");
            }
            rows.add(root);
        } else if (route.paged() && root.isObject()) {
            JsonNode payload = root.path("data");
            arrayRows(rows, payload, maximum);
            next = nextPage(root.path("pagination"), rows.size(), config.pageSize, number);
        } else if (route == Resource.PRODUCT_CATEGORY_IDS && root.isObject()) {
            if (root.size() > maximum) {
                throw failure("child collection exceeds its row bound");
            }
            var entries = root.fields();
            while (entries.hasNext()) {
                var entry = entries.next();
                if (!DIGITS.matcher(entry.getKey()).matches()) {
                    throw failure("category relation collection has an invalid sparse index");
                }
                rows.add(entry.getValue());
            }
        } else {
            arrayRows(rows, root, maximum);
            next = route.paged() && rows.size() == maximum;
        }
        MessageDigest digest = sha256();
        digestPart(digest, Boolean.toString(next));
        List<Item> items = new ArrayList<>(rows.size());
        for (JsonNode row : rows) {
            if (!row.isObject() || row.has("error")) {
                throw failure("REST resource records must be JSON objects");
            }
            String id = identity(row, route);
            Long modified = route.paged() ? modified(row, route) : parentModified;
            boolean included = true;
            if (config.first != null && route.paged()) {
                if (modified == null) {
                    throw failure("record is missing the modification time used by start_date");
                }
                included = modified >= config.first;
            }
            verifyParent(row, route, parent);
            String data = inventory ? null : projection((ObjectNode) row, route, parent).toString();
            if (inventory) {
                digestPart(digest, id);
                digestPart(digest, String.valueOf(modified));
            } else {
                digestPart(digest, data);
            }
            items.add(included ? new Item(id, modified, data) : null);
        }
        return new Page(items, next, hex(digest.digest()));
    }

    private static void arrayRows(List<JsonNode> rows, JsonNode node, int cap) throws Failure {
        if (!node.isArray() || node.size() > cap) {
            throw failure("invalid or oversized REST resource collection");
        }
        node.forEach(rows::add);
    }

    private static boolean nextPage(JsonNode metadata, int rows, int limit, int page)
            throws Failure {
        int echoedPage = count(metadata.path("page"));
        int echoedLimit = count(metadata.path("limit"));
        int pages = count(metadata.path("page_count"));
        if (echoedPage != page || echoedLimit != limit || (rows > 0 && pages <= page)) {
            throw failure("pagination metadata conflicts with the requested page");
        }
        return (long) page + 1 < pages;
    }

    private static int count(JsonNode node) throws Failure {
        if (node.isNumber()) {
            try {
                int value = node.decimalValue().intValueExact();
                if (value >= 0) {
                    return value;
                }
            } catch (ArithmeticException ignored) {
                // Page coordinates must be exact finite integers.
            }
        }
        throw failure("invalid pagination metadata");
    }

    private static String identity(JsonNode row, Resource route) throws Failure {
        if (route.payments()) {
            JsonNode ref = row.path("ref");
            if (ref.isMissingNode()
                    || ref.isNull()
                    || (ref.isTextual() && ref.textValue().isBlank())) {
                return null;
            }
            String value = ref.textValue();
            if (value == null
                    || value.length() > 256
                    || !value.chars().noneMatch(Character::isISOControl)) {
                throw failure("payment reference is invalid");
            }
            return value;
        }
        JsonNode key = row.path("id");
        if (key.isMissingNode() || key.isNull()) {
            key = row.path("rowid");
        }
        if (route == Resource.COMPANY && (key.isNull() || key.isMissingNode())) {
            return null;
        }
        return numericId(key, route == Resource.COMPANY);
    }

    private static String numericId(JsonNode key, boolean zeroAllowed) throws Failure {
        Long id = whole(key);
        if (id == null || id < (zeroAllowed ? 0 : 1)) {
            throw failure("resource record has an invalid numeric ID");
        }
        return id.toString();
    }

    private static Long whole(JsonNode node) {
        if (node.isIntegralNumber() && node.canConvertToLong()) {
            return node.longValue();
        }
        if (node.isTextual() && DIGITS.matcher(node.textValue()).matches()) {
            try {
                return Long.parseLong(node.textValue());
            } catch (NumberFormatException ignored) {
                // Treat every out-of-range provider number as invalid.
            }
        }
        return null;
    }

    private static Long modified(JsonNode row, Resource route) throws Failure {
        JsonNode node = row.path(route.timestamp);
        if (route == Resource.SUPPLIER_INVOICES && absent(node)) {
            node = row.path("date_modification");
        }
        if (absent(node)) {
            return null;
        }
        Long value = whole(node);
        if (value == null || value < 0 || value > 253402300799L) {
            throw failure("resource record has an invalid epoch-second modification time");
        }
        return value;
    }

    private static boolean absent(JsonNode node) {
        return node.isNull()
                || node.isMissingNode()
                || (node.isTextual() && node.textValue().isBlank());
    }

    private static void verifyParent(JsonNode row, Resource route, String parent) throws Failure {
        String field = null;
        if (route == Resource.CUSTOMER_INVOICE_LINES) {
            field = "fk_facture";
        } else if (route == Resource.SUPPLIER_INVOICE_LINES) {
            field = "fk_facture_fourn";
        }
        if (field != null
                && row.hasNonNull(field)
                && !parent.equals(numericId(row.get(field), false))) {
            throw failure("invoice line belongs to another invoice");
        }
    }

    private static ObjectNode projection(ObjectNode row, Resource route, String parent) {
        switch (route) {
            case PRODUCTS:
                alias(row, "product_id", "id");
                break;
            case PRODUCT_CATEGORIES:
                alias(row, "category_id", "id");
                removeMapId(row);
                break;
            case PRODUCT_CATEGORY_IDS:
                alias(row, "category_id", "id");
                row.put("product_id", parent);
                row.remove(
                        List.of(
                                "label",
                                "description",
                                "position",
                                "socid",
                                "visible",
                                "type",
                                "entity"));
                break;
            case CUSTOMERS:
                alias(row, "customer_id", "id");
                break;
            case SUPPLIERS:
                alias(row, "supplier_id", "id");
                break;
            case USERS:
                alias(row, "user_id", "id");
                row.remove(
                        List.of(
                                "pass",
                                "pass_indatabase",
                                "pass_indatabase_crypted",
                                "pass_temp",
                                "api_key",
                                "clicktodial_password",
                                "openid",
                                "password",
                                "password_hash"));
                break;
            case COMPANY:
                alias(row, "company_id", "id");
                break;
            case CUSTOMER_INVOICES:
                alias(row, "invoice_id", "id");
                alias(row, "customer_id", "socid");
                row.remove("lines");
                break;
            case SUPPLIER_INVOICES:
                alias(row, "supp_invoice_id", "id");
                alias(row, "supplier_id", "socid");
                row.remove("lines");
                break;
            case CUSTOMER_INVOICE_LINES:
                row.put("invoice_id", parent);
                alias(row, "product_id", "fk_product");
                alias(row, "unit_buy_price", "pa_ht");
                alias(row, "unit_sell_price", "subprice");
                alias(row, "total_sell_price", "total_ttc");
                row.remove(List.of("fk_facture", "fk_product", "libelle"));
                break;
            case SUPPLIER_INVOICE_LINES:
                row.put("supp_invoice_id", parent);
                alias(row, "product_id", "fk_product");
                alias(row, "buy_unit_price", "pu_ttc");
                alias(row, "total_buy_price", "total_ttc");
                row.remove(
                        List.of(
                                "parent_element",
                                "fk_parent_attribute",
                                "ref",
                                "label",
                                "libelle"));
                break;
            case CUSTOMER_INVOICE_PAYMENTS:
                row.put("invoice_id", parent);
                break;
            case SUPPLIER_INVOICE_PAYMENTS:
                row.put("supp_invoice_id", parent);
                break;
            default:
                throw new IllegalStateException("unknown Dolibarr resource projection");
        }
        return row;
    }

    private static void alias(ObjectNode row, String target, String source) {
        if (row.has(source)) {
            row.set(target, row.get(source));
        }
    }

    private static void removeMapId(JsonNode node) {
        if (node.isObject()) {
            ((ObjectNode) node).remove("MAP_ID");
        }
        node.forEach(DolibarrJson::removeMapId);
    }

    static String fingerprint(List<String> values) {
        MessageDigest digest = sha256();
        values.forEach(value -> digestPart(digest, value));
        return hex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException ignored) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    private static void digestPart(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    private static String hex(byte[] bytes) {
        char[] result = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            result[i * 2] = Character.forDigit((bytes[i] & 255) >>> 4, 16);
            result[i * 2 + 1] = Character.forDigit(bytes[i] & 15, 16);
        }
        return new String(result);
    }

    static Failure failure(String reason) {
        return new Failure(reason);
    }

    /**
     * Carries verified parent or output rows and the next-page decision.
     *
     * <p>Null entries preserve positions of records excluded by the date bound.
     */
    static final class Page {
        final List<Item> items;
        final boolean next;
        final String digest;

        Page(List<Item> items, boolean next, String digest) {
            this.items = items;
            this.next = next;
            this.digest = digest;
        }
    }

    /**
     * Holds one native row's identity and projection.
     *
     * <p>Inventory rows have only identity and modification time.
     */
    static final class Item {
        final String id;
        final Long modified;
        final String data;

        Item(String id, Long modified, String data) {
            this.id = id;
            this.modified = modified;
            this.data = data;
        }
    }

    /**
     * A fixed, log-safe failure with no caller values or provider body.
     *
     * <p>The reader can report the operation without logging sensitive REST contents.
     */
    static final class Failure extends IOException {
        Failure(String reason) {
            super(reason);
        }
    }
}
