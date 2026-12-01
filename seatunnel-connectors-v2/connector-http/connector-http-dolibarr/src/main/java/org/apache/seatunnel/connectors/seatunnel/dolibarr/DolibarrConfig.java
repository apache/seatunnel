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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;

import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.API_URL;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSourceOptions.TOKEN;

/**
 * Validates an authenticated HTTPS installation and one REST resource.
 *
 * <p>The normalized deployment origin and prefix fix every subsequent request target.
 */
final class DolibarrConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String API_ROOT = "/api/index.php";

    final String host;
    final int port;
    final String authority;
    final String apiPath;
    final String token;
    final Resource resource;
    final Long first;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    DolibarrConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || !token.chars().allMatch(value -> value >= 33 && value <= 126)) {
            throw invalid("token must be a nonblank visible ASCII API key");
        }
        URI installation = uri(options.get(API_URL));
        host = installation.getHost().toLowerCase(Locale.ROOT);
        port = installation.getPort() == -1 ? 443 : installation.getPort();
        authority = port == 443 ? host : host + ":" + port;
        String prefix = installation.getRawPath();
        if (prefix.endsWith("/")) {
            prefix = prefix.substring(0, prefix.length() - 1);
        }
        apiPath = prefix.endsWith(API_ROOT) ? prefix : prefix + API_ROOT;
        resource = Resource.of(options.get(RESOURCE));
        String start = options.getOptional(START_DATE).orElse(null);
        if (start != null && resource == Resource.COMPANY) {
            throw invalid("start_date is unavailable for the company profile");
        }
        first = start == null ? null : lowerBound(start);
        pageSize = number(options, PAGE_SIZE, 1, 1000);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(DolibarrConfig::certificate)
                        .orElse(null);
        scope =
                DolibarrJson.fingerprint(
                        List.of(
                                authority,
                                apiPath,
                                token,
                                resource.id,
                                String.valueOf(first),
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    private static URI uri(String value) {
        if (value != null && value.length() <= 1024) {
            try {
                URI address = new URI(value);
                String path = address.getRawPath();
                if ("https".equalsIgnoreCase(address.getScheme())
                        && address.getHost() != null
                        && address.getRawUserInfo() == null
                        && address.getRawQuery() == null
                        && address.getRawFragment() == null
                        && address.getPort() != 0
                        && address.getPort() <= 65535
                        && path.matches("[/A-Za-z0-9_.~-]*")
                        && !path.contains("//")
                        && address.normalize().getRawPath().equals(path)
                        && !List.of(path.split("/")).contains(".")
                        && !List.of(path.split("/")).contains("..")) {
                    return address;
                }
            } catch (URISyntaxException ignored) {
                // Report the option name without echoing a supplied URL.
            }
        }
        throw invalid(
                "api_url must be an HTTPS installation URL without credentials, query or fragment");
    }

    private static long lowerBound(String value) {
        try {
            Instant parsed = Instant.parse(value);
            long second = parsed.getEpochSecond() + (parsed.getNano() == 0 ? 0 : 1);
            if (parsed.getEpochSecond() >= 0 && second <= 253402300799L) {
                return second;
            }
        } catch (DateTimeParseException ignored) {
            // Keep the configured value out of the diagnostic.
        }
        throw invalid("start_date must be an ISO-8601 instant from 1970 through 9999");
    }

    String target(Resource route, int page, String parent) {
        String path = apiPath + route.path;
        if (route.parent != null) {
            path = apiPath + route.parent.path + "/" + parent + route.path;
        }
        if (!route.paged()) {
            return path + route.parameters;
        }
        return path
                + "?sortfield=t.rowid&sortorder=ASC&limit="
                + pageSize
                + "&page="
                + page
                + route.parameters;
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Keep the filesystem path out of the diagnostic.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        Integer value = options.get(option);
        if (value == null || value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Dolibarr source: " + reason);
    }

    /**
     * Describes the exposed primary and child REST resources.
     *
     * <p>The seven dated roots can return a list even when used only as hidden inventory.
     */
    enum Resource {
        PRODUCTS(
                "products",
                "/products",
                "date_modification",
                "&mode=0&includestockdata=1&pagination_data=true"),
        PRODUCT_CATEGORIES(
                "product_categories", "/categories", "date_modification", "&type=product"),
        CUSTOMER_INVOICES(
                "customer_invoices",
                "/invoices",
                "date_modification",
                "&pagination_data=true&withLines=false"),
        SUPPLIER_INVOICES("supplier_invoices", "/supplierinvoices", "tms", "&pagination_data=true"),
        CUSTOMERS(
                "customers", "/thirdparties", "date_modification", "&mode=1&pagination_data=true"),
        SUPPLIERS(
                "suppliers", "/thirdparties", "date_modification", "&mode=4&pagination_data=true"),
        USERS("users", "/users", "datem", ""),
        COMPANY("company", "/setup/company", "", ""),
        PRODUCT_CATEGORY_IDS(
                "product_category_ids",
                "/categories",
                PRODUCTS,
                "?sortfield=s.rowid&sortorder=ASC"),
        CUSTOMER_INVOICE_LINES("customer_invoice_lines", "/lines", CUSTOMER_INVOICES),
        SUPPLIER_INVOICE_LINES("supplier_invoice_lines", "/lines", SUPPLIER_INVOICES),
        CUSTOMER_INVOICE_PAYMENTS("customer_invoice_payments", "/payments", CUSTOMER_INVOICES),
        SUPPLIER_INVOICE_PAYMENTS("supplier_invoice_payments", "/payments", SUPPLIER_INVOICES);

        final String id;
        final String path;
        final String timestamp;
        final Resource parent;
        final String parameters;

        Resource(String id, String path, String timestamp, String parameters) {
            this.id = id;
            this.path = path;
            this.timestamp = timestamp;
            this.parameters = parameters;
            this.parent = null;
        }

        Resource(String id, String path, Resource parent) {
            this(id, path, parent, "");
        }

        Resource(String id, String path, Resource parent, String parameters) {
            this.id = id;
            this.path = path;
            this.timestamp = "";
            this.parameters = parameters;
            this.parent = parent;
        }

        boolean paged() {
            return !timestamp.isEmpty();
        }

        boolean payments() {
            return this == CUSTOMER_INVOICE_PAYMENTS || this == SUPPLIER_INVOICE_PAYMENTS;
        }

        String emptyMessage() {
            if (this == CUSTOMERS) {
                return "No customers found";
            }
            return this == SUPPLIERS ? "No suppliers found" : null;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid(
                    "unknown resource; use a resource listed in the Dolibarr source reference");
        }
    }
}
