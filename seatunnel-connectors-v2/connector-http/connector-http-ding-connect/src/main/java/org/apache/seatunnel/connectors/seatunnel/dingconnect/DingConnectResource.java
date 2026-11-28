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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.util.List;

/**
 * Closed list of reference-data methods with their provider-defined row identifiers.
 *
 * <p>Promotions use a derived identity because the API does not expose a dedicated promotion ID.
 */
enum DingConnectResource {
    COUNTRIES("countries", "GetCountries", "CountryIso"),
    CURRENCIES("currencies", "GetCurrencies", "CurrencyIso"),
    REGIONS("regions", "GetRegions", "CountryIso", "RegionCode"),
    PRODUCTS("products", "GetProducts", "SkuCode"),
    PROVIDERS("providers", "GetProviders", "ProviderCode"),
    ERROR_CODE_DESCRIPTIONS("error_code_descriptions", "GetErrorCodeDescriptions", "Code"),
    PROMOTIONS("promotions", "GetPromotions"),
    PRODUCT_DESCRIPTIONS(
            "product_descriptions", "GetProductDescriptions", "LocalizationKey", "LanguageCode");

    final String resource;
    final String method;
    private final List<String> keyFields;

    DingConnectResource(String resource, String method, String... keyFields) {
        this.resource = resource;
        this.method = method;
        this.keyFields = List.of(keyFields);
    }

    static DingConnectResource of(String name) {
        for (DingConnectResource value : values()) {
            if (value.resource.equals(name)) {
                return value;
            }
        }
        throw DingConnectConfig.invalid("resources", "unknown Ding Connect catalog resource");
    }

    String identity(JsonNode item) throws DingConnectReadException {
        if (this == PROMOTIONS) {
            return DingConnectJson.fingerprint(item, this);
        }
        String first = key(item, keyFields.get(0));
        if (keyFields.size() == 1) {
            return first;
        }
        return DingConnectJson.tuple(first, key(item, keyFields.get(1)), this);
    }

    private String key(JsonNode item, String name) throws DingConnectReadException {
        JsonNode value = item.path(name);
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw failure("expected a nonempty string record identifier in " + name);
        }
        return value.textValue();
    }

    DingConnectReadException failure(String reason) {
        return new DingConnectReadException(resource, reason);
    }
}
