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
package org.apache.seatunnel.connectors.seatunnel.ezofficeinventory;
/**
 * Declares native legacy paths, array envelopes and the three sequence-number history parents.
 *
 * <p>Optional record identities are not synthesized for families without a required primary key.
 */
enum EZOfficeInventoryResource {
    INVENTORIES("inventories", "/inventory.api", "assets", "identifier", null),
    ASSETS("assets", "/assets.api", "assets", "identifier", null),
    CHECKED_OUT_ASSETS("checked_out_assets", "/assets/filter.api", "assets", "identifier", null),
    ASSET_STOCKS("asset_stocks", "/stock_assets.api", "assets", "identifier", null),
    MEMBERS("members", "/members.api", "members", "id", null),
    LOCATIONS("locations", "/locations/get_line_item_locations.api", "locations", "id", null),
    GROUPS("groups", "/assets/classification_view.api", "groups", "id", "group"),
    SUBGROUPS("subgroups", "/groups/get_sub_groups.api", "sub_groups", "id", null),
    VENDORS("vendors", "/assets/vendors.api", "vendors", "id", "vendor"),
    LABELS("labels", "/print_label_templates.api", "print_label_templates", "id", null),
    CUSTOM_FIELDS(
            "custom_fields", "/assets/custom_attributes.api", "custom_attributes", "id", null),
    PURCHASE_ORDERS("purchase_orders", "/purchase_orders.api", "purchase_orders", "id", null),
    BUNDLES("bundles", "/bundles.api", "bundles", null, null),
    CARTS("carts", "/baskets.api", "baskets", null, null),
    INVENTORY_HISTORIES(
            "inventory_histories", "/inventory/{parent}/history.api", "history", null, null),
    ASSET_HISTORIES(
            "asset_histories", "/assets/{parent}/history_paginate.api", "history", null, null),
    ASSET_STOCK_HISTORIES(
            "asset_stock_histories", "/stock_assets/{parent}/history.api", "history", null, null);
    final String key, path, field, identity, wrapper;

    EZOfficeInventoryResource(
            String key, String path, String field, String identity, String wrapper) {
        this.key = key;
        this.path = path;
        this.field = field;
        this.identity = identity;
        this.wrapper = wrapper;
    }

    boolean history() {
        return ordinal() >= INVENTORY_HISTORIES.ordinal();
    }

    EZOfficeInventoryResource parent() {
        return this == INVENTORY_HISTORIES
                ? INVENTORIES
                : this == ASSET_HISTORIES
                        ? ASSETS
                        : this == ASSET_STOCK_HISTORIES ? ASSET_STOCKS : null;
    }

    int pageSize() {
        return history() ? 5 : 25;
    }

    EZOfficeInventoryException failure(String reason) {
        return new EZOfficeInventoryException(key + ": " + reason);
    }
}
