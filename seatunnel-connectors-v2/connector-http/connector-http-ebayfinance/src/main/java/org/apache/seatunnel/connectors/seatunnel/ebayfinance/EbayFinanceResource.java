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
package org.apache.seatunnel.connectors.seatunnel.ebayfinance;

import java.util.List;

/**
 * Declares the two native seller-finance collections and their independent page limits.
 *
 * <p>A transaction identifier is scoped by its native transaction type.
 */
enum EbayFinanceResource {
    TRANSACTIONS("transactions", "transaction", "transactionDate", 1000),
    PAYOUTS("payouts", "payout", "payoutDate", 200);

    final String key;
    final String path;
    final String date;
    final int maxPage;

    EbayFinanceResource(String key, String endpoint, String date, int maxPage) {
        this.key = key;
        this.path = "/sell/finances/v1/" + endpoint;
        this.date = date;
        this.maxPage = maxPage;
    }

    static List<String> names() {
        return List.of(TRANSACTIONS.key, PAYOUTS.key);
    }

    static EbayFinanceResource find(String key) {
        for (EbayFinanceResource value : values()) if (value.key.equals(key)) return value;
        throw EbayFinanceConfig.invalid("resources");
    }

    EbayFinanceException failure(String reason) {
        return new EbayFinanceException(key + ": " + reason);
    }
}
