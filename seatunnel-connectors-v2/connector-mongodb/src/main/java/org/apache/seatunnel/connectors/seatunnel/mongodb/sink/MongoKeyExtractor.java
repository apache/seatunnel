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

package org.apache.seatunnel.connectors.seatunnel.mongodb.sink;

import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.mongodb.exception.MongodbConnectorException;
import org.apache.seatunnel.connectors.seatunnel.mongodb.serde.SerializableFunction;

import org.bson.BsonDocument;
import org.bson.BsonValue;

import static org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT;

public class MongoKeyExtractor implements SerializableFunction<BsonDocument, BsonDocument> {

    private static final long serialVersionUID = 1L;

    private final String[] primaryKey;

    public MongoKeyExtractor(MongodbWriterOptions options) {
        primaryKey = options.getPrimaryKey();
    }

    static void validateSchema(String[] primaryKey, SeaTunnelRowType inputType) {
        for (String key : requirePrimaryKey(primaryKey)) {
            if (inputType.indexOf(key, false) < 0) {
                throw new MongodbConnectorException(
                        ILLEGAL_ARGUMENT,
                        "Missing primary-key column '" + key + "' in MongoDB sink input schema");
            }
        }
    }

    private static String[] requirePrimaryKey(String[] primaryKey) {
        if (primaryKey == null || primaryKey.length == 0) {
            throw new MongodbConnectorException(
                    ILLEGAL_ARGUMENT,
                    "MongoDB upserts, updates and deletes require a non-empty primary-key");
        }
        return primaryKey;
    }

    /**
     * A partial filter could match a different document. An explicit BSON null is a present key.
     */
    @Override
    public BsonDocument apply(BsonDocument bsonDocument) {
        BsonDocument filter = new BsonDocument();
        for (String key : requirePrimaryKey(primaryKey)) {
            BsonValue value = bsonDocument.get(key);
            if (value == null) {
                throw new MongodbConnectorException(
                        ILLEGAL_ARGUMENT,
                        "Missing primary-key column '" + key + "' in MongoDB sink document");
            }
            filter.append(key, value);
        }
        return filter;
    }
}
