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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter;

import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;

public class AbstractJdbcRowConverterTest {

    @Test
    public void testAlternatingKeyAndValueSchemasReuseBothWriteMetadataEntries() {
        AbstractJdbcRowConverter converter = new TestRowConverter();
        TableSchema keySchema = schema("id");
        TableSchema valueSchema = schema("id", "name");

        AbstractJdbcRowConverter.WriteMetadata key =
                converter.resolveWriteMetadata(keySchema, keySchema);
        AbstractJdbcRowConverter.WriteMetadata value =
                converter.resolveWriteMetadata(valueSchema, valueSchema);
        Assertions.assertNotSame(key, value);

        // The upsert-by-query executor binds the key schema and the value schema alternately on
        // the same converter, so both entries must stay warm instead of being rebuilt per row.
        for (int i = 0; i < 5; i++) {
            Assertions.assertSame(key, converter.resolveWriteMetadata(keySchema, keySchema));
            Assertions.assertSame(value, converter.resolveWriteMetadata(valueSchema, valueSchema));
        }
    }

    @Test
    public void testWriteMetadataCacheStaysBoundedAndKeepsSchemaIdentityInvalidation() {
        AbstractJdbcRowConverter converter = new TestRowConverter();
        TableSchema first = schema("id");
        TableSchema second = schema("id", "name");
        TableSchema third = schema("id", "name", "age");

        AbstractJdbcRowConverter.WriteMetadata firstMetadata =
                converter.resolveWriteMetadata(first, first);
        converter.resolveWriteMetadata(second, second);
        AbstractJdbcRowConverter.WriteMetadata thirdMetadata =
                converter.resolveWriteMetadata(third, third);

        // A third schema pair evicts one of the two cached entries, so the cache stays bounded.
        Assertions.assertNotSame(firstMetadata, converter.resolveWriteMetadata(first, first));
        Assertions.assertSame(thirdMetadata, converter.resolveWriteMetadata(third, third));

        // An equal but different schema instance is still a cache miss.
        Assertions.assertNotSame(
                thirdMetadata, converter.resolveWriteMetadata(schema("id", "name", "age"), third));
    }

    @Test
    public void testSerializationIdentifierMatchesTheReleasedClass() {
        // connector-jdbc 3.1.0 declared no explicit identifier; serialver against the released
        // class file yields -3491972169969348866L. Pinning that value keeps a stream written by
        // the released class, including a serialized JdbcInputFormat holding a converter,
        // readable here instead of failing validation with an InvalidClassException.
        Assertions.assertEquals(
                -3491972169969348866L,
                ObjectStreamClass.lookup(AbstractJdbcRowConverter.class).getSerialVersionUID());
    }

    @Test
    public void testDeserializedConverterRebuildsItsMetadataCaches()
            throws IOException, ClassNotFoundException {
        TestRowConverter converter = new TestRowConverter();
        TableSchema schema = schema("id", "name");
        AbstractJdbcRowConverter.WriteMetadata metadata =
                converter.resolveWriteMetadata(schema, schema);

        ByteArrayOutputStream serialized = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(serialized)) {
            out.writeObject(converter);
        }
        TestRowConverter restored;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(serialized.toByteArray()))) {
            restored = (TestRowConverter) in.readObject();
        }

        // The metadata caches are transient by design, so an instance restored from a stream starts
        // cold and rebuilds its layout on first use instead of carrying a stale one.
        Assertions.assertNotSame(metadata, restored.resolveWriteMetadata(schema, schema));
        Assertions.assertSame(
                restored.resolveWriteMetadata(schema, schema),
                restored.resolveWriteMetadata(schema, schema));
    }

    private static TableSchema schema(String... columnNames) {
        TableSchema.Builder builder = TableSchema.builder();
        for (String columnName : columnNames) {
            builder.column(
                    PhysicalColumn.builder()
                            .name(columnName)
                            .dataType(BasicType.STRING_TYPE)
                            .build());
        }
        return builder.build();
    }

    private static final class TestRowConverter extends AbstractJdbcRowConverter {

        @Override
        public String converterName() {
            return "test";
        }
    }
}
