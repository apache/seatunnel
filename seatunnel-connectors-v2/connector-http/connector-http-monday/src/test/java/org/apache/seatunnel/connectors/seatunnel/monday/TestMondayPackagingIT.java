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

package org.apache.seatunnel.connectors.seatunnel.monday;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.table.factory.FactoryUtil;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.HashMap;
import java.util.Map;
import java.util.jar.JarFile;

class TestMondayPackagingIT {
    @Test
    void packagedSourceIsDiscoverableAndSerializable() throws Exception {
        ClassLoader loader = getClass().getClassLoader();
        TableSourceFactory factory =
                FactoryUtil.discoverFactory(loader, TableSourceFactory.class, "Monday");
        try (JarFile jar = new JarFile(new File(FactoryUtil.getFactoryUrl(factory).toURI()))) {
            Assertions.assertNotNull(
                    jar.getJarEntry(
                            "META-INF/services/org.apache.seatunnel.api.table.factory.Factory"));
            Assertions.assertNotNull(
                    jar.getJarEntry(
                            MondaySourceOptions.class.getName().replace('.', '/') + ".class"));
            Assertions.assertNotNull(
                    jar.getJarEntry("com/github/rholder/retry/RetryerBuilder.class"));
            Assertions.assertNotNull(
                    jar.getJarEntry("org/apache/http/impl/client/HttpClients.class"));
        }
        Map<String, Object> options = new HashMap<>();
        options.put("board_id", "42");
        options.put("token", "dummy-token");
        TableSourceFactoryContext context =
                new TableSourceFactoryContext(ReadonlyConfig.fromMap(options), loader);
        MondaySource source = MondaySource.class.cast(factory.createSource(context).createSource());
        DefaultSerializer<MondaySource> serializer = new DefaultSerializer<>();
        MondaySource restored = serializer.deserialize(serializer.serialize(source));
        Assertions.assertEquals(
                source.getProducedCatalogTables().get(0).getSeaTunnelRowType(),
                restored.getProducedCatalogTables().get(0).getSeaTunnelRowType());
    }
}
