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

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.YamlClientConfigBuilder;
import com.hazelcast.core.EntryView;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/** Compares absolute MapStore expiration times across two different server JVMs. */
public final class LegacyMapStoreExpiryProbe {
    public static void main(String[] args) throws Exception {
        HazelcastInstance client = HazelcastClient.newHazelcastClient(new YamlClientConfigBuilder(args[1]).build());
        try {
            IMap<Long, String> map = client.getMap("engine_compatibility_expiry");
            Path timestamp = Path.of(args[2]);
            if ("write".equals(args[0])) {
                map.put(1L, "expires", 1, TimeUnit.SECONDS);
                map.put(2L, "retained", 30, TimeUnit.MINUTES);
                map.put(3L, "permanent");
                long expires = map.getEntryView(2L).getExpirationTime();
                if (expires <= System.currentTimeMillis()) {
                    throw new AssertionError("The released member did not record an expiration");
                }
                Files.writeString(timestamp, String.valueOf(expires));
                return;
            }
            EntryView<Long, String> retained = map.getEntryView(2L);
            long expected = Long.parseLong(Files.readString(timestamp));
            if (map.get(1L) != null || !"permanent".equals(map.get(3L)) || retained == null
                    || !"retained".equals(retained.getValue())
                    || Math.abs(retained.getExpirationTime() - expected) > 1000) {
                throw new AssertionError("The restarted member changed released MapStore values or absolute expiration");
            }
        } finally {
            client.shutdown();
        }
    }
}
