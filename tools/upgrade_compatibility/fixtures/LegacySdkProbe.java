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

import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;

import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.JettyService;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.YamlClientConfigBuilder;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

/** Compiled against the original 3.1.0 distribution and run with the upgraded SDK. */
public final class LegacySdkProbe {
    public static void main(String[] args) throws Exception {
        // A released launcher links these methods before starting its own cluster member.
        MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        lookup.findConstructor(JettyService.class,
                MethodType.methodType(void.class, NodeEngineImpl.class, SeaTunnelConfig.class));
        lookup.findVirtual(JettyService.class, "enableHttps",
                MethodType.methodType(void.class, Server.class, SeaTunnelConfig.class));
        lookup.findVirtual(JettyService.class, "createJettyServer", MethodType.methodType(void.class));
        ClientConfig config = new YamlClientConfigBuilder(args[0]).build();
        try (SeaTunnelClient client = new SeaTunnelClient(config)) {
            if (client.getLogger() == null || !client.listJobStatus().contains(args[1])) {
                throw new AssertionError("The upgraded SDK did not return its logger and restored job");
            }
        }
    }
}
