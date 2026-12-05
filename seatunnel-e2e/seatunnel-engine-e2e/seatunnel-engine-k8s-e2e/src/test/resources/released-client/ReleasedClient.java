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

import com.hazelcast.client.config.ClientConfig;
import org.apache.seatunnel.engine.client.SeaTunnelClient;

/** Runs in a separate JVM with only the released 3.1.0 starter on the class path. */
class ReleasedClient {
    public static void main(String[] args) throws Exception {
        ClientConfig config = new ClientConfig();
        config.setClusterName(args[0]);
        config.getNetworkConfig().addAddress(args[1]);
        try (SeaTunnelClient client = new SeaTunnelClient(config)) {
            long id = Long.parseLong(args[2]);
            switch (args[3]) {
                case "cancel":
                    client.createJobClient().getJobProxy(id).cancelJob();
                    break;
                case "savepoint":
                    client.savePointJob(id);
                    break;
                case "status":
                    break;
                default:
                    throw new IllegalArgumentException(args[3]);
            }
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
            String status;
            do {
                status = client.createJobClient().getJobProxy(id).getJobStatus().name();
                if (args[4].equals(status)) {
                    return;
                }
                Thread.sleep(200);
            } while (System.nanoTime() - deadline < 0);
            throw new AssertionError("Job " + id + " expected " + args[4] + ", got " + status);
        }
    }
}
