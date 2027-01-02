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

package org.apache.seatunnel.connectors.seatunnel.redis.client;

import org.apache.seatunnel.connectors.seatunnel.redis.config.JedisWrapper;
import org.apache.seatunnel.connectors.seatunnel.redis.config.RedisDataType;
import org.apache.seatunnel.connectors.seatunnel.redis.config.RedisParameters;

import org.junit.jupiter.api.Test;

import redis.clients.jedis.ConnectionPool;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RedisClusterClientTest {

    @Test
    void firstNodeScannedInOneCallDoesNotDuplicateKeys() {
        RedisParameters redisParameters = mock(RedisParameters.class);
        when(redisParameters.getBatchSize()).thenReturn(10);

        JedisWrapper jedisWrapper = mock(JedisWrapper.class);
        Jedis node1Jedis = mock(Jedis.class);
        Jedis node2Jedis = mock(Jedis.class);

        Map<String, ConnectionPool> clusterNodes = new LinkedHashMap<>();
        clusterNodes.put("node1", mock(ConnectionPool.class));
        clusterNodes.put("node2", mock(ConnectionPool.class));
        when(jedisWrapper.getClusterNodes()).thenReturn(clusterNodes);
        when(jedisWrapper.getJedis("node1")).thenReturn(node1Jedis);
        when(jedisWrapper.getJedis("node2")).thenReturn(node2Jedis);

        // Each node's keyspace fits into a single SCAN call and returns cursor "0".
        when(node1Jedis.scan(anyString(), any(ScanParams.class), eq(RedisDataType.STRING.name())))
                .thenReturn(
                        new ScanResult<>(ScanParams.SCAN_POINTER_START, Arrays.asList("a", "b")));
        when(node2Jedis.scan(anyString(), any(ScanParams.class), eq(RedisDataType.STRING.name())))
                .thenReturn(new ScanResult<>(ScanParams.SCAN_POINTER_START, Arrays.asList("c")));

        RedisClusterClient redisClusterClient =
                new RedisClusterClient(redisParameters, jedisWrapper, 7);
        ScanParams scanParams = new ScanParams().count(10);

        // Drive the scan exactly like RedisSourceReader: every scan starts from cursor "0".
        List<String> keys = new ArrayList<>();
        String cursor = ScanParams.SCAN_POINTER_START;
        int iterations = 0;
        final int maxIterations = 10;
        do {
            ScanResult<String> scanResult =
                    redisClusterClient.scanKeyResult(cursor, scanParams, RedisDataType.STRING);
            keys.addAll(scanResult.getResult());
            cursor = scanResult.getCursor();
            iterations++;
            assertTrue(
                    iterations < maxIterations,
                    "Scan did not finish within " + maxIterations + " iterations");
        } while (!ScanParams.SCAN_POINTER_START.equals(cursor));

        assertEquals(Arrays.asList("a", "b", "c"), keys);
        verify(node1Jedis, times(1))
                .scan(
                        eq(ScanParams.SCAN_POINTER_START),
                        any(ScanParams.class),
                        eq(RedisDataType.STRING.name()));
    }
}
