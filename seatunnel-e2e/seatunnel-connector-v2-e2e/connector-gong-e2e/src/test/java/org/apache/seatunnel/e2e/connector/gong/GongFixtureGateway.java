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

package org.apache.seatunnel.e2e.connector.gong;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Minimal TCP forwarder copied into the SeaTunnel container by {@link GongIT}. It lets the Gong
 * source use a loopback HTTP base URL while the mock Gong API runs on the test host.
 */
public final class GongFixtureGateway {

    private GongFixtureGateway() {}

    public static void main(String[] args) throws IOException {
        int listenPort = Integer.parseInt(args[0]);
        String targetHost = args[1];
        int targetPort = Integer.parseInt(args[2]);
        ExecutorService executor = Executors.newCachedThreadPool();
        try (ServerSocket server =
                new ServerSocket(listenPort, 50, InetAddress.getLoopbackAddress())) {
            System.out.println("Gong fixture gateway listening on " + listenPort);
            System.out.flush();
            while (true) {
                Socket client = server.accept();
                executor.execute(() -> forward(client, targetHost, targetPort));
            }
        }
    }

    private static void forward(Socket client, String targetHost, int targetPort) {
        try (Socket target = new Socket(targetHost, targetPort)) {
            Thread upstream = new Thread(() -> copy(client, target), "gong-fixture-upstream");
            upstream.setDaemon(true);
            upstream.start();
            copy(target, client);
        } catch (IOException e) {
            System.err.println("Gong fixture gateway forward failed: " + e);
        } finally {
            try {
                client.close();
            } catch (IOException ignored) {
                // Nothing useful can be done while closing a failed fixture connection.
            }
        }
    }

    private static void copy(Socket from, Socket to) {
        try {
            InputStream input = from.getInputStream();
            OutputStream output = to.getOutputStream();
            byte[] buffer = new byte[8192];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                output.write(buffer, 0, read);
                output.flush();
            }
            to.shutdownOutput();
        } catch (IOException ignored) {
            // The peer closed the connection; the other direction will finish as well.
        }
    }
}
