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

package org.apache.seatunnel.engine.server.rest.servlet;

import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionEventType;
import org.apache.seatunnel.engine.server.rest.service.ElectionMonitorRestService;

import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Locale;

public class ElectionHistoryServlet extends BaseServlet {

    private static final int DEFAULT_HISTORY_LIMIT = 20;

    private final ElectionMonitorRestService restService;

    public ElectionHistoryServlet(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
        this.restService = new ElectionMonitorRestService(nodeEngine);
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws ServletException, IOException {
        String limitParam = req.getParameter("limit");
        int limit =
                limitParam == null || limitParam.trim().isEmpty()
                        ? DEFAULT_HISTORY_LIMIT
                        : Integer.parseInt(limitParam.trim());
        ElectionEventType eventType = null;
        String eventTypeParam = req.getParameter("eventType");
        if (eventTypeParam != null && !eventTypeParam.trim().isEmpty()) {
            eventType = ElectionEventType.valueOf(eventTypeParam.trim().toUpperCase(Locale.ROOT));
        }
        writeJson(resp, restService.getHistory(limit, eventType));
    }
}
