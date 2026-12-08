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

import org.apache.seatunnel.engine.protocol.ZetaJobProtocol;
import org.apache.seatunnel.engine.rpc.ZetaRpcClient;
import org.apache.seatunnel.engine.server.rest.RestApiConstants;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.EOFException;
import java.io.IOException;
import java.net.ProtocolException;
import java.util.Collections;

/** Serves Zeta protocol messages under the existing HTTP connector and authentication filters. */
public class ZetaRpcServlet extends HttpServlet {

    private final JobInfoService jobs;

    public ZetaRpcServlet(JobInfoService jobs) {
        this.jobs = jobs;
    }

    @Override
    protected void doOptions(HttpServletRequest request, HttpServletResponse response) {
        response.setHeader("Allow", "POST, OPTIONS");
        response.setHeader(ZetaRpcClient.VERSION_HEADER, Integer.toString(ZetaJobProtocol.VERSION));
        response.setStatus(HttpServletResponse.SC_NO_CONTENT);
    }

    @Override
    protected void doPost(HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        if (!ZetaJobProtocol.MEDIA_TYPE.equalsIgnoreCase(request.getContentType())) {
            response.sendError(HttpServletResponse.SC_UNSUPPORTED_MEDIA_TYPE);
            return;
        }
        if (request.getContentLengthLong() > ZetaJobProtocol.MAX_REQUEST_SIZE) {
            response.sendError(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
            return;
        }

        ZetaJobProtocol.Request message;
        try {
            message = ZetaJobProtocol.readRequest(request.getInputStream());
        } catch (ProtocolException | EOFException malformed) {
            response.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid Zeta RPC request");
            return;
        }
        long id = message.getJobId();
        response.setContentType(ZetaJobProtocol.MEDIA_TYPE);
        switch (message.getCommand()) {
            case GET_JOB_STATUS:
                String status = jobs.getJobStatus(id).name();
                ZetaJobProtocol.writeStatusResponse(response.getOutputStream(), id, status);
                return;
            case SUBMIT_JOB:
                jobs.submitJob(
                        Collections.singletonMap(RestApiConstants.JOB_ID, Long.toString(id)),
                        message.getConfig());
                break;
            case CANCEL_JOB:
                jobs.cancelJob(id, message.isForce());
                break;
            default:
                throw new IllegalStateException("Unhandled command " + message.getCommand());
        }
        ZetaJobProtocol.writeAcknowledgment(response.getOutputStream(), message.getCommand(), id);
    }
}
