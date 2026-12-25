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

package org.apache.seatunnel.connectors.seatunnel.meilisearch.sink;

import org.apache.http.ContentTooLongException;
import org.apache.http.HttpEntity;
import org.apache.http.HttpResponse;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.ContentDecoder;
import org.apache.http.nio.IOControl;
import org.apache.http.nio.protocol.AbstractAsyncResponseConsumer;
import org.apache.http.protocol.HttpContext;

import java.io.IOException;
import java.nio.ByteBuffer;

/** Bound the task response before the async client buffers it, including on HTTP errors. */
final class BoundedResponseConsumer extends AbstractAsyncResponseConsumer<HttpResponse> {
    static final int MAX_BYTES = 64 * 1024;

    private HttpResponse response;
    private ByteBuffer body;

    @Override
    protected void onResponseReceived(HttpResponse response) {
        this.response = response;
    }

    @Override
    protected void onEntityEnclosed(HttpEntity entity, ContentType contentType) throws IOException {
        long length = entity.getContentLength();
        if (length > MAX_BYTES) {
            throw new ContentTooLongException("Oversized Meilisearch response");
        }
        // Leave room for one more byte to distinguish an exact fit from a chunked overflow.
        body = ByteBuffer.allocate(length < 0 ? MAX_BYTES + 1 : (int) length + 1);
    }

    @Override
    protected void onContentReceived(ContentDecoder decoder, IOControl control) throws IOException {
        while (!decoder.isCompleted() && decoder.read(body) > 0) {
            if (!body.hasRemaining()) {
                throw new ContentTooLongException("Oversized Meilisearch response");
            }
        }
    }

    @Override
    protected HttpResponse buildResult(HttpContext context) {
        if (body != null) {
            response.setEntity(new ByteArrayEntity(body.array(), 0, body.position()));
        }
        return response;
    }

    @Override
    protected void releaseResources() {
        response = null;
        body = null;
    }
}
