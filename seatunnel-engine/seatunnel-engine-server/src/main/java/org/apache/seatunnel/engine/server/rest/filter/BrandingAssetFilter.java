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

package org.apache.seatunnel.engine.server.rest.filter;

import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.FilterConfig;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Guards the {@code /branding/*} route. Only {@code branding.json} and image files are served, so
 * the engine origin never hands out HTML, scripts or other active documents from that folder, and
 * every response carries headers that stop a file opened directly from running anything.
 */
public class BrandingAssetFilter implements Filter {

    static final String CONFIG_FILE = "/branding.json";

    private static final Set<String> IMAGE_TYPES =
            new HashSet<>(Arrays.asList("png", "jpg", "jpeg", "gif", "webp", "ico", "svg"));

    /**
     * @param pathInfo the part of the request path below {@code /branding}, for example {@code
     *     /logo.svg}
     */
    public static boolean isAllowed(String pathInfo) {
        if (pathInfo == null || pathInfo.length() < 2) {
            return false;
        }
        String path = pathInfo.toLowerCase(Locale.ROOT);
        for (String segment : path.split("/")) {
            if (segment.startsWith(".")) {
                return false; // hidden files and "." / ".." segments
            }
        }
        if (CONFIG_FILE.equals(path)) {
            return true;
        }
        int dot = path.lastIndexOf('.');
        return dot > path.lastIndexOf('/') && IMAGE_TYPES.contains(path.substring(dot + 1));
    }

    @Override
    public void init(FilterConfig filterConfig) {
        // nothing to initialise
    }

    @Override
    public void destroy() {
        // nothing to release
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        HttpServletRequest httpRequest = (HttpServletRequest) request;
        HttpServletResponse httpResponse = (HttpServletResponse) response;
        if (!isAllowed(httpRequest.getPathInfo())) {
            httpResponse.sendError(HttpServletResponse.SC_NOT_FOUND);
            return;
        }
        httpResponse.setHeader("X-Content-Type-Options", "nosniff");
        // An SVG opened directly must not run scripts; as an <img> it is unaffected.
        httpResponse.setHeader(
                "Content-Security-Policy",
                "default-src 'none'; style-src 'unsafe-inline'; sandbox");
        chain.doFilter(request, response);
    }
}
