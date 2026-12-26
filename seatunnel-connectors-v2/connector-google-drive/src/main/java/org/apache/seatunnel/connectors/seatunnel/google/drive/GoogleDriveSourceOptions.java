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

package org.apache.seatunnel.connectors.seatunnel.google.drive;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/** Configuration options for the Google Drive source connector. */
public final class GoogleDriveSourceOptions {
    private GoogleDriveSourceOptions() {}

    public static final Option<String> FOLDER_ID =
            Options.key("folder_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "My Drive folder ID shared with the service account. The folder and its"
                                    + " descendants are scanned; Shared Drives are not supported.");

    public static final Option<Boolean> INCLUDE_CONTENT =
            Options.key("include_content")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "When false (default) only file metadata is emitted and no download"
                                    + " requests are made. When true the complete file bytes are"
                                    + " downloaded or Google Docs, Sheets and Slides are exported as"
                                    + " PDF.");

    public static final Option<Integer> MAX_FILE_SIZE_BYTES =
            Options.key("max_file_size_bytes")
                    .intType()
                    .defaultValue(GoogleDriveConfig.DEFAULT_MAX_FILE_SIZE_BYTES)
                    .withDescription(
                            "Maximum bytes buffered for a single downloaded or exported file. Known"
                                    + " blob sizes are rejected before downloading and every stream is"
                                    + " enforced while reading. Range 1 to 20,000,000. Default 10,000,000.");

    public static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "Maximum items requested per Drive files.list page, from 1 to 1000."
                                    + " Default 100.");

    public static final Option<String> API_ENDPOINT =
            Options.key("api_endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Google Drive API origin. Production uses https://www.googleapis.com"
                                    + " (the default). Only override this for an isolated mock fixture;"
                                    + " the access token is sent to the configured origin.");
}
