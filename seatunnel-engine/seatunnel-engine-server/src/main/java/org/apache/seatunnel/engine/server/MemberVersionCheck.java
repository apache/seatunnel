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

package org.apache.seatunnel.engine.server;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Decides whether a member may join a cluster, from the SeaTunnel version each member reports as a
 * member attribute.
 *
 * <p>Members of one cluster must be on the same major version and on at most two neighbouring minor
 * versions, for example 3.2.x and 3.3.x. Patch versions and qualifiers are not compared.
 *
 * <p>A member reports its own version, so this guards against mixing releases by mistake and is not
 * an access control.
 */
public final class MemberVersionCheck {

    /** Member attribute holding the SeaTunnel version of a member. */
    public static final String VERSION_ATTRIBUTE = "seatunnel.version";

    private static final Pattern MAJOR_MINOR = Pattern.compile("^(\\d+)\\.(\\d+)(?:[.-].*)?$");

    private static final int MAX_PRINTED_LENGTH = 64;

    private MemberVersionCheck() {}

    /**
     * @param localVersion version of the member that decides, which is the master
     * @param memberVersions versions reported by the current members; null entries are members that
     *     do not report one
     * @param joiningVersion version reported by the joining member, or null
     * @throws IllegalStateException if the joining member must be refused
     */
    public static void validateJoin(
            String localVersion, Collection<String> memberVersions, String joiningVersion) {
        int[] local = majorMinor(localVersion);
        if (local == null) {
            // A build without version information, such as one started from an IDE.
            return;
        }
        int[] joining = majorMinor(joiningVersion);
        // The version is whatever the joining member sent and ends up in the master's log.
        joiningVersion = printable(joiningVersion);
        if (joining == null) {
            throw new IllegalStateException(
                    joiningVersion == null
                            ? "The joining member does not report its SeaTunnel version, so it "
                                    + "runs a release that cannot be mixed with SeaTunnel "
                                    + localVersion
                            : "The joining member reports SeaTunnel version '"
                                    + joiningVersion
                                    + "', which cannot be compared with SeaTunnel "
                                    + localVersion);
        }

        List<int[]> versions = new ArrayList<>();
        versions.add(local);
        versions.add(joining);
        for (String memberVersion : memberVersions) {
            int[] member = majorMinor(memberVersion);
            if (member != null) {
                versions.add(member);
            }
        }
        int minMinor = Integer.MAX_VALUE;
        int maxMinor = Integer.MIN_VALUE;
        for (int[] version : versions) {
            if (version[0] != local[0]) {
                throw refused(localVersion, memberVersions, joiningVersion);
            }
            minMinor = Math.min(minMinor, version[1]);
            maxMinor = Math.max(maxMinor, version[1]);
        }
        if (maxMinor - minMinor > 1) {
            throw refused(localVersion, memberVersions, joiningVersion);
        }
    }

    private static IllegalStateException refused(
            String localVersion, Collection<String> memberVersions, String joiningVersion) {
        return new IllegalStateException(
                "A member on SeaTunnel "
                        + joiningVersion
                        + " cannot join this cluster. The master is on "
                        + localVersion
                        + " and the members report "
                        + printable(memberVersions)
                        + ". A cluster can only mix one minor version with the next one.");
    }

    private static List<String> printable(Collection<String> versions) {
        List<String> printable = new ArrayList<>();
        for (String version : versions) {
            printable.add(printable(version));
        }
        return printable;
    }

    private static String printable(String version) {
        if (version == null) {
            return null;
        }
        String cleaned = version.replaceAll("[^\\x20-\\x7E]", "?");
        return cleaned.length() <= MAX_PRINTED_LENGTH
                ? cleaned
                : cleaned.substring(0, MAX_PRINTED_LENGTH) + "...";
    }

    private static int[] majorMinor(String version) {
        if (version == null) {
            return null;
        }
        Matcher matcher = MAJOR_MINOR.matcher(version.trim());
        if (!matcher.matches()) {
            return null;
        }
        try {
            return new int[] {
                Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(2))
            };
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
