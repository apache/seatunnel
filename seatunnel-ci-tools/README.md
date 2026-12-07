<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Architecture checks

Run the pull-request checks from the repository root.

```bash
bash tools/github/check_architecture.sh --build
```

With `--build`, the command packages the selected engine and connector modules and runs the
existing API configuration, catalog validation, and multi-table tests in `seatunnel-api`.
With `--reuse-build`, the command runs the same checks after a reactor install that compiled
tests without running them, as in the merge queue. With no flag, it checks existing production
outputs and metadata without the API tests. Missing or empty production output in a selected
module fails the check.

| Check | Scope |
| --- | --- |
| Engine dependencies | ArchUnit checks layer direction and isolates store and serializer contracts from current implementations. Maven Enforcer also checks direct and transitive production dependencies during `validate`, including unused dependencies. |
| Public API and options | ArchUnit checks that the shared API does not use engine, connector, or Hazelcast implementation types. Shared options are public static and multi-table options are final. Existing API behavior tests still check validation, defaults, option combinations, and multi-table behavior. |
| Connector options | ArchUnit checks a built source and sink, including inheritance, and verifies their generated Factory SPI entries. The original source rule still scans **all** connectors, including modules this job does not compile. |
| Imports, test naming, and serialization | ArchUnit checks shaded library use, explicit JDK async executors in engine code, and serialized job class IDs in compiled modules. The original source checks retain their full scope, including unused imports, test file names, and connector state and configuration classes. |
| Connector registration | Every standalone connector, including nested modules, must be in the Maven reactor, distribution POM, runtime mapping, and installer list, except for documented internal or bundled artifacts. The distribution dependency must be the main JAR with `provided` scope. The full scan rejects duplicate connector dependencies, stale artifacts, and case-insensitive mapping collisions. |
| Distribution metadata | The binary descriptors must ship the installer configuration and runtime mapping. The CI binary descriptor must route the standard profile's provided standalone connector JARs to `connectors/`. The source descriptor must keep ZIP test fixtures and exclude build products. |

The registration check catches missing entries such as Oracle CDC in [#6818], Typesense in
[#10894], and the installer and mapping omissions in [#12249]. It also rejects duplicate
connector dependencies such as [#9458]. The CI assembly filter check catches the HTTP SPI JAR
exclusion in [#2818], without requiring a distribution build. It does not require download-only
connectors to be bundled in the release archive. The source distribution check protects the
archive rule fixed in [#13098]. The source import check still excludes generated
sources to avoid the regression fixed in [#11623]. Configuration and multi-table behavior assertions
remain in the API module, including the timer-flush coverage in [#13201].

When adding a check, prefer ArchUnit for compiled type relationships, Enforcer for Maven
dependencies, and source or metadata checks when compilation would discard the evidence. Retain
the source checks for modules not built by this job. Leave Markdown, encoding and formatting in
code style, and runtime integration cases in their existing test suites.

The architecture job gates the PR sanity check. The merge queue also runs it against the merge
group inside the existing required `Build` job. It reuses the reactor outputs, and Maven
Enforcer runs during the existing reactor build.

[#12249]: https://github.com/apache/seatunnel/pull/12249
[#13098]: https://github.com/apache/seatunnel/pull/13098
[#11623]: https://github.com/apache/seatunnel/pull/11623
[#13201]: https://github.com/apache/seatunnel/pull/13201

[#2818]: https://github.com/apache/seatunnel/pull/2818
[#6818]: https://github.com/apache/seatunnel/pull/6818
[#9458]: https://github.com/apache/seatunnel/pull/9458
[#10894]: https://github.com/apache/seatunnel/pull/10894
