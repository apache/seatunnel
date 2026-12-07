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

# Engine architecture checks

Run the same architecture check as pull-request CI from the repository root.

```bash
bash tools/github/check_engine_architecture.sh --build
```

Without `--build`, the script checks existing production output. After a complete connector
build, pass `--all-connectors` to require output for every connector. Missing or empty output
in the selected engine modules or any required connector fails the check.

ArchUnit checks that common, core and client code do not reference higher engine layers and that
server code does not reference the client or CLI. Serializer and storage contracts cannot
reference the engine runtime or concrete backends. ArchUnit
also checks that asynchronous JDK future calls in engine code supply an executor, rather than
using the common pool implicitly. The existing check that concrete serializable engine job
classes declare a valid `serialVersionUID` now reads compiled classes.

The connector options rule checks that concrete sources and sinks have matching `*Options`
classes. It reads the connector artifacts already built in the engine job and checks all
connector modules when requested with `--all-connectors`. The existing source check keeps
repository-wide coverage on pull requests without building every connector again.

Maven Enforcer checks the selected modules' direct and transitive dependencies during
`validate`, including dependencies that production code never imports. Test-only dependencies
are allowed. The rules are defined in the engine parent POM. A protected module sets
`engine.layer.check.phase` or `engine.contract.check.phase` to `validate` for its boundary.
These rules support the current engine layout and do not remove Hazelcast from the existing
server, core, common or client implementations.

Pull requests run the ArchUnit gate. The merge queue runs Enforcer as part of its existing Maven
build, without rerunning ArchUnit.
