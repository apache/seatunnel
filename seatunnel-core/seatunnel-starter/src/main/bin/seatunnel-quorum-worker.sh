#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Runs one data-plane worker of the quorum control plane (cluster.backend: raft).
#
# It starts no Hazelcast member: it registers with the coordinator, serves the
# worker engine RPC methods and reports task state back over gRPC.
#
# Usage:
#   seatunnel-quorum-worker.sh
#   SEATUNNEL_CONFIG=/etc/seatunnel/seatunnel.yaml seatunnel-quorum-worker.sh

set -eu
# resolve links - $0 may be a softlink
PRG="$0"

while [ -h "$PRG" ] ; do
  # shellcheck disable=SC2006
  ls=`ls -ld "$PRG"`
  # shellcheck disable=SC2006
  link=`expr "$ls" : '.*-> \(.*\)$'`
  if expr "$link" : '/.*' > /dev/null; then
    PRG="$link"
  else
    # shellcheck disable=SC2006
    PRG=`dirname "$PRG"`/"$link"
  fi
done

PRG_DIR=$(dirname "$PRG")
APP_DIR=$(cd "$PRG_DIR/.." >/dev/null; pwd)
APP_JAR=${APP_DIR}/starter/seatunnel-starter.jar
LOAD_CLASS="org.apache.seatunnel.core.starter.seatunnel.QuorumWorkerNode"

CONF_DIR=${APP_DIR}/config
if [ -z "${SEATUNNEL_CONFIG:-}" ]; then
    SEATUNNEL_CONFIG=${CONF_DIR}/seatunnel.yaml
fi
if [ ! -f "${SEATUNNEL_CONFIG}" ]; then
    echo "Error: File ${SEATUNNEL_CONFIG} does not exist."
    exit 1
fi

set +u
CLASS_PATH=${APP_DIR}/lib/*:${APP_JAR}
JAVA_OPTS="${JAVA_OPTS:-} -Dseatunnel.home=${APP_DIR} -Dseatunnel.config=${SEATUNNEL_CONFIG}"

exec java ${JAVA_OPTS} -cp ${CLASS_PATH} ${LOAD_CLASS} "$@"
