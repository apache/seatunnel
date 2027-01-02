#!/bin/sh
# ----------------------------------------------------------------------------
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
# ----------------------------------------------------------------------------

# ----------------------------------------------------------------------------
# Maven Start Up Batch script
#
# Required ENV vars:
# ------------------
#   JAVA_HOME - location of a JDK home dir
#
# Optional ENV vars
# -----------------
#   M2_HOME - location of maven2's installed home dir
#   MAVEN_OPTS - parameters passed to the Java VM when running Maven
#     e.g. to debug Maven itself, use
#       set MAVEN_OPTS=-Xdebug -Xrunjdwp:transport=dt_socket,server=y,suspend=y,address=8000
#   MAVEN_SKIP_RC - flag to disable loading of mavenrc files
# ----------------------------------------------------------------------------

if [ -z "$MAVEN_SKIP_RC" ] ; then

  if [ -f /usr/local/etc/mavenrc ] ; then
    . /usr/local/etc/mavenrc
  fi

  if [ -f /etc/mavenrc ] ; then
    . /etc/mavenrc
  fi

  if [ -f "$HOME/.mavenrc" ] ; then
    . "$HOME/.mavenrc"
  fi

fi

# OS specific support.  $var _must_ be set to either true or false.
cygwin=false;
darwin=false;
mingw=false
case "`uname`" in
  CYGWIN*) cygwin=true ;;
  MINGW*) mingw=true;;
  Darwin*) darwin=true
    # Use /usr/libexec/java_home if available, otherwise fall back to /Library/Java/Home
    # See https://developer.apple.com/library/mac/qa/qa1170/_index.html
    if [ -z "$JAVA_HOME" ]; then
      if [ -x "/usr/libexec/java_home" ]; then
        export JAVA_HOME="`/usr/libexec/java_home`"
      else
        export JAVA_HOME="/Library/Java/Home"
      fi
    fi
    ;;
esac

if [ -z "$JAVA_HOME" ] ; then
  if [ -r /etc/gentoo-release ] ; then
    JAVA_HOME=`java-config --jre-home`
  fi
fi

if [ -z "$M2_HOME" ] ; then
  ## resolve links - $0 may be a link to maven's home
  PRG="$0"

  # need this for relative symlinks
  while [ -h "$PRG" ] ; do
    ls=`ls -ld "$PRG"`
    link=`expr "$ls" : '.*-> \(.*\)$'`
    if expr "$link" : '/.*' > /dev/null; then
      PRG="$link"
    else
      PRG="`dirname "$PRG"`/$link"
    fi
  done

  saveddir=`pwd`

  M2_HOME=`dirname "$PRG"`/..

  # make it fully qualified
  M2_HOME=`cd "$M2_HOME" && pwd`

  cd "$saveddir"
  # echo Using m2 at $M2_HOME
fi

# For Cygwin, ensure paths are in UNIX format before anything is touched
if $cygwin ; then
  [ -n "$M2_HOME" ] &&
    M2_HOME=`cygpath --unix "$M2_HOME"`
  [ -n "$JAVA_HOME" ] &&
    JAVA_HOME=`cygpath --unix "$JAVA_HOME"`
  [ -n "$CLASSPATH" ] &&
    CLASSPATH=`cygpath --path --unix "$CLASSPATH"`
fi

# For Mingw, ensure paths are in UNIX format before anything is touched
if $mingw ; then
  [ -n "$M2_HOME" ] &&
    M2_HOME="`(cd "$M2_HOME"; pwd)`"
  [ -n "$JAVA_HOME" ] &&
    JAVA_HOME="`(cd "$JAVA_HOME"; pwd)`"
fi

if [ -z "$JAVA_HOME" ]; then
  javaExecutable="`which javac`"
  if [ -n "$javaExecutable" ] && ! [ "`expr \"$javaExecutable\" : '\([^ ]*\)'`" = "no" ]; then
    # readlink(1) is not available as standard on Solaris 10.
    readLink=`which readlink`
    if [ ! `expr "$readLink" : '\([^ ]*\)'` = "no" ]; then
      if $darwin ; then
        javaHome="`dirname \"$javaExecutable\"`"
        javaExecutable="`cd \"$javaHome\" && pwd -P`/javac"
      else
        javaExecutable="`readlink -f \"$javaExecutable\"`"
      fi
      javaHome="`dirname \"$javaExecutable\"`"
      javaHome=`expr "$javaHome" : '\(.*\)/bin'`
      JAVA_HOME="$javaHome"
      export JAVA_HOME
    fi
  fi
fi

if [ -z "$JAVACMD" ] ; then
  if [ -n "$JAVA_HOME"  ] ; then
    if [ -x "$JAVA_HOME/jre/sh/java" ] ; then
      # IBM's JDK on AIX uses strange locations for the executables
      JAVACMD="$JAVA_HOME/jre/sh/java"
    else
      JAVACMD="$JAVA_HOME/bin/java"
    fi
  else
    JAVACMD="`\\unset -f command; \\command -v java`"
  fi
fi

if [ ! -x "$JAVACMD" ] ; then
  echo "Error: JAVA_HOME is not defined correctly." >&2
  echo "  We cannot execute $JAVACMD" >&2
  exit 1
fi

if [ -z "$JAVA_HOME" ] ; then
  echo "Warning: JAVA_HOME environment variable is not set."
fi

CLASSWORLDS_LAUNCHER=org.codehaus.plexus.classworlds.launcher.Launcher

# traverses directory structure from process work directory to filesystem root
# first directory with .mvn subdirectory is considered project base directory
find_maven_basedir() {

  if [ -z "$1" ]
  then
    echo "Path not specified to find_maven_basedir"
    return 1
  fi

  basedir="$1"
  wdir="$1"
  while [ "$wdir" != '/' ] ; do
    if [ -d "$wdir"/.mvn ] ; then
      basedir=$wdir
      break
    fi
    # workaround for JBEAP-8937 (on Solaris 10/Sparc)
    if [ -d "${wdir}" ]; then
      wdir=`cd "$wdir/.."; pwd`
    fi
    # end of workaround
  done
  echo "${basedir}"
}

# concatenates all lines of a file
concat_lines() {
  if [ -f "$1" ]; then
    echo "$(tr -s '\n' ' ' < "$1")"
  fi
}

BASE_DIR=`find_maven_basedir "$(pwd)"`
if [ -z "$BASE_DIR" ]; then
  exit 1;
fi

download_with_retries() {
    targetPath="$1"; label="$2"; shift 2
    attempts=1; delay=5
    while [ "$attempts" -le 5 ]; do
        "$@" && return 0
        rm -f "$targetPath"
        if [ "$attempts" -lt 5 ]; then
            echo "$label download failed, retrying in $delay seconds ..." >&2
            sleep "$delay"
            delay=`expr "$delay" \* 2`
        fi
        attempts=`expr "$attempts" + 1`
    done
    return 1
}

check_sha256() {
    if command -v sha256sum > /dev/null; then
        actualSha256=`sha256sum < "$1" | cut -d' ' -f1`
    elif command -v shasum > /dev/null; then
        actualSha256=`shasum -a 256 < "$1" | cut -d' ' -f1`
    else
        echo "Cannot check $3: no sha256sum or shasum" >&2
        rm -f "$1"
        return 1
    fi
    [ "$actualSha256" = "$2" ] && return 0
    echo "$3 has SHA-256 $actualSha256, expected $2" >&2
    rm -f "$1"
    return 1
}

##########################################################################################
# Extension to allow automatically downloading the maven-wrapper.jar from Maven-central
# This allows using the maven wrapper in projects that prohibit checking in binary data.
##########################################################################################
if [ -r "$BASE_DIR/.mvn/wrapper/maven-wrapper.jar" ]; then
    if [ "$MVNW_VERBOSE" = true ]; then
      echo "Found .mvn/wrapper/maven-wrapper.jar"
    fi
else
    if [ "$MVNW_VERBOSE" = true ]; then
      echo "Couldn't find .mvn/wrapper/maven-wrapper.jar, downloading it ..."
    fi
    if [ -n "$MVNW_REPOURL" ]; then
      jarUrl="$MVNW_REPOURL/org/apache/maven/wrapper/maven-wrapper/3.1.0/maven-wrapper-3.1.0.jar"
    else
      jarUrl="https://repo.maven.apache.org/maven2/org/apache/maven/wrapper/maven-wrapper/3.1.0/maven-wrapper-3.1.0.jar"
    fi
    while IFS="=" read key value; do
      case "$key" in (wrapperUrl) jarUrl="$value"; break ;;
      esac
    done < "$BASE_DIR/.mvn/wrapper/maven-wrapper.properties"
    if [ "$MVNW_VERBOSE" = true ]; then
      echo "Downloading from: $jarUrl"
    fi
    wrapperJarPath="$BASE_DIR/.mvn/wrapper/maven-wrapper.jar"
    if $cygwin; then
      wrapperJarPath=`cygpath --path --windows "$wrapperJarPath"`
    fi

    # Maven Central sometimes answers every attempt with 429 or 404 (#13461). Only then, and only
    # for the default Maven Central URL, the jar is taken from Google's mirror of Maven Central,
    # and it is kept only if it is the jar published on Maven Central.
    centralJarUrl="https://repo.maven.apache.org/maven2/org/apache/maven/wrapper/maven-wrapper/3.1.0/maven-wrapper-3.1.0.jar"
    mirrorJarUrl="https://maven-central.storage-download.googleapis.com/maven2/org/apache/maven/wrapper/maven-wrapper/3.1.0/maven-wrapper-3.1.0.jar"
    wrapperJarSha256="46b0acdfe3da08b3f40d25bd135858b6014ee62b92883768995c946a3b446bd6"

    use_mirror() {
        [ "$jarUrl" = "$centralJarUrl" ] || return 1
        echo "Maven wrapper download from Maven Central failed, trying $mirrorJarUrl ..." >&2
    }

    if command -v wget > /dev/null; then
        if [ "$MVNW_VERBOSE" = true ]; then
          echo "Found wget ... using wget"
        fi
        if [ -z "$MVNW_USERNAME" ] || [ -z "$MVNW_PASSWORD" ]; then
            download_with_retries "$wrapperJarPath" "Maven wrapper" wget "$jarUrl" -O "$wrapperJarPath" \
                || { use_mirror && download_with_retries "$wrapperJarPath" "Maven wrapper" wget "$mirrorJarUrl" -O "$wrapperJarPath" && check_sha256 "$wrapperJarPath" "$wrapperJarSha256" "the Maven wrapper jar from the mirror"; }
        else
            download_with_retries "$wrapperJarPath" "Maven wrapper" wget --http-user="$MVNW_USERNAME" --http-password="$MVNW_PASSWORD" "$jarUrl" -O "$wrapperJarPath"
        fi
    elif command -v curl > /dev/null; then
        if [ "$MVNW_VERBOSE" = true ]; then
          echo "Found curl ... using curl"
        fi
        if [ -z "$MVNW_USERNAME" ] || [ -z "$MVNW_PASSWORD" ]; then
            download_with_retries "$wrapperJarPath" "Maven wrapper" curl -o "$wrapperJarPath" "$jarUrl" -f \
                || { use_mirror && download_with_retries "$wrapperJarPath" "Maven wrapper" curl -o "$wrapperJarPath" "$mirrorJarUrl" -f && check_sha256 "$wrapperJarPath" "$wrapperJarSha256" "the Maven wrapper jar from the mirror"; }
        else
            download_with_retries "$wrapperJarPath" "Maven wrapper" curl --user "$MVNW_USERNAME:$MVNW_PASSWORD" -o "$wrapperJarPath" "$jarUrl" -f
        fi

    else
        if [ "$MVNW_VERBOSE" = true ]; then
          echo "Falling back to using Java to download"
        fi
        javaClass="$BASE_DIR/.mvn/wrapper/MavenWrapperDownloader.java"
        # For Cygwin, switch paths to Windows format before running javac
        if $cygwin; then
          javaClass=`cygpath --path --windows "$javaClass"`
        fi
        if [ -e "$javaClass" ]; then
            if [ ! -e "$BASE_DIR/.mvn/wrapper/MavenWrapperDownloader.class" ]; then
                if [ "$MVNW_VERBOSE" = true ]; then
                  echo " - Compiling MavenWrapperDownloader.java ..."
                fi
                # Compiling the Java class
                ("$JAVA_HOME/bin/javac" "$javaClass")
            fi
            if [ -e "$BASE_DIR/.mvn/wrapper/MavenWrapperDownloader.class" ]; then
                # Running the downloader
                if [ "$MVNW_VERBOSE" = true ]; then
                  echo " - Running MavenWrapperDownloader.java ..."
                fi
                ("$JAVA_HOME/bin/java" -cp .mvn/wrapper MavenWrapperDownloader "$MAVEN_PROJECTBASEDIR")
            fi
        fi
    fi
fi
##########################################################################################
# End of extension
##########################################################################################

export MAVEN_PROJECTBASEDIR=${MAVEN_BASEDIR:-"$BASE_DIR"}
if [ "$MVNW_VERBOSE" = true ]; then
  echo $MAVEN_PROJECTBASEDIR
fi
MAVEN_OPTS="$(concat_lines "$MAVEN_PROJECTBASEDIR/.mvn/jvm.config") $MAVEN_OPTS"

# Pre-fetch the default Maven distribution ZIP with retries, mirror fallback, and SHA-256 check (#14338).
centralDistUrl="https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.8.4/apache-maven-3.8.4-bin.zip"
mirrorDistUrl="https://maven-central.storage-download.googleapis.com/maven2/org/apache/maven/apache-maven/3.8.4/apache-maven-3.8.4-bin.zip"
distZipSha256="ccd67d1ee4fd79339c9b6f95d1e5e1e0e0209a8c1b095d9291e009afa0a492a5"
distUrl=""; distSha256=""; distCount=0; skipDist=false
[ -z "$MVNW_REPOURL" ] && [ -z "$MVNW_USERNAME" ] && [ -z "$MVNW_PASSWORD" ] || skipDist=true
case "${MAVEN_WRAPPER_ALWAYS_DOWNLOAD:-}" in [tT][rR][uU][eE]) skipDist=true ;; esac
case " $MAVEN_OPTS $MAVEN_DEBUG_OPTS $MAVEN_CONFIG $* " in *" -Dmaven.user.home="*) skipDist=true ;; esac
if [ "$skipDist" = false ] && [ -r "$BASE_DIR/.mvn/wrapper/maven-wrapper.properties" ]; then
    cr=`printf '\r'`
    tab=`printf '\t'`
    while IFS= read -r line || [ -n "$line" ]; do
        line=${line%"$cr"}
        line=${line#"${line%%[! $tab]*}"}
        case "$line" in ""|\#*|\!*) continue ;; esac
        case "$line" in *\\) skipDist=true; break ;; esac
        rawKey=${line%%[=:$tab ]*}
        case "$rawKey" in *\\*) skipDist=true; break ;; esac
        rest=${line#"$rawKey"}
        rest=${rest#"${rest%%[! $tab]*}"}
        case "$rawKey" in
            distributionUrl|distributionBase|zipStoreBase|distributionPath|zipStorePath|alwaysDownload|distributionSha256Sum)
                case "$rest" in
                    =*)
                        value=${rest#=}
                        value=${value#"${value%%[! $tab]*}"}
                        ;;
                    *)
                        # Colon/whitespace separator (or bare key) is valid Java properties syntax; skip pre-fetch.
                        skipDist=true
                        break
                        ;;
                esac
                case "$rawKey" in
                    distributionUrl)
                        distCount=$((distCount + 1))
                        distUrl="$value"
                        [ "$distCount" -le 1 ] || { skipDist=true; break; }
                        ;;
                    distributionBase|zipStoreBase) [ "$value" = "MAVEN_USER_HOME" ] || { skipDist=true; break; } ;;
                    distributionPath|zipStorePath) [ "$value" = "wrapper/dists" ] || { skipDist=true; break; } ;;
                    alwaysDownload) case "$value" in [tT][rR][uU][eE]|*\\*) skipDist=true; break ;; esac ;;
                    distributionSha256Sum) distSha256="$value" ;;
                esac
                ;;
        esac
    done < "$BASE_DIR/.mvn/wrapper/maven-wrapper.properties"
fi
if [ "$skipDist" = false ] && [ "$distUrl" = "$centralDistUrl" ] \
    && { [ -z "$distSha256" ] || [ "$distSha256" = "$distZipSha256" ]; }; then
    distZipDir="${MAVEN_USER_HOME:-$HOME/.m2}/wrapper/dists/apache-maven-3.8.4-bin/52ccbt68d252mdldqsfsn03jlf"
    distZipPath="$distZipDir/apache-maven-3.8.4-bin.zip"
    distZipPart="$distZipPath.part.$$"
    if [ ! -f "$distZipPath" ] && [ ! -f "$distZipDir/apache-maven-3.8.4/bin/mvn" ] \
        && { command -v wget > /dev/null || command -v curl > /dev/null; }; then
        if ! command -v sha256sum > /dev/null && ! command -v shasum > /dev/null; then
            echo "Cannot check the Maven distribution zip: no sha256sum or shasum; falling back to MavenWrapperMain" >&2
        elif ! mkdir -p "$distZipDir"; then
            echo "Cannot create Maven distribution cache directory $distZipDir; falling back to MavenWrapperMain" >&2
        else
            distZipOut="$distZipPart"
            $cygwin && distZipOut=`cygpath --path --windows "$distZipPart"`
            fetch_dist() { if command -v wget > /dev/null; then wget -O "$distZipOut" "$1"; else curl -fL -o "$distZipOut" "$1"; fi; }
            if download_with_retries "$distZipPart" "Maven distribution" fetch_dist "$centralDistUrl" \
                && check_sha256 "$distZipPart" "$distZipSha256" "the Maven distribution zip"; then
                mv -f "$distZipPart" "$distZipPath" || { rm -f "$distZipPart"; echo "Failed to move Maven distribution to $distZipPath; falling back to MavenWrapperMain" >&2; }
            else
                echo "Maven distribution download from Maven Central failed, trying $mirrorDistUrl ..." >&2
                if download_with_retries "$distZipPart" "Maven distribution" fetch_dist "$mirrorDistUrl"; then
                    if check_sha256 "$distZipPart" "$distZipSha256" "the Maven distribution zip from the mirror"; then
                        mv -f "$distZipPart" "$distZipPath" || { rm -f "$distZipPart"; echo "Failed to move Maven distribution to $distZipPath; falling back to MavenWrapperMain" >&2; }
                    else
                        rm -f "$distZipPart"
                        exit 1
                    fi
                else
                    rm -f "$distZipPart"
                    echo "Failed to download Maven distribution from $centralDistUrl or mirror $mirrorDistUrl; falling back to MavenWrapperMain" >&2
                fi
            fi
        fi
    fi
fi

# For Cygwin, switch paths to Windows format before running java
if $cygwin; then
  [ -n "$M2_HOME" ] &&
    M2_HOME=`cygpath --path --windows "$M2_HOME"`
  [ -n "$JAVA_HOME" ] &&
    JAVA_HOME=`cygpath --path --windows "$JAVA_HOME"`
  [ -n "$CLASSPATH" ] &&
    CLASSPATH=`cygpath --path --windows "$CLASSPATH"`
  [ -n "$MAVEN_PROJECTBASEDIR" ] &&
    MAVEN_PROJECTBASEDIR=`cygpath --path --windows "$MAVEN_PROJECTBASEDIR"`
fi

# Provide a "standardized" way to retrieve the CLI args that will
# work with both Windows and non-Windows executions.
MAVEN_CMD_LINE_ARGS="$MAVEN_CONFIG $@"
export MAVEN_CMD_LINE_ARGS

WRAPPER_LAUNCHER=org.apache.maven.wrapper.MavenWrapperMain

exec "$JAVACMD" \
  $MAVEN_OPTS \
  $MAVEN_DEBUG_OPTS \
  -classpath "$MAVEN_PROJECTBASEDIR/.mvn/wrapper/maven-wrapper.jar" \
  "-Dmaven.home=${M2_HOME}" \
  "-Dmaven.multiModuleProjectDirectory=${MAVEN_PROJECTBASEDIR}" \
  ${WRAPPER_LAUNCHER} $MAVEN_CONFIG "$@"
