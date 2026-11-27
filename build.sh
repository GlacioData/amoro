#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# 作用：Maven编译并复制amoro包到output目录（要求 JDK 17+）

# 有错误立即停止
set -e
# 详细打印执行的命令
set -x

function check_jdk17() {
    local java_bin="java"
    if [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/java" ]; then
        java_bin="${JAVA_HOME}/bin/java"
    fi
    local version major
    version=$("$java_bin" -version 2>&1 | head -1 | cut -d'"' -f2)
    if [[ "$version" == 1.* ]]; then
        major=$(echo "$version" | cut -d'.' -f2)
    else
        major=$(echo "$version" | cut -d'.' -f1)
    fi
    if ! [[ "$major" =~ ^[0-9]+$ ]] || [ "$major" -lt 17 ]; then
        echo "Error: Building Amoro requires JDK 17 or higher, detected '${version:-unknown}' from '$java_bin'." >&2
        exit 1
    fi
}

function build_and_copy() {
    # 定义源tar.gz包所在目录
    SOURCE_DIR="./dist/target"

    # 校验 JDK 17+
    check_jdk17

    # Maven编译
    echo "[Starting Maven build...]"
    mvn -v
    mvn clean install -DskipTests -Drat.skip=true -Dspark.version=3.5.4 -P spark-3.5,scala-2.12

    # 查找dist模块的tar.gz包
    if [ ! -d "$SOURCE_DIR" ]; then
        echo "Error: $SOURCE_DIR directory not found" >&2
        exit 1
    fi

    # 查找tar.gz文件
    TAR_FILE=$(ls "$SOURCE_DIR"/apache-amoro-*-bin.tar.gz 2>/dev/null | head -1)

    if [ -z "$TAR_FILE" ]; then
        echo "Error: No matching package found in $SOURCE_DIR (apache-amoro-*-bin.tar.gz)" >&2
        exit 1
    fi

    echo "Found package: $TAR_FILE"

    # 创建output目录并复制构建结果
    echo "Creating output directory and copying build result..."
    rm -rf output
    mkdir -p output
    cp "$TAR_FILE" output/
    echo "Build result copied to output/"
}

build_and_copy

echo "[build and copy done!]"
exit 0
