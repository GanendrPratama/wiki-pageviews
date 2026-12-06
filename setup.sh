#!/usr/bin/env bash
# One-time install of Java, Hadoop (HDFS only), HBase in pseudo-distributed mode and Kafka (KRaft),
# using the same configuration as the original Raspberry Pi.
# Tested on Debian 13 (aarch64). Should work on Debian/Ubuntu x86_64 or aarch64.
# Usage: ./setup.sh            (installs to /opt, needs sudo once)
set -euo pipefail
REPO=$(cd "$(dirname "$0")" && pwd)

# 1) Packages
if command -v apt-get >/dev/null; then
  pkgs="curl python3"
  command -v java >/dev/null || pkgs+=" openjdk-21-jdk-headless"
  sudo apt-get update -qq
  sudo apt-get install -y -qq $pkgs
fi
source "$REPO/env.sh"
[[ -n ${JAVA_HOME:-} ]] || { echo "Java not found; install JDK 17 or 21 first" >&2; exit 1; }
echo "JAVA_HOME=$JAVA_HOME"

# 2) Download and extract
arch=$(uname -m)
hadoop_tar=hadoop-$HADOOP_VERSION.tar.gz
[[ $arch == aarch64 ]] && hadoop_tar=hadoop-$HADOOP_VERSION-aarch64.tar.gz
hbase_tar=hbase-$HBASE_VERSION-hadoop3-bin.tar.gz
kafka_tar=kafka_2.13-$KAFKA_VERSION.tgz
dl() { # $1 = path under the Apache dist tree
  local f; f=$(basename "$1")
  [[ -s $REPO/downloads/$f ]] && return 0
  mkdir -p "$REPO/downloads"
  curl -fL --retry 3 -o "$REPO/downloads/$f.part" "https://dlcdn.apache.org/$1" \
    || curl -fL --retry 3 -o "$REPO/downloads/$f.part" "https://archive.apache.org/dist/$1"
  mv "$REPO/downloads/$f.part" "$REPO/downloads/$f"
}
# Use sudo only when INSTALL_DIR is not writable (e.g. /opt); a home folder stays user-owned.
mkdir -p "$INSTALL_DIR" 2>/dev/null || sudo mkdir -p "$INSTALL_DIR"
maybe_sudo() { if [[ -w $INSTALL_DIR ]]; then "$@"; else sudo "$@"; fi; }
if [[ ! -d $INSTALL_DIR/hadoop-$HADOOP_VERSION ]]; then
  dl "hadoop/common/hadoop-$HADOOP_VERSION/$hadoop_tar"
  maybe_sudo tar -xzf "$REPO/downloads/$hadoop_tar" -C "$INSTALL_DIR"
fi
if [[ ! -d $INSTALL_DIR/hbase-$HBASE_VERSION-hadoop3 ]]; then
  dl "hbase/$HBASE_VERSION/$hbase_tar"
  maybe_sudo tar -xzf "$REPO/downloads/$hbase_tar" -C "$INSTALL_DIR"
fi
if [[ ! -d $INSTALL_DIR/kafka_2.13-$KAFKA_VERSION ]]; then
  dl "kafka/$KAFKA_VERSION/$kafka_tar"
  maybe_sudo tar -xzf "$REPO/downloads/$kafka_tar" -C "$INSTALL_DIR"
fi
maybe_sudo ln -sfn "$INSTALL_DIR/hadoop-$HADOOP_VERSION" "$HADOOP_HOME"
maybe_sudo ln -sfn "$INSTALL_DIR/hbase-$HBASE_VERSION-hadoop3" "$HBASE_HOME"
maybe_sudo ln -sfn "$INSTALL_DIR/kafka_2.13-$KAFKA_VERSION" "$KAFKA_HOME"
maybe_sudo chown -R "$(id -un):$(id -gn)" "$INSTALL_DIR/hadoop-$HADOOP_VERSION" "$INSTALL_DIR/hbase-$HBASE_VERSION-hadoop3" \
  "$INSTALL_DIR/kafka_2.13-$KAFKA_VERSION"

# 3) Configuration
sed "s|__HADOOP_HOME__|$HADOOP_HOME|g" "$REPO/config/hadoop/core-site.xml" > "$HADOOP_HOME/etc/hadoop/core-site.xml"
sed "s|__HADOOP_HOME__|$HADOOP_HOME|g" "$REPO/config/hadoop/hdfs-site.xml" > "$HADOOP_HOME/etc/hadoop/hdfs-site.xml"
grep -q '^export JAVA_HOME=' "$HADOOP_HOME/etc/hadoop/hadoop-env.sh" \
  || echo "export JAVA_HOME=$JAVA_HOME" >> "$HADOOP_HOME/etc/hadoop/hadoop-env.sh"
sed "s|__ZK_DIR__|$ZK_DIR|g" "$REPO/config/hbase/hbase-site.xml" > "$HBASE_HOME/conf/hbase-site.xml"
if ! grep -q 'Appended to .*by setup.sh' "$HBASE_HOME/conf/hbase-env.sh"; then
  sed "s|__JAVA_HOME__|$JAVA_HOME|g" "$REPO/config/hbase/hbase-env.sh" >> "$HBASE_HOME/conf/hbase-env.sh"
fi
mkdir -p "$ZK_DIR"
sed "s|__KAFKA_DATA__|$KAFKA_DATA|g" "$REPO/config/kafka/server.properties" > "$KAFKA_HOME/config/wiki-server.properties"

# 4) Format HDFS once
if [[ ! -d $HADOOP_HOME/data/namenode/current ]]; then
  "$HADOOP_HOME/bin/hdfs" namenode -format -nonInteractive
fi
# 5) Format Kafka's KRaft storage once (one node is broker and controller)
if [[ ! -f $KAFKA_DATA/meta.properties ]]; then
  "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" \
    -c "$KAFKA_HOME/config/wiki-server.properties"
fi
echo "Setup done. Next: ./start.sh"
