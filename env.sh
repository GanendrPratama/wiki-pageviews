# Shared settings. Sourced by every script; override any value by exporting it first.
HADOOP_VERSION=${HADOOP_VERSION:-3.5.0}
HBASE_VERSION=${HBASE_VERSION:-2.6.7}
KAFKA_VERSION=${KAFKA_VERSION:-4.3.2}
INSTALL_DIR=${INSTALL_DIR:-/opt}
export HADOOP_HOME=${HADOOP_HOME:-$INSTALL_DIR/hadoop}
export HBASE_HOME=${HBASE_HOME:-$INSTALL_DIR/hbase}
export KAFKA_HOME=${KAFKA_HOME:-$INSTALL_DIR/kafka}
export KAFKA_DATA=${KAFKA_DATA:-$HOME/kafka-data}
export KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-localhost:9092}
export HBASE_REST_PORT=${HBASE_REST_PORT:-8070}   # 8080 is ZooKeeper's admin server, 8085 the REST info page
export ZK_DIR=${ZK_DIR:-$HOME/hbase-zk}
if [[ -z ${JAVA_HOME:-} ]] && command -v java >/dev/null; then
  JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")
fi
export JAVA_HOME
export PATH=$HADOOP_HOME/bin:$HBASE_HOME/bin:$KAFKA_HOME/bin:$PATH
