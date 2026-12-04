#!/usr/bin/env bash
# Cài & khởi động toàn bộ stack KHÔNG cần Docker (dành cho Google Colab).
# Chạy 1 lần mỗi session: bash colab/setup_colab.sh
set -uo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_DIR"

echo "[1/6] Java 17 + PostgreSQL"
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
  openjdk-17-jdk-headless postgresql postgresql-contrib wget >/dev/null
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

echo "[2/6] Spark 3.5.5"
SPARK_VER=3.5.5
SPARK_DIR="$HOME/spark-$SPARK_VER-bin-hadoop3"
if [ ! -d "$SPARK_DIR" ]; then
  wget -q "https://archive.apache.org/dist/spark/spark-$SPARK_VER/spark-$SPARK_VER-bin-hadoop3.tgz" -O /tmp/spark.tgz
  tar -xzf /tmp/spark.tgz -C "$HOME"
fi
export SPARK_HOME="$SPARK_DIR"

echo "[3/6] Kafka 3.9.0 (KRaft)"
KAFKA_VER=3.9.0
export KAFKA_HOME="$HOME/kafka_2.13-$KAFKA_VER"
if [ ! -d "$KAFKA_HOME" ]; then
  wget -q "https://archive.apache.org/dist/kafka/$KAFKA_VER/kafka_2.13-$KAFKA_VER.tgz" -O /tmp/kafka.tgz
  tar -xzf /tmp/kafka.tgz -C "$HOME"
fi

echo "[4/6] PostgreSQL: role/db + schema"
sudo service postgresql start >/dev/null 2>&1 || sudo pg_ctlcluster 15 main start >/dev/null 2>&1
sleep 2
sudo -u postgres psql -tAc "SELECT 1 FROM pg_roles WHERE rolname='hw4'" | grep -q 1 \
  || sudo -u postgres psql -c "CREATE ROLE hw4 LOGIN PASSWORD 'hw4'"
sudo -u postgres psql -tAc "SELECT 1 FROM pg_database WHERE datname='hw4'" | grep -q 1 \
  || sudo -u postgres createdb -O hw4 hw4
PGPASSWORD=hw4 psql -h 127.0.0.1 -U hw4 -d hw4 -f sql/01_schema.sql >/dev/null

echo "[5/6] Kafka: format KRaft + start + tạo topic"
mkdir -p /content/kafka-logs
PROPS="$KAFKA_HOME/config/kraft/hw4.properties"
if [ ! -f "$PROPS" ]; then
  cp "$KAFKA_HOME/config/kraft/server.properties" "$PROPS"
  sed -i 's|^log.dirs=.*|log.dirs=/content/kafka-logs|' "$PROPS"
fi
if [ ! -f /content/kafka-logs/meta.properties ]; then
  CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
  "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$PROPS" >/dev/null
fi
"$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$PROPS"
for _ in $(seq 1 40); do
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break
  sleep 2
done
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 \
  --create --topic events --partitions 1 --replication-factor 1 --if-not-exists >/dev/null

echo "[6/6] Python deps + connector jars"
curl -LsSf https://astral.sh/uv/install.sh | sh >/dev/null 2>&1
export PATH="$HOME/.local/bin:$PATH"
uv sync -q
uv run python -c "from hw4.sparkctl import fetch_jars; import json; print(json.dumps(fetch_jars(), indent=2))"

# Đưa jar vào thư mục jars của Spark: cần cho Class.forName / DriverManager trong
# foreachBatch khi chạy native (không có Docker để mount classpath).
cp -n spark/jars/*.jar "$SPARK_HOME/jars/" 2>/dev/null || true

cat > colab/env.sh <<EOF
export JAVA_HOME=$JAVA_HOME
export SPARK_HOME=$SPARK_HOME
export KAFKA_HOME=$KAFKA_HOME
export PATH="$SPARK_HOME/bin:$KAFKA_HOME/bin:$HOME/.local/bin:\$PATH"
export HW4_NATIVE=1
export HW4_PG=postgresql://hw4:hw4@localhost:5432/hw4
export HW4_KAFKA=localhost:9092
export HW4_ENV_DESC="Google Colab VM, \$(nproc) vCPU / \$(free -g | awk '/^Mem:/{print \$2}') GB RAM, Dockerless (native)"
export MPLBACKEND=Agg
EOF
echo "SETUP OK -> chạy: bash colab/run_all.sh"
