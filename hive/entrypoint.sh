#!/bin/bash
set -e

export HADOOP_CLASSPATH=${HADOOP_HOME}/share/hadoop/tools/lib/*:${HADOOP_CLASSPATH}

# Inject biến môi trường vào hive-site.xml bằng envsubst (gettext-base đã cài trong Dockerfile)
echo "[*] Inject biến môi trường vào hive-site.xml..."
export HIVE_SITE_VARS='${POSTGRES_USER} ${POSTGRES_PASSWORD} ${SPARK_MINIO_USER} ${SPARK_MINIO_PASSWORD}'
cat /opt/hive/conf/hive-site.xml \
  | envsubst "$HIVE_SITE_VARS" \
  > /opt/hive/conf/hive-site.xml.tmp \
  && mv /opt/hive/conf/hive-site.xml.tmp /opt/hive/conf/hive-site.xml
echo "[✓] hive-site.xml đã được cập nhật"

# Verify
echo "[*] ConnectionUserName sau inject:"
grep -A1 "ConnectionUserName" /opt/hive/conf/hive-site.xml | grep "<value>"

# Wait for PostgreSQL
echo "[*] Chờ PostgreSQL sẵn sàng..."
while ! nc -z postgres-db 5432; do
  echo "    Waiting for postgres-db:5432..."
  sleep 2
done
echo "[✓] PostgreSQL sẵn sàng"

# Init schema nếu chưa có, bỏ qua nếu đã tồn tại
echo "[*] Kiểm tra Hive schema..."
if $HIVE_HOME/bin/schematool -dbType postgres -info 2>/dev/null; then
  echo "[✓] Schema đã tồn tại, bỏ qua init"
else
  echo "[*] Chưa có schema, tiến hành initSchema..."
  $HIVE_HOME/bin/schematool -dbType postgres -initSchema
  echo "[✓] initSchema hoàn tất"
fi

# Start metastore
echo "[*] Khởi động Hive Metastore..."
exec $HIVE_HOME/bin/hive --service metastore