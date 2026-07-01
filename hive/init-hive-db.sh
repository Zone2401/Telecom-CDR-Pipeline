#!/bin/bash
# =============================================================================
# init-hive-db.sh
# Chạy tự động khi PostgreSQL container khởi động lần đầu
# Tạo database riêng cho Hive Metastore (tách khỏi telecom_billing)
# =============================================================================

set -e

echo "[*] Khởi tạo database cho Hive Metastore và Metabase..."

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL

    -- Database cho Hive Metastore (quản lý schema của các bảng Delta Lake)
    CREATE DATABASE hive_metastore
        WITH OWNER = $POSTGRES_USER
        ENCODING = 'UTF8'
        LC_COLLATE = 'en_US.utf8'
        LC_CTYPE = 'en_US.utf8';

    -- Database cho Metabase (lưu cấu hình dashboard)
    CREATE DATABASE metabase
        WITH OWNER = $POSTGRES_USER
        ENCODING = 'UTF8'
        LC_COLLATE = 'en_US.utf8'
        LC_CTYPE = 'en_US.utf8';

    -- Grant quyền đầy đủ
    GRANT ALL PRIVILEGES ON DATABASE hive_metastore TO $POSTGRES_USER;
    GRANT ALL PRIVILEGES ON DATABASE metabase TO $POSTGRES_USER;

EOSQL

echo "[✓] Đã tạo databases: hive_metastore, metabase"