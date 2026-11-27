#!/usr/bin/env bash
# 起一个独立的 MySQL 8.4（3307），不碰本机 3306
set -uo pipefail
BASE=/opt/homebrew/opt/mysql@8.4
DATA=/tmp/volc-seckill-mysql
PORT=3307
ROOT=$(cd "$(dirname "$0")/.." && pwd)
export PATH="$BASE/bin:$PATH"

if mysqladmin -h127.0.0.1 -P$PORT -uroot ping >/dev/null 2>&1; then
  echo "mysql already up on $PORT"
else
  [ -d "$DATA/mysql" ] || mysqld --initialize-insecure --datadir="$DATA" --basedir="$BASE" \
      --log-error=/tmp/volc-seckill-init.log
  mysqld --datadir="$DATA" --basedir="$BASE" --port=$PORT --socket=/tmp/volc-seckill.sock \
         --mysqlx=0 --daemonize --log-error=/tmp/volc-seckill.err --pid-file=/tmp/volc-seckill.pid \
         --max-connections=600 --innodb-buffer-pool-size=512M
  for i in $(seq 1 40); do
    mysqladmin -h127.0.0.1 -P$PORT -uroot ping >/dev/null 2>&1 && break
    sleep 1
  done
  echo "mysql started on $PORT"
fi

mysql -h127.0.0.1 -P$PORT -uroot --default-character-set=utf8mb4 < "$ROOT/sql/schema.sql"
# 10 个桶 × 20000 = 20 万库存
mysql -h127.0.0.1 -P$PORT -uroot --default-character-set=utf8mb4 volc_seckill -e "
INSERT INTO t_seckill_stock(sku_id,bucket,total,sold)
SELECT 1001, b, 20000, 0 FROM (SELECT 0 b UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
  UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) x;
SELECT COUNT(*) AS stock_rows, SUM(total) AS total FROM t_seckill_stock;"
