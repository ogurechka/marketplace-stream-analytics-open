
#!/usr/bin/env bash

set -euo pipefail

# Корневая директория проекта
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$ROOT"

# Активация виртуального окружения
source "$ROOT/.venv/bin/activate"

# Дополнительная зависимость Spark
POOL_JAR="$ROOT/lib/commons-pool2-2.13.0.jar"

# Запуск потокового приложения
exec /usr/lib/spark3/bin/spark-submit \
    --master yarn \
    --deploy-mode client \
    --driver-memory 1g \
    --driver-class-path "$POOL_JAR" \
    --jars "$POOL_JAR" \
    --conf spark.yarn.stagingDir=/tmp \
    --conf spark.local.dir="$ROOT/spark-tmp" \
    --conf spark.executor.extraClassPath=/usr/lib/hive/lib/commons-pool2-2.13.0.jar \
    --conf spark.executor.instances=1 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1g \
    --conf spark.sql.shuffle.partitions=2 \
    "$ROOT/spark/generated_stream.py"
