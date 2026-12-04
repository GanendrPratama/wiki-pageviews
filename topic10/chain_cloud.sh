#!/usr/bin/env bash
cd "$(dirname "$0")"
export TGL=${TGL:-2026-11-29}
R=results_rt; mkdir -p $R
until docker exec hiveserver2 bash -c 'echo > /dev/tcp/localhost/10000' 2>/dev/null; do sleep 3; done
./show.sh sql/show_connect.sql > $R/connect.txt 2>&1
nohup ./memwatch.sh "HiveServer2|hiveserver2" $R/mem_hive.txt >/dev/null 2>&1 & mw=$!
s=$(date +%s); ./bl.sh sql/setup_hive.sql > $R/setup_hive_1x.txt 2>&1; echo "setup_1x $(( $(date +%s)-s ))" >> $R/timing.txt
sed "s/'2026-10-31'/'$TGL'/" sql/show_q1.sql > ${TMPDIR:-/tmp}/q1.sql; ./show.sh ${TMPDIR:-/tmp}/q1.sql > $R/hive_q1_result.txt 2>&1
sed "s/'2026-10-31'/'$TGL'/g" sql/show_q3.sql > ${TMPDIR:-/tmp}/q3.sql; ./show.sh ${TMPDIR:-/tmp}/q3.sql > $R/hive_q3_result.txt 2>&1
./show.sh sql/show_q2.sql > $R/hive_q2_result.txt 2>&1
python3 hive_bench.py > $R/hive_1x.txt 2>&1
s=$(date +%s); ./bl.sh sql/setup_hive_big.sql > $R/setup_hive_big.txt 2>&1; echo "setup_big $(( $(date +%s)-s ))" >> $R/timing.txt
python3 hive_bench.py _big > $R/hive_big.txt 2>&1
kill $mw
docker stop hiveserver2
nohup ./memwatch.sh "topic10-wiki|pyspark" $R/mem_spark.txt >/dev/null 2>&1 & mw=$!
./venv/bin/python spark_bench.py data/pageviews.csv 1x 2>&1 | grep -v WARN > $R/spark_1x.txt
./venv/bin/python spark_results.py 2>&1 | grep -v WARN > $R/spark_results.txt
./venv/bin/python spark_bench.py data/pageviews_big.csv big 2>&1 | grep -v WARN > $R/spark_big.txt
kill $mw
echo ALLDONE >> $R/timing.txt
