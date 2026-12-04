
# cek isi dari stock-ohlcv-live
docker compose exec pyspark bash -c \
  'PYTHONPATH=/usr/local/spark/python/lib/pyspark.zip:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip \
   SPARK_HOME=/usr/local/spark /opt/conda/bin/python /home/jovyan/work/processing/peek_candles.py'


docker compose up -d          # kafka, akhq, pyspark, grafana
python producer/producer.py   # terminal 1
docker exec -it pyspark bash -c "cd /home/jovyan/work/processing && python ohlcv_job.py"   # terminal 2