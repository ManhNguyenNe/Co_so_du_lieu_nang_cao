#!/bin/bash
# Chay job khoi phuc Silver tu Bronze (trong container spark)
exec spark-submit --master "local[2]" --driver-memory 1g \
  --conf spark.jars.ivy=/opt/ivy \
  --packages io.delta:delta-core_2.12:2.4.0 \
  /opt/pipeline/spark/repair_from_bronze.py
