#!/usr/bin/env bash
# Temps d'entraînement Spark selon la taille des données et le nombre de cœurs
for f in 0.25 0.5 1.0; do
  for m in "local[1]" "local[*]"; do
    echo "=== $m, fraction $f ==="
    spark-submit --master "$m" --driver-memory 4g spark/train_model.py $f 2>/dev/null | grep -E '"(accuracy|train_seconds|train_size)"'
  done
done