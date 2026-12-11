# -*- coding: utf-8 -*-
"""Bir S3 klasöründe okuyucunun gördüğü dosyaları zamanla izler (Z7 atomik yazma deneyi için).

  python analiz/z7_s3_izle.py <kova> <önek> <saniye>
Her durum değişiminde: görünen veri dosyası, _temporary altındaki dosya, _SUCCESS ve Delta commit sayısı.
"""
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import s3  # noqa: E402

kova, onek, sure = sys.argv[1], sys.argv[2], float(sys.argv[3])
c = s3()
t0 = time.time()
onceki = None
while time.time() - t0 < sure:
    anahtarlar = []
    for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        anahtarlar += [o["Key"] for o in sayfa.get("Contents", [])]
    durum = (sum(1 for k in anahtarlar if k.endswith(".parquet") and "_temporary" not in k),
             sum(1 for k in anahtarlar if "_temporary" in k),
             any(k.endswith("_SUCCESS") for k in anahtarlar),
             sum(1 for k in anahtarlar if "_delta_log/" in k and k.endswith(".json")))
    if durum != onceki:
        print(f"  [izle {datetime.now(timezone.utc):%H:%M:%S}] t={time.time() - t0:5.1f}s  veri_dosyasi={durum[0]:>3}  "
              f"_temporary={durum[1]:>3}  _SUCCESS={durum[2]}  delta_commit={durum[3]}", flush=True)
        onceki = durum
    time.sleep(0.5)
