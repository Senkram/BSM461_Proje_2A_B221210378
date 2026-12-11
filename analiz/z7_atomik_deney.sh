#!/usr/bin/env bash
# Z7 atomik yazma deneyi: çıplak Parquet ve Delta tablosuna ~20 M satırlık OVERWRITE başlatılır ve
# yazma sürerken spark-submit süreci kill -9 ile öldürülür (çökme benzetimi). Bu sırada okuyucunun
# S3'te gördüğü dosyalar izlenir; sonunda iki tablo kontrol edilir.
# Depo kökünden (Git Bash'te önce: export MSYS_NO_PATHCONV=1):
#   bash analiz/z7_atomik_deney.sh 2>&1 | tee kanit/delta-atomik-deney.txt
set -u
cd "$(dirname "$0")/.."
BEKLE="${BEKLE:-3}"   # yeni veri dosyaları S3'te görünmeye başladıktan kaç saniye sonra öldürülsün
# 1 GB sürücü belleği 20 M satırlık yazmada OutOfMemoryError veriyor → yazma işi 2 GB, 4 çekirdek
SUBMIT_YAZ=(spark-submit --driver-memory 2g --master "local[4]")

echo "== 1) Deney tablolarını hazırla (sürüm 0: 1.993.352 satır) =="
docker compose exec -T spark spark-submit analiz/z7_delta_deney.py --kip hazirla 2>&1 | grep -E "hazır|Error|Exception"

for hedef in parquet delta; do
  if [ "$hedef" = parquet ]; then kova=islenmis; onek=_z7/ciplak_parquet/; isaret="_temporary=  *[1-9]"
  else kova=tablolar; onek=_z7/delta_tablo/; isaret="YENI_VERI"; fi
  echo
  echo "== 2) $hedef: overwrite başlat; yeni dosyalar yazılmaya başlayınca +$BEKLE s sonra kill -9 =="
  izlog="$(mktemp)"; log="$(mktemp)"
  docker compose exec -T araclar python analiz/z7_s3_izle.py "$kova" "$onek" 150 > "$izlog" 2>&1 &
  izle=$!
  sleep 2
  ilk=$(head -1 "$izlog" | sed -n 's/.*veri_dosyasi= *\([0-9]*\).*/\1/p')
  docker compose exec -T spark "${SUBMIT_YAZ[@]}" analiz/z7_delta_deney.py --kip yaz --hedef "$hedef" > "$log" 2>&1 &
  for _ in $(seq 1 300); do
    if [ "$hedef" = parquet ]; then grep -qE "$isaret" "$izlog" && break
    else awk -v ilk="${ilk:-0}" '{ if (match($0, /veri_dosyasi= *[0-9]+/)) { n=substr($0, RSTART+13)+0; if (n>ilk) f=1 } } END { exit !f }' "$izlog" && break; fi
    grep -qE "YAZMA BITTI|Exception" "$log" && break
    sleep 0.5
  done
  sleep "$BEKLE"
  oldurme="$(date -u +%H:%M:%S)"
  docker compose exec -T spark pkill -9 -f "z7_delta_deney.py --kip yaz" || true
  sleep 12
  kill "$izle" 2>/dev/null; wait 2>/dev/null
  grep "YAZMA BASLADI" "$log"
  echo "  S3 izleme (okuyucunun gördüğü; saatler UTC):"; cat "$izlog"
  echo "  >>> kill -9 spark-submit: $oldurme UTC"
  grep -E "YAZMA BITTI|OutOfMemory|Exception" "$log" && echo "  ⚠️  yazma öldürülmeden bitti ya da hata verdi"
  rm -f "$log" "$izlog"
done

echo
echo "== 3) Kontrol =="
docker compose exec -T spark spark-submit analiz/z7_delta_deney.py --kip kontrol 2>&1 | grep -vE "^\s+at |WARN"
