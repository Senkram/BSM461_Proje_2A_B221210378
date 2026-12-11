#!/usr/bin/env bash
# Z8/Z11 akış deneyleri (satis_akis.py --cikti es arka planda ÇALIŞIRKEN, depo kökünden):
#   bash analiz/akis_deneyi.sh yeniden-baslatma   # akış işi kill -9 ile çöker, 30 s sonra aynı checkpoint ile yeniden başlar
#   bash analiz/akis_deneyi.sh tepe                # 400 olay/s (kart tepesi) ve 800 olay/s (2× tepe), 3'er dk
#   bash analiz/akis_deneyi.sh kafka-kesinti       # üretici çalışırken Kafka 60 s durdurulur
# Her deney penceresi kanit/akis_deney_zamanlari.txt'ye yazılır ve analiz/z8_akis_olcum.py ile ölçülür.
# Git Bash: export MSYS_NO_PATHCONV=1
set -u
cd "$(dirname "$0")/.."
GRUP=B221210378
simdi() { date -u +%Y-%m-%dT%H:%M:%SZ; }
sonra() { date -u -d "+$1 seconds" +%Y-%m-%dT%H:%M:%SZ; }

uretici() {  # $1 etiket, $2 hız, $3 süre (s) — arka planda
  docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon satis --hiz "$2" --sure "$3" \
    > "kanit/uretici_$1.txt" 2>&1 &
}

olc() {  # $1 etiket $2 bas $3 bit $4 not
  local gonderilen
  gonderilen=$(grep -oE "toplam [0-9.]+ olay" "kanit/uretici_$1.txt" | tr -dc '0-9')
  echo "$1 $2 $3" >> kanit/akis_deney_zamanlari.txt
  docker compose exec -T spark spark-submit analiz/z8_akis_olcum.py --etiket "$1" --bas "$2" --bit "$3" \
    ${gonderilen:+--gonderilen $gonderilen} --not "$4" 2>&1 | grep -E "^  [a-z_]+ " | grep -vE "^\s+at "
}

akis_baslat() {
  docker compose exec -T spark spark-submit is/satis_akis.py --cikti es >> kanit/satis_akis_calisma.log 2>&1 &
  for _ in $(seq 1 90); do
    [ "$(grep -c 'Satış akışı başladı' kanit/satis_akis_calisma.log)" -ge "$1" ] && break; sleep 2
  done
}

case "${1:-}" in
yeniden-baslatma)
  E=E4-yeniden-baslatma; BAS=$(simdi)
  uretici $E 200 300; URETICI=$!
  sleep 100
  echo "[$(simdi)] kill -9 satis_akis.py (çökme benzetimi)"
  docker compose exec -T spark pkill -9 -f "is/satis_akis.py" || true
  sleep 30
  onceki=$(grep -c 'Satış akışı başladı' kanit/satis_akis_calisma.log)
  echo "[$(simdi)] satis_akis.py aynı checkpoint ile yeniden başlatılıyor"
  akis_baslat $((onceki + 1))
  echo "[$(simdi)] akış yeniden başladı"
  wait $URETICI; sleep 40; BIT=$(sonra 0)
  olc $E "$BAS" "$BIT" "200 olay/s; 100. s'de akis kill -9, 30 s kapali, ayni checkpoint ile yeniden baslatma"
  ;;
tepe)
  for hiz in 400 800; do
    E=E5-tepe-$hiz; BAS=$(simdi)
    uretici $E $hiz 180; wait $!; sleep 30; BIT=$(sonra 0)
    olc $E "$BAS" "$BIT" "$hiz olay/s, 3 dk (kart tepesi 400; 800 = 2x tepe)"
  done
  ;;
kafka-kesinti)
  E=E6-kafka-kesinti; BAS=$(simdi)
  uretici $E 200 240; URETICI=$!
  sleep 60
  echo "[$(simdi)] docker compose stop kafka"
  docker compose stop kafka
  sleep 60
  echo "[$(simdi)] docker compose start kafka"
  docker compose start kafka
  wait $URETICI; sleep 60; BIT=$(sonra 0)
  echo "--- üretici çıktısı (son satırlar) ---"; tail -15 "kanit/uretici_$E.txt"
  echo "--- akış işi günlüğünde kesinti sırasındaki uyarı/hatalar ---"
  grep -E "WARN|ERROR|Exception" kanit/satis_akis_calisma.log | grep -vE "^\s+at |adaptive" | tail -15
  docker compose ps kafka
  olc $E "$BAS" "$BIT" "200 olay/s; 60. s'de Kafka 60 s durduruldu"
  ;;
*) echo "kullanım: $0 yeniden-baslatma|tepe|kafka-kesinti"; exit 1 ;;
esac
