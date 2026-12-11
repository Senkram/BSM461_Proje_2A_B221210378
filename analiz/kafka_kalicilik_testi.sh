#!/usr/bin/env bash
# Kafka verisi container yeniden oluşturulunca kalıyor mu? (Z11 / projeksiyon yeniden kurma varsayımı)
# 1000 mesaj yazar, Kafka container'ını yeniden oluşturur (volume'lar silinmez), konuyu yeniden sayar.
# Kullanım: bash analiz/kafka_kalicilik_testi.sh 2>&1 | tee kanit/kafka-kalicilik-<etiket>.txt
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
KONU=kalicilik_testi
N=1000
KB=/opt/kafka/bin
kexec() { docker compose exec -T kafka "$@" 2>&1 | grep -v '^Picked up JAVA_TOOL_OPTIONS'; }

echo "### Tarih (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "### Kafka ortamı: KAFKA_LOG_DIRS=$(docker compose exec -T kafka sh -c 'echo ${KAFKA_LOG_DIRS:-<tanımsız>}')"
echo "### Etkin log.dirs (server.properties; satır yoksa Kafka varsayılanı /tmp/kafka-logs):"
kexec sh -c "grep -E '^log\.dirs?=' /opt/kafka/config/server.properties || echo '(log.dirs satırı yok)'"
echo "### Kafka'nın gerçekte yazdığı klasör (meta.properties konumu):"
kexec sh -c "find / -name meta.properties -not -path '/proc/*' 2>/dev/null"
echo "### Volume (/var/lib/kafka/data) içeriği:"
kexec sh -c 'ls -A /var/lib/kafka/data | head -5; echo "(dosya sayısı: $(ls -A /var/lib/kafka/data | wc -l))"'

echo "### 1) Konu oluştur, $N mesaj yaz"
kexec $KB/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $KONU >/dev/null 2>&1
sleep 2
kexec $KB/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $KONU --partitions 3 --replication-factor 1
docker compose exec -T kafka sh -c "seq 1 $N | $KB/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $KONU" 2>&1 | grep -v '^Picked up'
echo "Yeniden oluşturmadan ÖNCE uç offset'ler (bölüm:offset):"
kexec $KB/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $KONU
ONCE=$(kexec $KB/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $KONU | awk -F: '{s+=$3} END{print s+0}')
echo "TOPLAM_ONCE=$ONCE"

echo "### 2) Kafka container'ını yeniden oluştur (docker compose up -d --force-recreate kafka; volume silinmez)"
docker compose up -d --force-recreate --wait kafka 2>&1 | tail -2

echo "### 3) Yeniden oluşturduktan SONRA"
echo "Konu listesi:"
kexec $KB/kafka-topics.sh --bootstrap-server localhost:9092 --list
SONRA=$(kexec $KB/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $KONU | grep -E '^[^:]+:[0-9]+:[0-9]+$' | awk -F: '{s+=$3} END{print s+0}')
kexec $KB/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $KONU
echo "TOPLAM_SONRA=$SONRA"
if [ "$ONCE" -gt 0 ] && [ "$SONRA" -eq "$ONCE" ]; then
  echo "SONUÇ: KALICI — $ONCE mesajın tamamı container yeniden oluşturulduktan sonra duruyor."
else
  echo "SONUÇ: KAYIP — önce $ONCE mesaj vardı, sonra $SONRA."
fi
