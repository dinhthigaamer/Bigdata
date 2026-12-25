#!/bin/sh
# Grafana 11 tự đoán kiểu dữ liệu khi bung biến môi trường trong file provisioning, nên chat ID
# Telegram dạng số (ví dụ -1001234567890) bị đọc thành số và Grafana dừng ngay khi khởi động
# ("cannot unmarshal number into ... chatid of type string"). Giá trị viết thẳng trong file thì
# được giữ là chuỗi, nên script này chép provisioning ra thư mục tạm, ghi sẵn chat ID vào file
# contact point, rồi mới chạy Grafana.
set -e
SRC=/etc/grafana/provisioning-src
DST=/tmp/grafana-provisioning
rm -rf "$DST"
cp -r "$SRC" "$DST"
sed -i "s|\${TELEGRAM_CHAT_ID}|${TELEGRAM_CHAT_ID}|g" "$DST/alerting/contactpoints.yaml"
export GF_PATHS_PROVISIONING="$DST"
exec /run.sh "$@"
