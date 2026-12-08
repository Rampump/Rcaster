#!/usr/bin/env bash
set -euo pipefail

new_binary="${1:-/opt/rcaster/rcaster.next-i18n-20261128}"
nginx_config="${2:-/tmp/rcaster-soak-nginx.conf}"
rcaster_config=/etc/rcaster/caster.json
old_binary=/opt/rcaster/rcaster.rollback-before-i18n-map-20261128
old_config=/etc/rcaster/caster.json.before-i18n-map-20261128
site_config=/etc/nginx/sites-available/rcaster
default_site=/etc/nginx/sites-enabled/default
phase=prepare

rollback() {
    trap - ERR
    echo "deployment failed during ${phase}; rolling back" >&2
    systemctl stop nginx >/dev/null 2>&1 || true
    rm -f /etc/nginx/sites-enabled/rcaster
    ln -sfn /etc/nginx/sites-available/default "$default_site"
    if [[ -f "$old_config" ]]; then
        install -o root -g root -m 0644 "$old_config" "$rcaster_config"
    fi
    if [[ -f "$old_binary" ]]; then
        install -o root -g root -m 0755 "$old_binary" /opt/rcaster/rcaster
    fi
    systemctl restart rcaster >/dev/null 2>&1 || true
    systemctl start nginx >/dev/null 2>&1 || true
    exit 1
}
trap rollback ERR

[[ "$(id -u)" == "0" ]]
[[ -x "$new_binary" ]]
[[ -f "$nginx_config" ]]
[[ -f "$rcaster_config" ]]

phase=backup
if [[ ! -f "$old_binary" ]]; then
    cp -p /opt/rcaster/rcaster "$old_binary"
fi
if [[ ! -f "$old_config" ]]; then
    cp -p "$rcaster_config" "$old_config"
fi

phase=config
python3 - "$rcaster_config" <<'PY'
import json
import os
import sys

path = sys.argv[1]
with open(path, encoding="utf-8") as handle:
    config = json.load(handle)
config["public_plain_bind"] = "127.0.0.1:18443"
http_proxy = config.setdefault("http_proxy", {})
trusted = set(http_proxy.get("trusted_cidrs", []))
trusted.update({"127.0.0.1/32", "::1/128"})
http_proxy["trusted_cidrs"] = sorted(trusted)
temporary = path + ".tmp"
with open(temporary, "w", encoding="utf-8") as handle:
    json.dump(config, handle, indent=2, ensure_ascii=False)
    handle.write("\n")
os.chmod(temporary, 0o644)
os.replace(temporary, path)
PY

phase=nginx
install -o root -g root -m 0644 "$nginx_config" "$site_config"
ln -sfn "$site_config" /etc/nginx/sites-enabled/rcaster
rm -f "$default_site"
nginx -t

phase=service
systemctl stop rcaster
install -o root -g root -m 0755 "$new_binary" /opt/rcaster/rcaster
systemctl start rcaster
for _ in $(seq 1 40); do
    if curl -fsS http://127.0.0.1:9100/health/ready >/dev/null; then
        break
    fi
    sleep 0.5
done
curl -fsS http://127.0.0.1:9100/health/ready >/dev/null

phase=verify
systemctl restart nginx
systemctl is-active --quiet rcaster
systemctl is-active --quiet nginx
curl -fsS http://127.0.0.1:8443/ >/dev/null
curl -fsS http://127.0.0.1:8443/admin/ >/dev/null
curl -fsS http://127.0.0.1:8443/api/v1/public/map/config | grep -q '"id":"amap"'
ss -ltn | grep -q ':2102 '
ss -ltn | grep -q '127.0.0.1:18443 '
ss -ltn | grep -q ':8443 '

trap - ERR
echo "deployment complete"
systemctl is-active rcaster nginx
sha256sum /opt/rcaster/rcaster
