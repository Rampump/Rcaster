#!/bin/sh
set -eu

node_ip=${1:?usage: rcaster-coordinator-start.sh PUBLIC_IP}
identity_dir=/var/lib/rcaster/pki/node/CURRENT
trust_bundle=/var/lib/rcaster/pki/trust/trust-bundle.pem
service_token_file=/var/lib/rcaster/pki/service-token

exec /opt/rcaster/rcaster coordinator \
  --etcd-endpoint "https://${node_ip}:2379" \
  --etcd-ca "$trust_bundle" \
  --etcd-certificate "$identity_dir/node.crt" \
  --etcd-private-key "$identity_dir/node.key" \
  --etcd-domain "$node_ip" \
  --cluster-id production \
  --bind 0.0.0.0:5757 \
  --tls-certificate "$identity_dir/node.crt" \
  --tls-private-key "$identity_dir/node.key" \
  --client-ca "$trust_bundle" \
  --service-token "$(tr -d '\r\n' < "$service_token_file")"
