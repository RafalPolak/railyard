#!/bin/sh
# Keep one SSH host key across container re-creation and publish its public half as a
# known_hosts file, so clients can verify the server instead of disabling the check.
set -eu
key=/host-keys/ssh_host_ed25519_key
[ -f "$key" ] || ssh-keygen -q -t ed25519 -N '' -f "$key"
cp "$key" "$key.pub" /etc/ssh/
chmod 600 /etc/ssh/ssh_host_ed25519_key
echo "sftp $(cut -d' ' -f1,2 "$key.pub")" > /known-hosts/known_hosts
# A new volume belongs to root, and then its owner could read but not upload. The ids are those in compose.yaml.
chown 1001:100 /home/infra_manager/outbox
chown 1002:100 /home/partner_c/inbox
chmod 755 /known-hosts
chmod 644 /known-hosts/known_hosts
exec /entrypoint "$@"
