#!/usr/bin/env bash
# One-time setup, run on the client host (Khadas VIM4 #1) from the kit folder.
# It asks for each board's password once: to install an SSH key and a few
# packages, and to allow tcpdump/tc/ip/iw/ethtool without a password prompt.
set -euo pipefail
cd "$(dirname "$0")"
get() { grep -E "^$1=" config.env | head -1 | cut -d= -f2- | sed 's/ \+#.*//; s/^"//; s/"$//'; }
BROKER=$(get BROKER_SSH); BG=$(get BG_SSH); NODE2=$(get NODE2_SSH)
[ -n "$BROKER" ] || { echo "Set BROKER_SSH in config.env first"; exit 1; }

echo "== client host (this board)"
sudo apt-get update -qq
sudo apt-get install -y -qq tcpdump iperf3 iw ethtool chrony python3 >/dev/null
[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519 -q
SUDOERS="$USER ALL=(root) NOPASSWD: /usr/bin/tcpdump, /usr/sbin/tcpdump, /usr/sbin/tc, /sbin/tc, /usr/sbin/ip, /sbin/ip, /usr/bin/ip, /usr/sbin/iw, /sbin/iw, /usr/sbin/ethtool, /sbin/ethtool"
echo "$SUDOERS" | sudo tee /etc/sudoers.d/mqbench >/dev/null && sudo chmod 440 /etc/sudoers.d/mqbench
chmod +x bin/mqbench-* 2>/dev/null || true

setup_remote() {   # $1 = user@host, $2 = packages
  local h=$1 pk=$2 u=${1%@*}
  echo "== $h"
  ssh-copy-id -i ~/.ssh/id_ed25519.pub "$h" >/dev/null 2>&1 || ssh-copy-id -i ~/.ssh/id_ed25519.pub "$h"
  ssh -t "$h" "sudo apt-get update -qq && sudo apt-get install -y -qq $pk >/dev/null && \
    echo '$u ALL=(root) NOPASSWD: /usr/bin/tcpdump, /usr/sbin/tcpdump, /usr/sbin/tc, /sbin/tc, /usr/sbin/ip, /sbin/ip, /usr/bin/ip, /usr/sbin/iw, /sbin/iw, /usr/sbin/ethtool, /sbin/ethtool' | sudo tee /etc/sudoers.d/mqbench >/dev/null && \
    sudo chmod 440 /etc/sudoers.d/mqbench && (groups | grep -q docker || sudo usermod -aG docker $u)"
}
setup_remote "$BROKER" "tcpdump iw ethtool chrony python3"
[ -n "$NODE2" ] && setup_remote "$NODE2" "chrony python3"
[ -n "$BG" ] && setup_remote "$BG" "iperf3 chrony"
echo
echo "Setup done. If a board was just added to the docker group, reboot it once."
echo "Next:  python3 run.py check"
