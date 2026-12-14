#!/bin/bash
# User data for one host of the real-host benchmark (bench_aws.py up fills
# in the @@...@@ fields; docs/operations/aws-benchmark.md). It makes an EC2
# instance from Debian 13's AMI into what jepsen/tuplesky/docker/up.sh makes
# a container into, so the `jepsen` job's steps run against it unchanged:
# root reachable over SSH with the run's key, the packages the node image
# holds, and every host reaching the others by name (n1..nN, control).
#
# Its first act is to schedule its own end: the instance was launched to
# terminate when it shuts down, and it shuts down MAX_MINUTES after boot
# whatever becomes of the workflow that launched it, so a run that loses
# its runner stops costing at that bound.
set -euxo pipefail
exec > >(tee -a /var/log/tuplesky-bench-init.log) 2>&1

NAME='@@NAME@@'
ROLE='@@ROLE@@'
MAX_MINUTES='@@MAX_MINUTES@@'

shutdown -h "+$MAX_MINUTES" "tuplesky benchmark: the run's time is up"

hostnamectl set-hostname "$NAME" || echo "$NAME" > /etc/hostname

# Every host by name, as the docker network and up.sh's /etc/hosts block
# name the containers.
sed -i '/# tuplesky-bench begin/,/# tuplesky-bench end/d' /etc/hosts
cat >> /etc/hosts <<'HOSTS'
# tuplesky-bench begin
@@HOSTS@@
# tuplesky-bench end
HOSTS

# Root over SSH with the run's key alone, as the node image allows it.
# cloud-init's own root entry (a "log in as admin" command) is written
# before user data runs, so this replaces it.
install -d -m 700 /root/.ssh
cat > /root/.ssh/authorized_keys <<'KEY'
@@PUBKEY@@
KEY
chmod 600 /root/.ssh/authorized_keys
install -d /etc/ssh/sshd_config.d
printf 'PermitRootLogin prohibit-password\nClientAliveInterval 30\n' > /etc/ssh/sshd_config.d/tuplesky-bench.conf
systemctl reload ssh || systemctl reload sshd || true

# The stores' disk: the instance's local NVMe, where it has one, as /opt,
# under which every test keeps its binaries and stores (/opt/tuplesky,
# /opt/etcd). An ordinary ext4 mount, write barriers on, so an fsync
# reaches the device. Without one, /opt stays on the root volume.
for dev in /dev/nvme*n1; do
  [ -b "$dev" ] || continue
  model=$(cat "/sys/block/$(basename "$dev")/device/model" 2>/dev/null || true)
  case $model in
    *"Instance Storage"*)
      if ! findmnt -rn /opt >/dev/null; then
        mkfs.ext4 -F -q -L bench-store "$dev"
        mkdir -p /opt
        mount -o defaults,noatime "$dev" /opt
        echo "LABEL=bench-store /opt ext4 defaults,noatime,nofail 0 2" >> /etc/fstab
      fi
      break ;;
  esac
done
findmnt /opt || df -h /

export DEBIAN_FRONTEND=noninteractive
apt_get() {
  local i
  for i in 1 2 3 4 5; do
    if apt-get -o Acquire::Retries=3 "$@"; then return 0; fi
    sleep $((i * 10))
  done
  return 1
}
# The node image's packages (jepsen/tuplesky/docker/node/Dockerfile), and
# chrony for the clock the frontends hold tokens to (multi-host-test.md,
# step 5).
packages=(openssh-server sudo ca-certificates procps
  apt-transport-https apt-utils build-essential bzip2 curl dirmngr
  faketime iproute2 iptables iputils-ping logrotate man-db
  netcat-openbsd ntpsec-ntpdate psmisc rsyslog tar tcpdump unzip vim wget
  chrony rsync python3)
if [ "$ROLE" = control ]; then
  # The control node runs Jepsen (JDK 21, Leiningen, gnuplot and graphviz
  # for its checkers), the jepsen job's steps (python3-yaml), the etcd
  # baseline's certificates (openssl) and the summaries.
  packages+=(openjdk-21-jdk-headless git python3-yaml gnuplot-nox graphviz openssl jq)
fi
apt_get update -q
apt_get install -y -q --no-install-recommends "${packages[@]}"

# Amazon's time sync service, beside whatever the image named.
install -d /etc/chrony/sources.d
echo 'server 169.254.169.123 prefer iburst minpoll 4 maxpoll 4' > /etc/chrony/sources.d/aws.sources
systemctl restart chrony || true

# The UDP buffer limits the jepsen job raises on its runner, whose kernel
# its containers share: 4 MiB each way where the host has less.
for limit in rmem_max wmem_max; do
  if [ "$(cat /proc/sys/net/core/$limit)" -lt 4194304 ]; then
    sysctl -w "net.core.$limit=4194304"
  fi
done

touch /var/lib/tuplesky-bench-ready
echo "tuplesky-bench: $NAME ($ROLE) ready"
