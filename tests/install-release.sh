#!/usr/bin/env bash
# Exercise the public installer against a release mirror and systemd test doubles.
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
docker run --rm -i --network none --cap-drop ALL --security-opt no-new-privileges \
    --mount "type=bind,src=$here/install.sh,dst=/installer,readonly" \
    python:3.11-slim /bin/bash -se <<'TEST'
set -euo pipefail
arch=$(dpkg --print-architecture)
tag=v1.14.0-lzamq.1
base=https://github.com/LzamQ77/Xboard-Node-Releases/releases
mkdir -p /mock/bin /mock/assets /run/systemd/system /etc/systemd/system
export PATH=/mock/bin:$PATH
cat > /mock/bin/systemctl <<'MOCK'
#!/bin/bash
case "$1" in
    show)
        case "$2" in
            --property=LoadState)
                if [[ -e /etc/systemd/system/xboard-node.service ]]; then echo loaded; else echo not-found; exit 4; fi ;;
            --property=Result) echo success ;;
        esac ;;
    stop) [[ ! -e /mock/fail-stop ]] ;;
    restart|start) [[ ! -e /mock/fail-start ]] ;;
    is-active) [[ -f /etc/systemd/system/xboard-node.service ]] ;;
esac
MOCK
cat > /mock/bin/curl <<'MOCK'
#!/bin/bash
set -eu
url=${!#}
printf '%s\n' "$url" >> /mock/requests
if [[ "$url" == http://127.0.0.1:* ]]; then exit 0; fi
if [[ "$url" == */latest ]]; then printf '%s/tag/%s' "${url%/latest}" v2.0-test; exit 0; fi
while [[ $# -gt 0 ]]; do
    if [[ "$1" == --output ]]; then out=$2; break; fi
    shift
done
cp "/mock/assets/${url##*/}" "$out"
MOCK
cat > /mock/assets/xboard-node-linux-"$arch" <<'MOCK'
#!/bin/bash
echo xboard-node-v1
touch /mock/executed-node
MOCK
cat > /mock/assets/xbctl-linux-"$arch" <<'MOCK'
#!/bin/bash
set -eu
case "$1 ${2-}" in
    "version ") echo xbctl-v1 ;;
    "config health-port") echo 0 ;;
    "config init")
        shift 2
        while [[ $# -gt 0 ]]; do
            case "$1" in
                --credentials-out) envfile=$2 ;; --output) config=$2 ;;
                --meta) meta=$2 ;; --token) [[ "$2" == xboard_install_placeholder ]] || exit 2 ;;
            esac
            shift 2
        done
        echo 'INSTANCE_DEMO_MACHINE_TOKEN=xboard_install_placeholder' > "$envfile"
        echo 'health_port: 0' > "$config"
        echo '{}' > "$meta"
        echo ENV_KEY=INSTANCE_DEMO_MACHINE_TOKEN ;;
esac
MOCK
chmod +x /mock/bin/*
manifest() { (cd /mock/assets && sha256sum *-linux-"$arch" > SHA256SUMS); }
run_install() { bash /installer --panel https://panel.example.test --machine-id 3 --token 'fixture-s3cret' --health-port 0; }
must_fail() { if "$@" >/mock/failure.log 2>&1; then echo "Unexpected success: $1" >&2; exit 1; fi; }
empty_machine() { [[ ! -e /etc/xboard-node && ! -e /usr/local/bin/xboard-node && ! -e /etc/systemd/system/xboard-node.service ]]; }
manifest
echo '#corrupt' >> /mock/assets/xbctl-linux-"$arch"
must_fail run_install
grep -q 'SHA-256 mismatch' /mock/failure.log
[[ ! -e /mock/executed-node ]]
empty_machine
manifest
cat /mock/assets/SHA256SUMS >> /mock/duplicate
cat /mock/duplicate >> /mock/assets/SHA256SUMS
must_fail run_install
grep -q 'duplicate or invalid SHA-256' /mock/failure.log
empty_machine
manifest
touch /mock/fail-start
must_fail run_install
empty_machine
rm /mock/fail-start
# A public install must ignore a same-named executable in the caller's directory.
cd /tmp
echo 'exit 69' > xboard-node
chmod 755 xboard-node
# Without a command-line credential the interactive path uses the terminal.
printf '%s\n' fixture-s3cret | script -qec 'bash /installer --panel https://panel.example.test --machine-id 3 --health-port 0' /dev/null >/mock/tty.log
grep -q 'Panel token:' /mock/tty.log
grep -Fxq 'INSTANCE_DEMO_MACHINE_TOKEN=fixture-s3cret' /etc/xboard-node/credentials.env
[[ $(stat -c '%a' /etc/xboard-node/credentials.env) == 600 ]]
grep -Fxq "$base/download/$tag/xboard-node-linux-$arch" /mock/requests
state() { sha256sum /etc/xboard-node/{config.yml,credentials.env,install-meta.json} /etc/systemd/system/xboard-node.service; }
state > /mock/pre
cp /usr/local/bin/xboard-node /mock/old
: > /mock/requests
must_fail run_install
[[ ! -s /mock/requests ]]
echo '#next-release' >> /mock/assets/xboard-node-linux-"$arch"
manifest
touch /mock/fail-stop
must_fail bash /installer upgrade
cmp -s /usr/local/bin/xboard-node /mock/old
rm /mock/fail-stop
touch /mock/fail-start
must_fail bash /installer upgrade
cmp -s /usr/local/bin/xboard-node /mock/old
rm /mock/fail-start
: > /mock/requests
bash /installer upgrade --version latest
grep -Fxq "$base/latest" /mock/requests
[[ $(grep -c "^$base/download/v2.0-test/" /mock/requests) -eq 3 ]]
cmp -s /usr/local/bin/xboard-node /mock/assets/xboard-node-linux-"$arch"
state | cmp -s /mock/pre -
echo "Release installer regression scenarios passed on $arch"
TEST
