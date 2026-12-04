# Xboard Node (community fork)

This community release is based on [cedar2025/Xboard-Node](https://github.com/cedar2025/Xboard-Node). The Go module retains its upstream import path. Xboard Node connects to Xboard in machine or node mode, with embedded sing-box and Xray kernels.

## Ubuntu 新机器安装

需要可正常使用 systemd 的 Linux amd64（x86_64）或 arm64 服务器。最小化 Ubuntu 若尚无 curl，可先运行 `sudo apt-get update && sudo apt-get install -y curl ca-certificates`。在管理面板新建机器，记下面板的 HTTPS 地址、机器 ID 和机器 Token。将最后一行里的示例地址和 ID 换成自己的，在目标机器的 SSH 终端执行：

```bash
node_setup_dir=$(mktemp -d) &&
curl --proto '=https' --proto-redir '=https' -fL 'https://github.com/LzamQ77/Xboard-Node-Releases/releases/download/v1.14.0-lzamq.1/install.sh' -o "$node_setup_dir/install.sh" &&
printf '%s  %s\n' 'dbf7ff03a0c0087ccef9db3c31037d6ba0a817933b3a87a68ca5c88a96acbb5b' "$node_setup_dir/install.sh" | sha256sum --check --status &&
sudo bash "$node_setup_dir/install.sh" --panel 'https://panel.example.com' --machine-id 1
```

按提示输入机器 Token，终端会隐藏输入。脚本自动选择架构，补齐下载所需的系统工具，下载同一版本的 `xboard-node` 和 `xbctl`，核对 SHA-256 后再安装。安装完成后运行 `sudo xbctl status`，并在管理面板检查这台机器的心跳和关联节点。单节点模式使用 `--node-id` 和对应的节点凭据。离线安装仍可显式传入 `--binary` 与 `--xbctl-binary` 指定两个已核验的本地文件。

已有部署会受到首次安装检查的保护。使用**本发布版本的安装器**在目标机器上显式运行 `sudo bash "$node_setup_dir/install.sh" upgrade` 可升级已安装的服务，保留机器配置、凭据、systemd unit 和 drop-ins。新版本提供的 `xbctl upgrade --version TAG` 可选定具体公开版本。

## Build and test from source

Install Go 1.26 or newer, then run:

```bash
git clone https://github.com/LzamQ77/Xboard-Node-Releases.git
cd Xboard-Node-Releases
go test -mod=readonly ./...
go test -mod=readonly -tags='with_quic with_utls with_wireguard with_acme with_clash_api' ./...
go build -mod=readonly -tags='with_quic with_utls with_wireguard with_acme with_clash_api' -o xboard-node ./cmd/xboard-node
go build -mod=readonly -o xbctl ./cmd/xbctl
```

The [release](https://github.com/LzamQ77/Xboard-Node-Releases/releases/tag/v1.14.0-lzamq.1) provides the two Linux executables for each architecture, their SHA-256 checksums, the installer and `corresponding-source.tar.gz` with source, dependency notices and build instructions.

See [`config.yml.example`](config.yml.example) for configuration fields. It is a commented template: copy it to `config.yml`, uncomment and fill in the values needed for your deployment, and keep credentials out of Git. The following documents describe optional features:

- [Custom routes](docs-custom-routes.md)
- [Custom outbounds](docs-custom-outbounds.md)
- [DNS providers for ACME](docs-dns-providers.md)

The Node process allows up to 150 seconds for a graceful shutdown. The installer sets a 180-second systemd stop timeout. For a container deployment, allow at least 180 seconds for Docker or Compose to stop the service.

## Machine status extension

In machine mode, the existing `POST /api/v2/server/machine/status` request still
contains CPU, memory, swap, disk, and network load. It now also sends:

```json
{
  "agent": {"version": "v1.2.3", "build_time": "2026-10-28", "instance_id": "panel-machine-12-abcd12"},
  "nodes": [{"id": 7, "state": "running", "kernel": "singbox"}]
}
```

`agent` describes the running binary; `instance_id` is a display label derived
from configuration and is not a unique host or process identity. `nodes` is the
complete set last discovered for this machine. An empty array confirms that no
nodes are assigned. Each node's `state` is the **orchestrator service** state:
`starting` during initial setup or retry, `running` after setup enters its event
loop, and `failed` after an unexpected exit. A failed node keeps a short,
sanitized `last_error` category until a retry reaches `running`; removed nodes
disappear from the list. `kernel` names the selected kernel type (`singbox` or
`xray`). Kernel runtime health is reported separately through the node's
existing `metrics.kernel_status` value, so a running service can have an idle
or stopped kernel.

The extension is optional for compatibility: older panels ignore the extra
fields, and older node binaries omit them. If more than 1,024 nodes are
discovered, this binary omits `nodes` rather than reporting an incomplete set;
machine resource load and `agent` continue to be sent.

Machine mode refreshes the panel's WebSocket setting during node discovery. A
changed URL is activated only after the new endpoint authenticates. A failed
replacement keeps the existing connection, while disabling WebSocket returns
nodes to REST polling. With a panel that reports `websocket.configured`, a
temporary worker heartbeat loss also keeps the existing connection. Older
panels without that field retain their original `enabled=false` behavior.

## License and attribution

The upstream README identifies the project source as **Mozilla Public License 2.0**. This distribution credits the original project and provides the full license text in [`LICENSE`](LICENSE). Dependencies have their own licenses; see [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) and the exact module versions in [`go.mod`](go.mod).

The release binaries include components under other licenses, including sing-box. The source distribution accompanying each binary release contains the corresponding sources and third-party notices.
