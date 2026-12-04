# Third-party licenses and source distribution

This independent distribution is derived from [cedar2025/Xboard-Node](https://github.com/cedar2025/Xboard-Node). The upstream project identifies its own source as MPL-2.0. The root [LICENSE](LICENSE) contains that license. Original copyrights and component-specific licenses are preserved.

Go dependencies are fetched as separate modules rather than vendored in this repository. The exact requirements and replacements are recorded in [`go.mod`](go.mod) and [`go.sum`](go.sum). In particular:

| Module used by the build | License identified in the module | Source |
| --- | --- | --- |
| `github.com/sagernet/sing-box`, replaced by `github.com/cedar2025/sing-box` | GPL-3.0-or-later; inspect the fork's additional name and affiliation notice | [fork license](https://github.com/cedar2025/sing-box/blob/2e665cb7e295/LICENSE) |
| `github.com/xtls/xray-core`, replaced by `github.com/cedar2025/Xray-core` | MPL-2.0, with some separately marked files | [fork](https://github.com/cedar2025/Xray-core/tree/f47935539965) |
| `github.com/sagernet/sing` and related sing modules | GPL-family licenses; inspect each resolved module | [modules](https://github.com/SagerNet) |
| `github.com/anytls/sing-anytls` | GPL-3.0-or-later | [source](https://github.com/anytls/sing-anytls) |
| `github.com/enfein/mieru/v3` | GPL-3.0 | [source](https://github.com/enfein/mieru) |
| `github.com/juju/ratelimit` | LGPL-3.0-or-later with a static-linking exception | [source](https://github.com/juju/ratelimit) |

## Linux release assets and source

Each [public release](https://github.com/LzamQ77/Xboard-Node-Releases/releases) provides Linux amd64 and arm64 versions of Xboard Node and xbctl, with a matching `corresponding-source.tar.gz` and `SHA256SUMS`. The Node executable contains components distributed under the GNU GPL. Recipients may copy, modify, rebuild and redistribute the covered work under the applicable licenses, including the GPL terms for the combined Node program. These programs are provided without warranty as detailed in the license texts.

The source archive includes the project under `project/`, the exact offline Go module inputs and complete linked module source ZIPs under `release/go-proxy/`. `release/MODULES.json` maps linked dependencies and replacements to their exact versions, Go checksums, ZIP hashes and notices. Read the original component copyrights, licenses and notices in `release/licenses/`, and the complete GNU GPL version 3 in `release/COPYING-GPL-3.0`. Go's standard library source, license and patent grant are under `go/`.

## Reproduce or modify a release

Use Python 3.9 or newer, Git and Go 1.26.10. From a clean checkout of the public release commit, the maintainer builds all assets outside the repository with:

```sh
python3 scripts/build-public-release.py ../release-assets --tag v1.14.0-lzamq.1
```

To reproduce the four binaries without fetching modules, download the source archive and checksum manifest for the same tag, verify the archive SHA-256 against the manifest, and extract it into an empty directory. From that directory, run:

```sh
python3 project/scripts/build-public-release.py --rebuild ../reproduced-binaries
```

The script checks the public commit and its tree, uses the supplied read-only file proxy with a new module cache, and compares all four resulting binary hashes with the originals. Keep Go at the recorded version. The publisher uses the commit timestamp as the build time and enables QUIC, uTLS, WireGuard, ACME and the Clash API. For your own modifications, edit the extracted project sources and build from the extracted `project/` directory with the standard Go compiler. Set `GOPROXY` to a file URL for the extracted `release/go-proxy/`, and set `GOSUMDB=off GOWORK=off GOTOOLCHAIN=local` to keep dependency resolution offline. For example, compile the Node with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=readonly -trimpath -tags "with_quic with_utls with_wireguard with_acme with_clash_api" ./cmd/xboard-node`.
