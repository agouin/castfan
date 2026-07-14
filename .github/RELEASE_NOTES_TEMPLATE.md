## Install

Two tarballs per architecture; every asset is checksummed in `SHA256SUMS`.

### Daemon (headless — servers, NAS, the machine wired to your speakers)

Runtime deps: `libssl3` + `libasound2` (present on any current distro).

```bash
arch=$(uname -m)
curl -fsSLo /tmp/castfan-daemon.tar.gz \
    https://github.com/agouin/castfan/releases/download/${TAG}/castfan-daemon-${TAG}-${arch}-unknown-linux-gnu.tar.gz
tar -xzf /tmp/castfan-daemon.tar.gz -C /tmp
sudo install -m0755 /tmp/castfan-daemon-${TAG}-${arch}-unknown-linux-gnu/castfan-daemon /usr/local/bin/castfan-daemon
```

The tarball also carries `config.example.toml` and `systemd/castfan.service`
(install steps in the unit file's header comment).

### Desktop app (GTK4)

Needs GTK ≥ 4.20 / libadwaita ≥ 1.8 at runtime (GNOME 49-era distros:
Fedora 43+, Ubuntu 25.10+, …).

```bash
arch=$(uname -m)
curl -fsSLo /tmp/castfan-gtk.tar.gz \
    https://github.com/agouin/castfan/releases/download/${TAG}/castfan-gtk-${TAG}-${arch}-unknown-linux-gnu.tar.gz
tar -xzf /tmp/castfan-gtk.tar.gz -C /tmp
cd /tmp/castfan-gtk-${TAG}-${arch}-unknown-linux-gnu
sudo install -m0755 castfan-gtk /usr/local/bin/castfan-gtk
install -Dm644 io.gouin.castfan.desktop ~/.local/share/applications/io.gouin.castfan.desktop
install -Dm644 io.gouin.castfan.svg ~/.local/share/icons/hicolor/scalable/apps/io.gouin.castfan.svg
```

### Verify checksums

```bash
curl -fsSLO https://github.com/agouin/castfan/releases/download/${TAG}/SHA256SUMS
sha256sum --ignore-missing -c SHA256SUMS
```

---
