#!/bin/bash
#
# Builds the system VMs' disk image: our own small Linux core, a few Alpine
# packages, and the files in rootfs/. The VM's program is not in the image; the
# VM fetches it at start (rootfs/usr/lib/decloud/run-program).
#
# Needs root (it mounts the disk) and, on Ubuntu:
#   build-essential flex bison bc libelf-dev fdisk extlinux qemu-utils
#
# Usage:   sudo ./build.sh [output dir]      (default: ./dist)
# Output:  system-vm-amd64.qcow2, system-vm-amd64.packages.txt
#
set -euo pipefail

# To take a security fix, change these and release a new image.
# Linux 6.18 is a long-term version, maintained until December 2028.
KERNEL_VERSION=6.18.70
KERNEL_COMMIT=faea3d7bf80f735e5d82e7aff9702cf9001fdb07
ALPINE_VERSION=3.25.1
ALPINE_SHA256=b1382140c8e6c1b83d2aa7a1e2f1ea96d049110e9e75f79ea64af63ec0fa5a53

# bash and curl: the node agent's health checks run them inside the VM.
PACKAGES="alpine-baselayout busybox bash curl ca-certificates-bundle qemu-guest-agent"

# The size the disk appears to have. Empty space takes no room in the image.
# It must not be larger than the smallest system VM disk (DHT: 2 GB).
DISK_MB=2048

HERE=$(cd "$(dirname "$0")" && pwd)
OUT=$(mkdir -p "${1:-$HERE/dist}" && cd "${1:-$HERE/dist}" && pwd)
WORK=${WORK:-$HERE/work}
ALPINE=https://dl-cdn.alpinelinux.org/alpine/v${ALPINE_VERSION%.*}
mkdir -p "$WORK"

log() { echo "== $*"; }

build_kernel() {
	local src=$WORK/linux-$KERNEL_VERSION
	if [ ! -d "$src/.git" ]; then
		log "Fetching Linux $KERNEL_VERSION"
		git init -q "$src"
	fi
	# The commit ID covers the whole source, so a wrong download is refused.
	git -C "$src" cat-file -e "$KERNEL_COMMIT" 2>/dev/null ||
		git -C "$src" fetch -q --depth 1 https://github.com/gregkh/linux "$KERNEL_COMMIT"
	git -C "$src" checkout -q --detach "$KERNEL_COMMIT"

	log "Building Linux $KERNEL_VERSION"
	make -s -C "$src" tinyconfig
	(cd "$src" && scripts/kconfig/merge_config.sh -m .config "$HERE/kernel.config" >/dev/null)
	make -s -C "$src" olddefconfig
	local missing
	missing=$(grep '^CONFIG' "$HERE/kernel.config" | grep -vxFf "$src/.config" || true)
	if [ -n "$missing" ]; then
		echo "ERROR: the kernel did not accept:" >&2
		echo "$missing" >&2
		exit 1
	fi
	KBUILD_BUILD_USER=decloud KBUILD_BUILD_HOST=builds \
	KBUILD_BUILD_TIMESTAMP=$(git -C "$src" log -1 --format=%cI) \
		make -s -C "$src" -j"$(nproc)" bzImage
	cp "$src/arch/x86/boot/bzImage" "$WORK/vmlinuz"
}

build_rootfs() {
	log "Installing Alpine $ALPINE_VERSION packages"
	local tools=$WORK/alpine root=$WORK/root tarball=$WORK/alpine-$ALPINE_VERSION.tar.gz
	[ -f "$tarball" ] || curl -sSfL -o "$tarball" \
		"$ALPINE/releases/x86_64/alpine-minirootfs-$ALPINE_VERSION-x86_64.tar.gz"
	echo "$ALPINE_SHA256  $tarball" | sha256sum -c --quiet -
	rm -rf "$tools" "$root"
	mkdir -p "$tools" "$root/etc/apk"
	tar -xzf "$tarball" -C "$tools"

	# Alpine's own package tool checks every package against Alpine's keys.
	cp /etc/resolv.conf "$tools/etc/"
	cp -r "$tools/etc/apk/keys" "$root/etc/apk/"
	printf '%s\n' "$ALPINE/main" "$ALPINE/community" >"$root/etc/apk/repositories"
	# On a network that inspects HTTPS, SSL_CERT_FILE names its certificates.
	[ -z "${SSL_CERT_FILE:-}" ] || cp "$SSL_CERT_FILE" "$tools/etc/ssl/certs/ca-certificates.crt"
	mkdir -p "$tools/target"
	# apk runs install scripts in a mount namespace of its own, which only works
	# when its root folder is a mount.
	mount --bind "$tools" "$tools"
	mount --bind "$root" "$tools/target"
	local ok=0
	# shellcheck disable=SC2086
	SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt chroot "$tools" /sbin/apk --root /target --initdb --no-cache -q add $PACKAGES || ok=$?
	chroot "$tools" /sbin/apk --root /target --no-network info -v | sort >"$OUT/system-vm-amd64.packages.txt" || ok=$?
	umount "$tools/target" "$tools"
	[ "$ok" = 0 ]
	echo "linux-$KERNEL_VERSION" >>"$OUT/system-vm-amd64.packages.txt"

	cp -r "$HERE/rootfs/." "$root/"
	chown -R 0:0 "$root/etc/inittab" "$root/usr/lib/decloud"
	chmod 0755 "$root"/usr/lib/decloud/*
	# Nobody logs in: no password works and no login prompt is started.
	sed -i 's/^root:[^:]*:/root:!:/' "$root/etc/shadow"
}

build_disk() {
	log "Making the disk"
	local raw=$WORK/disk.raw mnt=$WORK/mnt start=2048 loop
	rm -f "$raw"
	truncate -s "${DISK_MB}M" "$raw"
	# One bootable Linux partition, started by the PC BIOS through extlinux.
	echo "start=$start, type=83, bootable" | sfdisk -q "$raw"
	dd if=/usr/lib/EXTLINUX/mbr.bin of="$raw" bs=440 count=1 conv=notrunc status=none

	mkdir -p "$mnt" "$WORK/root/boot"
	cp "$WORK/vmlinuz" "$WORK/root/boot/"
	# errors=panic and panic=10: a VM with a broken disk restarts and then fails
	# its health check, instead of limping on.
	cat >"$WORK/root/boot/extlinux.conf" <<-CONF
		DEFAULT linux
		PROMPT 0
		LABEL linux
		KERNEL /boot/vmlinuz
		APPEND root=/dev/vda1 rootfstype=ext4 ro console=ttyS0 quiet panic=10 init=/sbin/init
	CONF
	loop=$(losetup -f --show -o $((start * 512)) "$raw")
	# extlinux cannot start from a disk with the 64bit feature.
	mke2fs -q -t ext4 -O ^64bit,^metadata_csum -e panic -m 1 -d "$WORK/root" "$loop"
	mount "$loop" "$mnt"
	extlinux --install "$mnt/boot" 2>/dev/null
	umount "$mnt"
	losetup -d "$loop"

	qemu-img convert -c -O qcow2 "$raw" "$OUT/system-vm-amd64.qcow2"
	rm -f "$raw"
}

build_kernel
build_rootfs
build_disk
ls -l "$OUT"
