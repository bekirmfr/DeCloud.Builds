#!/bin/bash
#
# Takes the newest fixes into the image: sets the Linux and Alpine versions in
# build.sh and lists the packages a build gets today in packages.txt. A package
# fix changes nothing but that list, since a build always takes the newest.
#
# Changes the two files only when there is something new. Stays on the same Linux
# and Alpine series: moving to the next one is a decision, not a fix.
#
# Needs root, as build.sh does.   Usage: sudo ./update.sh
#
set -euo pipefail

cd "$(dirname "$0")"
setting() { sed -n "s/^$1=//p" build.sh; }
set_to() { sed -i "s/^$1=.*/$1=$2/" build.sh; }
newer() { [ "$1" != "$2" ] && [ "$(printf '%s\n' "$1" "$2" | sort -V | tail -1)" = "$2" ]; }

series=$(setting KERNEL_VERSION)
series=${series%.*}
# "<commit>	refs/tags/v6.18.71^{}": the commit a signed tag stands for.
read -r commit tag < <(git ls-remote https://github.com/gregkh/linux "refs/tags/v$series.*" |
	grep -E 'refs/tags/v[0-9.]+\^\{\}$' | sort -t/ -k3 -V | tail -1)
version=${tag#refs/tags/v}
version=${version%'^{}'}
if newer "$(setting KERNEL_VERSION)" "$version"; then
	set_to KERNEL_VERSION "$version"
	set_to KERNEL_COMMIT "$commit"
fi

series=$(setting ALPINE_VERSION)
series=${series%.*}
release=$(curl -sSf "https://dl-cdn.alpinelinux.org/alpine/v$series/releases/x86_64/latest-releases.yaml" |
	sed -n '/^  flavor: alpine-minirootfs$/,/^-$/p')
version=$(sed -n 's/^  file: alpine-minirootfs-\(.*\)-x86_64.tar.gz$/\1/p' <<<"$release")
sha256=$(sed -n 's/^  sha256: \([0-9a-f]\{64\}\)$/\1/p' <<<"$release")
if [ -z "$version" ] || [ -z "$sha256" ]; then
	echo "ERROR: no Alpine release found for v$series" >&2
	exit 1
fi
if newer "$(setting ALPINE_VERSION)" "$version"; then
	set_to ALPINE_VERSION "$version"
	set_to ALPINE_SHA256 "$sha256"
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
WORK=$work/work PACKAGES_ONLY=1 ./build.sh "$work/out" >/dev/null
cat "$work/out/system-vm-amd64.packages.txt" >packages.txt
