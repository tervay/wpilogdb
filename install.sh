#!/bin/sh
set -eu

case "$(uname -s)-$(uname -m)" in
Linux-x86_64) target=linux-x86_64 ;;
Linux-aarch64 | Linux-arm64) target=linux-arm64 ;;
Darwin-arm64) target=macos-arm64 ;;
Darwin-x86_64) target=macos-x86_64 ;;
*)
	echo "error: no release binary for $(uname -s) $(uname -m)" >&2
	exit 1
	;;
esac

dir="$HOME/.local/bin"
mkdir -p "$dir"
curl -fsSL "https://github.com/tervay/wpilogdb/releases/latest/download/wpilogdb-$target" -o "$dir/wpilogdb.part"
chmod 755 "$dir/wpilogdb.part"
mv "$dir/wpilogdb.part" "$dir/wpilogdb"
echo "installed wpilogdb to $dir/wpilogdb"

case ":$PATH:" in
*":$dir:"*) exit 0 ;;
esac
case "${SHELL##*/}" in
zsh) rc="$HOME/.zshrc" ;;
bash) rc="$HOME/.bashrc" ;;
*)
	echo "add $dir to your PATH to run wpilogdb"
	exit 0
	;;
esac
grep -qs '\.local/bin' "$rc" || echo 'export PATH="$HOME/.local/bin:$PATH"' >>"$rc"
echo "$rc adds $dir to your PATH; open a new terminal to use wpilogdb"
