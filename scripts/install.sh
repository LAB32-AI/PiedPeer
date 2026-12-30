#!/bin/sh
# Installs piedpeer for the current user and starts its setup.
#
#   sh install.sh                    from a folder that holds this script, the built
#                                    files and SHA256SUMS (scripts/build-release.sh
#                                    makes such a folder: dist/)
#   sh install.sh --from DIR         the built files are in DIR
#   PIEDPEER_BASE_URL=https://... sh install.sh
#                                    download them from that address (curl). There is
#                                    no default address: there is no release yet.
#   sh install.sh --uninstall [--purge]
#
# What it does: finds the file for this system, checks its SHA-256 against
# SHA256SUMS (no match, no install), copies it to ~/.local/bin (or
# --prefix DIR, then DIR/bin), and runs "piedpeer setup" at the terminal.
# What it never does: use sudo, write outside the prefix, change a profile
# file, or change a security setting of the system.
set -eu

NAME=piedpeer

say() { printf '%s\n' "$*"; }
die() {
  printf 'install: %s\n' "$*" >&2
  exit 1
}

usage() {
  cat <<EOF
Usage: sh install.sh [--from DIR] [--prefix DIR] [--no-setup]
       sh install.sh --uninstall [--purge] [--prefix DIR]

  --from DIR    take the program from DIR. DIR holds $NAME (macOS),
                $NAME-linux-amd64, $NAME-linux-arm64 and SHA256SUMS.
                Without --from, the folder of this script is used if it
                holds SHA256SUMS; else PIEDPEER_BASE_URL (an https address
                that holds the same files).
  --prefix DIR  install to DIR/bin instead of ~/.local/bin
  --no-setup    do not start "$NAME setup" afterwards
  --uninstall   remove the program and its background service. The data
                directory (your key, groups, models) is kept
  --purge       with --uninstall: delete the data directory too, after you
                typed DELETE
EOF
}

from=""
prefix=""
uninstall=0
purge=0
setup=1
base="${PIEDPEER_BASE_URL:-}"
# Where questions are asked. Another file only in tests.
tty="${PIEDPEER_TTY:-/dev/tty}"

while [ $# -gt 0 ]; do
  case "$1" in
    --from)
      [ $# -ge 2 ] || die "--from needs a folder"
      from=$2
      shift 2
      ;;
    --from=*)
      from=${1#--from=}
      shift
      ;;
    --prefix)
      [ $# -ge 2 ] || die "--prefix needs a folder"
      prefix=$2
      shift 2
      ;;
    --prefix=*)
      prefix=${1#--prefix=}
      shift
      ;;
    --uninstall)
      uninstall=1
      shift
      ;;
    --purge)
      purge=1
      shift
      ;;
    --no-setup)
      setup=0
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

[ -n "${HOME:-}" ] || die "HOME is not set"
[ "$purge" = 0 ] || [ "$uninstall" = 1 ] || die "--purge goes with --uninstall"
[ -n "$prefix" ] || prefix=$HOME/.local
case "$prefix" in
  /*) ;;
  *) prefix=$(pwd)/$prefix ;;
esac
bindir=$prefix/bin
bin=$bindir/$NAME

can_ask() { (: <"$tty") 2>/dev/null; }

# ---------- uninstall ----------

if [ "$uninstall" = 1 ]; then
  if [ -f "$bin" ]; then
    # The program takes out its own service (the node's and the relay's).
    "$bin" service remove || say "The node's service could not be removed; see the message above."
    "$bin" service remove --relay || say "The relay's service could not be removed; see the message above."
    rm -f "$bin"
    say "Removed $bin."
  else
    say "$bin is not there; nothing to remove."
  fi
  data=${PIEDPEER_DATA_DIR:-$HOME/.$NAME}
  if [ "$purge" = 0 ]; then
    say "The data directory $data is kept: your key, groups, messages and models."
    say "To delete it as well: sh install.sh --uninstall --purge"
    exit 0
  fi
  if [ ! -d "$data" ]; then
    say "There is no data directory at $data."
    exit 0
  fi
  case "$data" in
    /*) ;;
    *) die "the data directory $data is not a full path; it is not deleted" ;;
  esac
  if [ "$data" = / ] || [ "$data" = "$HOME" ] || [ "$data" = "$HOME/" ]; then
    die "$data is not a data directory of $NAME; it is not deleted"
  fi
  if [ ! -f "$data/identity.key" ] && [ ! -f "$data/config.toml" ]; then
    die "$data does not look like a data directory of $NAME (no identity.key, no config.toml); it is not deleted"
  fi
  say "This deletes $data: the key of this computer, its groups, messages and the model files kept there."
  say "It cannot be undone. Type DELETE and press Enter to go on; anything else keeps it."
  answer=""
  if can_ask; then
    IFS= read -r answer <"$tty" || true
  fi
  if [ "$answer" = DELETE ]; then
    rm -rf -- "$data"
    say "Deleted $data."
  else
    say "Not deleted."
  fi
  exit 0
fi

# ---------- which file ----------

# PIEDPEER_TEST_UNAME ("Linux aarch64") stands in for this system in tests.
sys=${PIEDPEER_TEST_UNAME:-$(uname -s) $(uname -m)}
os=${sys%% *}
arch=${sys#* }
case "$os" in
  Darwin) file=$NAME ;;
  Linux)
    case "$arch" in
      x86_64 | amd64) file=$NAME-linux-amd64 ;;
      aarch64 | arm64) file=$NAME-linux-arm64 ;;
      *) die "there is no build of $NAME for Linux on $arch (only x86_64 and arm64)" ;;
    esac
    ;;
  *) die "there is no build of $NAME for $os (only macOS and Linux)" ;;
esac

# ---------- get it ----------

if [ -z "$from" ] && [ -z "$base" ]; then
  # Run as a file (not piped into sh) from a folder that holds the built
  # files: that folder is taken.
  case "$0" in
    *install.sh)
      self=$(dirname "$0")
      if [ -f "$0" ] && [ -f "$self/SHA256SUMS" ]; then
        from=$self
      fi
      ;;
  esac
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/$NAME-install.XXXXXX")
trap 'rm -rf "$work"' EXIT
trap 'exit 130' INT TERM

if [ -n "$from" ]; then
  [ -d "$from" ] || die "$from is not a folder"
  if [ ! -f "$from/$file" ]; then
    die "$from has no file \"$file\", the build for this system ($os, $arch). A folder made by scripts/build-release.sh holds $NAME (macOS), $NAME-linux-amd64 and $NAME-linux-arm64."
  fi
  [ -f "$from/SHA256SUMS" ] || die "$from has no SHA256SUMS. Without it the file cannot be checked, so nothing is installed."
  cp "$from/$file" "$work/$file"
  cp "$from/SHA256SUMS" "$work/SHA256SUMS"
elif [ -n "$base" ]; then
  case "$base" in
    https://*) ;;
    *) die "PIEDPEER_BASE_URL must start with https://" ;;
  esac
  command -v curl >/dev/null 2>&1 || die "curl is needed to download; or use --from DIR"
  say "Downloading $file from ${base%/} ..."
  curl -fsSL --proto '=https' -o "$work/$file" "${base%/}/$file" || die "could not download ${base%/}/$file"
  curl -fsSL --proto '=https' -o "$work/SHA256SUMS" "${base%/}/SHA256SUMS" || die "could not download ${base%/}/SHA256SUMS. Without it the file cannot be checked, so nothing is installed."
else
  cat >&2 <<EOF
install: $NAME has no published download address yet, so this installer
cannot fetch it by itself. Two ways to go on:

  1. From a folder of built files (someone who has the source runs
     scripts/build-release.sh, which makes dist/):
         sh install.sh --from dist
     The folder holds $NAME (macOS), $NAME-linux-amd64, $NAME-linux-arm64
     and SHA256SUMS.
  2. From your own https address that holds the same files:
         PIEDPEER_BASE_URL=https://... sh install.sh

Nothing was installed.
EOF
  exit 1
fi

# ---------- check it ----------

want=$(awk -v f="$file" '$2 == f || $2 == "*" f { print $1; exit }' "$work/SHA256SUMS")
[ -n "$want" ] || die "SHA256SUMS has no line for $file. The file cannot be checked, so nothing is installed."
if command -v sha256sum >/dev/null 2>&1; then
  got=$(sha256sum "$work/$file" | awk '{ print $1 }')
elif command -v shasum >/dev/null 2>&1; then
  got=$(shasum -a 256 "$work/$file" | awk '{ print $1 }')
else
  die "neither sha256sum nor shasum was found. The file cannot be checked, so nothing is installed."
fi
case "$got" in
  ????????????????????????????????????????????????????????????????) ;;
  *) die "the SHA-256 of $file could not be computed. Nothing is installed." ;;
esac
if [ "$got" != "$want" ]; then
  die "$file does not match its SHA-256 in SHA256SUMS (the file was changed or is incomplete). Nothing was installed."
fi
say "Checked: $file matches its SHA-256."

# ---------- install it ----------

mkdir -p "$bindir"
cp "$work/$file" "$bindir/.$NAME.new"
chmod 755 "$bindir/.$NAME.new"
mv -f "$bindir/.$NAME.new" "$bin"
say "Installed $bin."

if ! "$bin" version >/dev/null 2>&1; then
  say "The program does not start on this computer."
  if [ "$os" = Darwin ]; then
    say "macOS may have stopped it: this build is not signed with an Apple developer ID."
    say "This installer does not switch that check off. docs/INSTALL.md says what you can do."
  fi
  exit 1
fi

case ":${PATH:-}:" in
  *":$bindir:"*) ;;
  *)
    say ""
    say "$bindir is not on your PATH, so the command \"$NAME\" is not found by its short name yet."
    say "To change that, add this line to your shell's profile file (macOS: ~/.zprofile, Linux: ~/.profile)"
    say "and open a new terminal window. This installer does not change that file."
    say "  export PATH=\"$bindir:\$PATH\""
    say "Until then, use the full name: $bin"
    ;;
esac

# ---------- set it up ----------

if [ "$setup" = 1 ]; then
  say ""
  if can_ask; then
    "$bin" setup <"$tty"
  else
    say "There is no terminal to ask the setup's questions at. Next, run: $bin setup"
  fi
fi
