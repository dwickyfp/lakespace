#!/bin/sh
# Backs up, verifies and restores the deployment's secrets/ directory
# (init-secrets.sh), which no database dump holds: without
# gateway_notification_key the webhook URLs stored in the engine database
# cannot be opened, and without the other keys sessions, stored credentials
# and identity assertions cannot be read. A lost key cannot be recovered.
#
#   sudo LAKESPACE_BACKUP_PASSPHRASE_FILE=/root/backup-pass \
#     sh backup-secrets.sh backup  /srv/lakespace /backups/secrets-<date>.enc
#   sudo LAKESPACE_BACKUP_PASSPHRASE_FILE=... \
#     sh backup-secrets.sh verify  /backups/secrets-<date>.enc [/srv/lakespace]
#   sudo LAKESPACE_BACKUP_PASSPHRASE_FILE=... \
#     sh backup-secrets.sh restore /backups/secrets-<date>.enc /srv/lakespace
#
# The archive is encrypted (AES-256-CBC, PBKDF2 with 600000 iterations) with
# the passphrase in the file LAKESPACE_BACKUP_PASSPHRASE_FILE names; keep that
# passphrase apart from the archive. Inside, a manifest records each file's
# owner, mode and SHA-256, and every file is checked against it after
# decryption, so a wrong passphrase or a damaged archive is refused. A
# <archive>.sha256 beside it lets a copy be checked without the passphrase.
#
# Nothing is ever printed from a secret. restore only adds files that are
# missing and keeps those that match; a file that differs from the backup
# stops the restore before anything is written (the deployment then has
# another key, and which one the databases need is the operator's call).
# Keep each archive with the off-host copy of the checkpoint taken at the
# same time (engine/README.md, "Keep a copy off the host").
set -eu

usage() {
  echo "usage: backup-secrets.sh backup <deployment directory> <archive>" >&2
  echo "       backup-secrets.sh verify <archive> [<deployment directory>]" >&2
  echo "       backup-secrets.sh restore <archive> <deployment directory>" >&2
  exit 64
}
die() { echo "backup-secrets.sh: $2" >&2; exit "$1"; }

[ "$#" -ge 2 ] || usage
command -v openssl >/dev/null || die 69 "OpenSSL 1.1.1 or later is required"
[ "$(id -u)" -eq 0 ] || die 77 "run as root, to read and restore each file with its owner"
pass="${LAKESPACE_BACKUP_PASSPHRASE_FILE:-}"
[ -n "$pass" ] || die 64 "set LAKESPACE_BACKUP_PASSPHRASE_FILE to the file that holds the passphrase"
[ -s "$pass" ] || die 66 "the passphrase file is missing or empty"
[ "$(wc -c <"$pass")" -ge 16 ] || die 65 "the passphrase must be at least 16 characters"

# The two keys the engine database depends on, each 64 hexadecimal digits.
KEYS="gateway_notification_key gateway_cache_key"
ITER=600000
umask 077
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT INT TERM

hex_key() { [ "$(tr -d '\n' <"$1" | grep -c '^[0-9a-fA-F]\{64\}$')" -eq 1 ]; }
digest() { openssl dgst -sha256 -r "$1" | cut -d' ' -f1; }

# Decrypts <archive> into $work/out and checks it against its manifest.
open_archive() {
  [ -f "$1" ] || die 66 "no archive at $1"
  if [ -f "$1.sha256" ] && [ "$(digest "$1")" != "$(cut -d' ' -f1 <"$1.sha256")" ]; then
    die 65 "$1 does not match $1.sha256: the archive is damaged"
  fi
  mkdir "$work/out"
  openssl enc -d -aes-256-cbc -pbkdf2 -iter "$ITER" -pass "file:$pass" -in "$1" -out "$work/tar" 2>/dev/null \
    || die 65 "the archive cannot be decrypted: wrong passphrase or damaged archive"
  tar -xf "$work/tar" -C "$work/out" 2>/dev/null || die 65 "the decrypted archive is not readable"
  [ -f "$work/out/MANIFEST" ] || die 65 "the archive has no manifest"
  while read -r name uid mode sum; do
    f="$work/out/secrets/$name"
    [ -f "$f" ] || die 65 "$name is in the manifest but not in the archive"
    [ "$(digest "$f")" = "$sum" ] || die 65 "$name does not match its manifest digest"
  done <"$work/out/MANIFEST"
  for k in $KEYS; do
    grep -q "^$k " "$work/out/MANIFEST" || die 65 "the archive holds no $k"
    hex_key "$work/out/secrets/$k" || die 65 "$k in the archive is not 64 hexadecimal digits"
  done
}

cmd="$1"
case "$cmd" in
backup)
  [ "$#" -eq 3 ] || usage
  dir="$2/secrets" out="$3"
  [ -d "$dir" ] || die 66 "no secrets directory at $dir (run init-secrets.sh first)"
  [ ! -e "$out" ] || die 73 "$out exists; choose a new name"
  for k in $KEYS; do
    [ -s "$dir/$k" ] || die 66 "$dir/$k is missing or empty"
    hex_key "$dir/$k" || die 65 "$dir/$k is not 64 hexadecimal digits"
  done
  mkdir -p "$work/secrets"
  : >"$work/MANIFEST"
  count=0
  for f in "$dir"/*; do
    [ -f "$f" ] || continue
    name=$(basename "$f")
    case "$name" in *.tmp) continue ;; esac
    if grep -qx '__REQUIRED__' "$f" 2>/dev/null; then
      echo "backup-secrets.sh: $name still holds __REQUIRED__; backing it up as it is" >&2
    fi
    cp "$f" "$work/secrets/$name"
    printf '%s %s %s %s\n' "$name" "$(stat -c %u "$f")" "$(stat -c %a "$f")" "$(digest "$f")" >>"$work/MANIFEST"
    count=$((count + 1))
  done
  tar -cf "$work/tar" -C "$work" --numeric-owner MANIFEST secrets
  openssl enc -aes-256-cbc -pbkdf2 -iter "$ITER" -salt -pass "file:$pass" -in "$work/tar" -out "$out.tmp"
  mv "$out.tmp" "$out"
  chmod 600 "$out"
  printf '%s  %s\n' "$(digest "$out")" "$(basename "$out")" >"$out.sha256"
  # Prove the archive opens before calling it a backup.
  rm -rf "$work/secrets" "$work/MANIFEST" "$work/tar"
  open_archive "$out"
  echo "backup-secrets.sh: $count file(s) backed up to $out (checked); keep the passphrase apart from it"
  ;;
verify)
  [ "$#" -eq 2 ] || [ "$#" -eq 3 ] || usage
  open_archive "$2"
  n=$(wc -l <"$work/out/MANIFEST")
  echo "backup-secrets.sh: $2 opens; $n file(s) match their digests"
  if [ "$#" -eq 3 ]; then
    dir="$3/secrets" differ=0
    while read -r name uid mode sum; do
      if [ ! -e "$dir/$name" ]; then
        echo "missing  $name"
        differ=1
      elif [ "$(digest "$dir/$name")" = "$sum" ]; then
        echo "same     $name"
      else
        echo "differs  $name"
        differ=1
      fi
    done <"$work/out/MANIFEST"
    [ "$differ" -eq 0 ] || exit 2
  fi
  ;;
restore)
  [ "$#" -eq 3 ] || usage
  open_archive "$2"
  dir="$3/secrets"
  mkdir -p "$dir"
  chmod 0711 "$dir"
  # Every conflict is found before any file is written.
  while read -r name uid mode sum; do
    if [ -e "$dir/$name" ] && [ "$(digest "$dir/$name")" != "$sum" ]; then
      die 75 "$dir/$name differs from the backup; nothing restored (move it aside to restore the backed-up one)"
    fi
  done <"$work/out/MANIFEST"
  added=0
  while read -r name uid mode sum; do
    [ -e "$dir/$name" ] && continue
    cp "$work/out/secrets/$name" "$dir/$name.tmp"
    chown "$uid:$uid" "$dir/$name.tmp"
    chmod "$mode" "$dir/$name.tmp"
    mv "$dir/$name.tmp" "$dir/$name"
    added=$((added + 1))
  done <"$work/out/MANIFEST"
  echo "backup-secrets.sh: $added file(s) restored into $dir; the rest already matched"
  ;;
*)
  usage
  ;;
esac
