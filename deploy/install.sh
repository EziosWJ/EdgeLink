#!/bin/sh
# EdgeLink offline installer / upgrader.
#
# Installs one static EdgeLink binary, seeds the configuration if absent,
# installs the systemd or OpenRC service, and backs up an existing
# edgelink.db with the staged binary's `backup` subcommand before upgrading.
# The data directory (and therefore the database) is never replaced.
#
# --destdir stages every file under DIR without touching the host (useful for
# CI and packaging checks): no service commands run, no accounts are created,
# and root is not required.
#
# Usage: sudo ./install.sh [options]
#   --binary PATH        staged EdgeLink binary (default: ./edgelink next to this script)
#   --prefix DIR         installation prefix (default: /usr/local)
#   --config-dir DIR     configuration directory (default: /etc/edgelink)
#   --data-dir DIR       data directory (default: /var/lib/edgelink)
#   --config-src FILE    seed configuration when config.json does not exist
#   --log-dir DIR        OpenRC log directory (default: /var/log/edgelink)
#   --user NAME          service account (default: edgelink)
#   --group NAME         service group (default: edgelink)
#   --service TYPE       auto, systemd, openrc or none (default: auto)
#   --destdir DIR        stage files under DIR; service commands are skipped
#   --no-start           install but do not start or restart the service
#   -h, --help           show this help

set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PACKAGE_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)

BIN_SRC=""
PREFIX="/usr/local"
CONFIG_DIR="/etc/edgelink"
DATA_DIR="/var/lib/edgelink"
CONFIG_SRC=""
LOG_DIR="/var/log/edgelink"
SERVICE_USER="edgelink"
SERVICE_GROUP="edgelink"
SERVICE_KIND="auto"
DESTDIR=""
START_SERVICE="yes"

usage() {
	sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'
}

while [ $# -gt 0 ]; do
	case "$1" in
	--binary) BIN_SRC=${2:?--binary requires a path}; shift 2 ;;
	--prefix) PREFIX=${2:?--prefix requires a path}; shift 2 ;;
	--config-dir) CONFIG_DIR=${2:?--config-dir requires a path}; shift 2 ;;
	--data-dir) DATA_DIR=${2:?--data-dir requires a path}; shift 2 ;;
	--config-src) CONFIG_SRC=${2:?--config-src requires a path}; shift 2 ;;
	--log-dir) LOG_DIR=${2:?--log-dir requires a path}; shift 2 ;;
	--user) SERVICE_USER=${2:?--user requires a name}; shift 2 ;;
	--group) SERVICE_GROUP=${2:?--group requires a name}; shift 2 ;;
	--service) SERVICE_KIND=${2:?--service requires a type}; shift 2 ;;
	--destdir) DESTDIR=${2:?--destdir requires a path}; shift 2 ;;
	--no-start) START_SERVICE="no"; shift ;;
	-h | --help) usage; exit 0 ;;
	*) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
	esac
done

if [ -n "$DESTDIR" ]; then
	# Staging never manipulates the running host.
	SERVICE_KIND="none"
	START_SERVICE="no"
elif [ "$(id -u)" -ne 0 ]; then
	echo "install.sh must run as root (try: sudo $0 $*)" >&2
	exit 1
fi

if [ -z "$BIN_SRC" ]; then
	ARCH=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/; s/armv7l/armv7/')
	if [ -f "$PACKAGE_ROOT/edgelink" ]; then
		BIN_SRC="$PACKAGE_ROOT/edgelink"
	elif [ -f "$PACKAGE_ROOT/dist/edgelink-linux-$ARCH" ]; then
		BIN_SRC="$PACKAGE_ROOT/dist/edgelink-linux-$ARCH"
	else
		echo "no EdgeLink binary found; pass --binary PATH" >&2
		exit 1
	fi
fi
[ -f "$BIN_SRC" ] || { echo "binary not found: $BIN_SRC" >&2; exit 1; }
[ -x "$BIN_SRC" ] || chmod 0755 "$BIN_SRC"

if [ "$SERVICE_KIND" = "auto" ]; then
	if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
		SERVICE_KIND="systemd"
	elif command -v rc-service >/dev/null 2>&1 && command -v rc-update >/dev/null 2>&1; then
		SERVICE_KIND="openrc"
	else
		SERVICE_KIND="none"
	fi
fi
case "$SERVICE_KIND" in
systemd | openrc | none) ;;
*) echo "unsupported service type: $SERVICE_KIND" >&2; exit 2 ;;
esac

# Runtime paths go into the service unit; DESTDIR only prefixes file writes.
BIN_RUNTIME="$PREFIX/bin/edgelink"
CONFIG_RUNTIME="$CONFIG_DIR/config.json"
BIN_DEST="$DESTDIR$BIN_RUNTIME"
CONFIG_FILE="$DESTDIR$CONFIG_RUNTIME"
DATA_ROOT="$DESTDIR$DATA_DIR"
DB_FILE="$DATA_ROOT/edgelink.db"
BACKUP_DIR="$DATA_ROOT/backups"
UNIT_DIR="$DESTDIR/etc/systemd/system"
INIT_DIR="$DESTDIR/etc/init.d"
LOG_ROOT="$DESTDIR$LOG_DIR"

VERSION=$("$BIN_SRC" -version 2>/dev/null | awk '{print $NF}' || true)
[ -n "$VERSION" ] || VERSION=unknown
echo "EdgeLink $VERSION"
echo "  binary: $BIN_SRC -> $BIN_DEST"
echo "  config: $CONFIG_FILE"
echo "  data:   $DATA_ROOT"
echo "  init:   $SERVICE_KIND${DESTDIR:+ (staged under $DESTDIR)}"

if command -v file >/dev/null 2>&1; then
	if ! file "$BIN_SRC" | grep -q "statically linked"; then
		echo "warning: $BIN_SRC is not reported as statically linked" >&2
	fi
fi

# Validate a configuration before touching an installed service. A binary
# from before v0.7 has no validate subcommand and exits 2; that is not fatal.
validate_config() {
	status=0
	"$BIN_SRC" validate -config "$1" >/dev/null 2>&1 || status=$?
	case "$status" in
	0) ;;
	1) echo "configuration validation failed: $1" >&2; exit 1 ;;
	*) echo "warning: staged binary cannot validate configurations; skipping" >&2 ;;
	esac
}
if [ -f "$CONFIG_FILE" ]; then
	validate_config "$CONFIG_FILE"
fi

# A fresh installation needs a configuration file to start.
if [ ! -f "$CONFIG_FILE" ]; then
	if [ -n "$CONFIG_SRC" ]; then
		SEED_CONFIG="$CONFIG_SRC"
	elif [ -f "$PACKAGE_ROOT/config.example.json" ]; then
		SEED_CONFIG="$PACKAGE_ROOT/config.example.json"
	elif [ -f "$PACKAGE_ROOT/examples/basic-config.json" ]; then
		SEED_CONFIG="$PACKAGE_ROOT/examples/basic-config.json"
	else
		echo "no configuration seed found; pass --config-src FILE" >&2
		exit 1
	fi
	[ -f "$SEED_CONFIG" ] || { echo "configuration seed not found: $SEED_CONFIG" >&2; exit 1; }
	validate_config "$SEED_CONFIG"
fi

# Create the service account when it is missing.
if [ -z "$DESTDIR" ]; then
	if ! grep -q "^$SERVICE_GROUP:" /etc/group 2>/dev/null; then
		if command -v groupadd >/dev/null 2>&1; then
			groupadd --system "$SERVICE_GROUP"
		else
			addgroup -S "$SERVICE_GROUP"
		fi
	fi
	if ! id -u "$SERVICE_USER" >/dev/null 2>&1; then
		NOLOGIN=$(command -v nologin 2>/dev/null || echo /bin/false)
		if command -v useradd >/dev/null 2>&1; then
			useradd --system --gid "$SERVICE_GROUP" --home-dir "$DATA_DIR" --no-create-home --shell "$NOLOGIN" "$SERVICE_USER"
		else
			adduser -S -D -H -h "$DATA_DIR" -s "$NOLOGIN" -G "$SERVICE_GROUP" "$SERVICE_USER"
		fi
	fi
elif ! id -u "$SERVICE_USER" >/dev/null 2>&1; then
	echo "warning: staged install uses missing account $SERVICE_USER; adjust the unit before use" >&2
fi

# Back up an existing database before replacing anything. The staged binary's
# VACUUM INTO snapshot is consistent while the old service is still running.
BACKUP_FILE=""
if [ -f "$DB_FILE" ]; then
	mkdir -p "$BACKUP_DIR"
	chmod 0700 "$BACKUP_DIR"
	BACKUP_FILE="$BACKUP_DIR/edgelink-$(date -u +%Y%m%dT%H%M%SZ)-$$.db"
	echo "backing up $DB_FILE -> $BACKUP_FILE"
	status=0
	"$BIN_SRC" backup -db "$DB_FILE" -out "$BACKUP_FILE" || status=$?
	if [ "$status" -ne 0 ]; then
		echo "database backup failed (exit $status); refusing to upgrade" >&2
		rm -f "$BACKUP_FILE"
		exit 1
	fi
	echo "backup created: $BACKUP_FILE"
fi

stop_service() {
	[ -n "$DESTDIR" ] && return 0
	case "$SERVICE_KIND" in
	systemd)
		if systemctl is-active --quiet edgelink 2>/dev/null; then
			systemctl stop edgelink
		fi
		;;
	openrc)
		if rc-service edgelink status >/dev/null 2>&1; then
			rc-service edgelink stop
		fi
		;;
	esac
}
stop_service

# Replace the binary atomically, keeping the previous build for rollback.
install -d -m 0755 "$(dirname "$BIN_DEST")"
if [ -f "$BIN_DEST" ]; then
	cp -p "$BIN_DEST" "$BIN_DEST.previous"
fi
install -m 0755 "$BIN_SRC" "$BIN_DEST.new"
mv -f "$BIN_DEST.new" "$BIN_DEST"

install -d -m 0755 "$(dirname "$CONFIG_FILE")"
if [ ! -f "$CONFIG_FILE" ]; then
	if [ -z "$DESTDIR" ]; then
		install -m 0640 -o root -g "$SERVICE_GROUP" "$SEED_CONFIG" "$CONFIG_FILE"
	else
		install -m 0640 "$SEED_CONFIG" "$CONFIG_FILE"
	fi
	echo "seeded configuration: $CONFIG_FILE"
fi

install -d -m 0750 "$DATA_ROOT"
install -d -m 0700 "$BACKUP_DIR"
if [ -z "$DESTDIR" ]; then
	chown "$SERVICE_USER:$SERVICE_GROUP" "$DATA_ROOT"
	if [ -f "$DB_FILE" ]; then
		chown "$SERVICE_USER:$SERVICE_GROUP" "$DB_FILE"
	fi
fi

render() {
	sed \
		-e "s|@EDGELINK_BIN@|$BIN_RUNTIME|g" \
		-e "s|@EDGELINK_CONFIG_DIR@|$CONFIG_DIR|g" \
		-e "s|@EDGELINK_DATA_DIR@|$DATA_DIR|g" \
		-e "s|@EDGELINK_LOG_DIR@|$LOG_DIR|g" \
		-e "s|@EDGELINK_USER@|$SERVICE_USER|g" \
		-e "s|@EDGELINK_GROUP@|$SERVICE_GROUP|g" \
		"$1"
}

RENDERED=""
cleanup() {
	if [ -n "$RENDERED" ]; then
		rm -f "$RENDERED"
	fi
	return 0
}
trap cleanup EXIT INT TERM

if [ -n "$DESTDIR" ]; then
	# Stage both unit files so packaging checks can verify their syntax.
	install -d -m 0755 "$UNIT_DIR" "$INIT_DIR"
	render "$SCRIPT_DIR/systemd/edgelink.service" >"$UNIT_DIR/edgelink.service"
	render "$SCRIPT_DIR/openrc/edgelink" >"$INIT_DIR/edgelink"
	chmod 0644 "$UNIT_DIR/edgelink.service"
	chmod 0755 "$INIT_DIR/edgelink"
	echo "staged units under $UNIT_DIR and $INIT_DIR"
else
	case "$SERVICE_KIND" in
	systemd)
		RENDERED=$(mktemp)
		render "$SCRIPT_DIR/systemd/edgelink.service" >"$RENDERED"
		install -m 0644 "$RENDERED" /etc/systemd/system/edgelink.service
		systemctl daemon-reload
		systemctl enable edgelink >/dev/null
		if [ "$START_SERVICE" = "yes" ]; then
			systemctl restart edgelink
			started=no
			i=0
			while [ "$i" -lt 10 ]; do
				if systemctl is-active --quiet edgelink; then
					started=yes
					break
				fi
				i=$((i + 1))
				sleep 1
			done
			if [ "$started" != "yes" ]; then
				echo "edgelink did not become active; recent status:" >&2
				systemctl status --no-pager -l edgelink >&2 || true
				exit 1
			fi
		fi
		;;
	openrc)
		install -d -m 0750 "$LOG_ROOT"
		RENDERED=$(mktemp)
		render "$SCRIPT_DIR/openrc/edgelink" >"$RENDERED"
		install -m 0755 "$RENDERED" /etc/init.d/edgelink
		rc-update add edgelink default >/dev/null 2>&1 || true
		if [ "$START_SERVICE" = "yes" ]; then
			rc-service edgelink restart
		fi
		;;
	none)
		echo "no init system selected; start manually: $BIN_RUNTIME -config $CONFIG_RUNTIME -data $DATA_DIR"
		;;
	esac
fi

if [ "$START_SERVICE" = "yes" ] && [ "$SERVICE_KIND" != "none" ]; then
	echo "service edgelink is running"
fi
if [ -n "$BACKUP_FILE" ]; then
	echo "previous database backed up at $BACKUP_FILE"
fi
echo "install complete"
