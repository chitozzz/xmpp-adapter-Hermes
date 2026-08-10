#!/usr/bin/env bash
#
# Установщик XMPP Platform Adapter для Hermes Agent.
#
# Использование:
#   chmod +x install.sh
#   ./install.sh
#
# Или с указанием JID/пароля:
#   ./install.sh --jid bot@domain.com --password secret
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HERMES_HOME="${HERMES_HOME:-$HOME/.hermes}"
HERMES_VENV="${HERMES_HOME}/hermes-agent/venv"

# Цвета
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

info()  { echo -e "${GREEN}[OK]${NC} $1"; }
warn()  { echo -e "${YELLOW}[!]${NC}  $1"; }
error() { echo -e "${RED}[ERR]${NC} $1"; }

# Парсинг аргументов
JID=""
PASSWORD=""
while [[ $# -gt 0 ]]; do
    case $1 in
        --jid)      JID="$2"; shift 2 ;;
        --password) PASSWORD="$2"; shift 2 ;;
        --help|-h)
            echo "Usage: $0 [--jid bot@domain.com --password secret]"
            exit 0 ;;
        *) error "Unknown option: $1"; exit 1 ;;
    esac
done

echo "=== XMPP Hermes Adapter Installer ==="
echo ""

# 1. Проверить что Hermes установлен
if [[ ! -d "$HERMES_HOME" ]]; then
    error "Hermes home directory not found at $HERMES_HOME"
    error "Install Hermes first: curl -fsSL https://hermes-agent.nousresearch.com/install.sh | bash"
    exit 1
fi

if [[ ! -x "$(command -v hermes)" ]]; then
    error "hermes command not found in PATH"
    exit 1
fi

info "Hermes found: $(hermes --version 2>/dev/null || echo 'unknown version')"
info "HERMES_HOME: $HERMES_HOME"

# 2. Найти venv и установить slixmpp
if [[ ! -f "$HERMES_VENV/bin/pip" ]]; then
    warn "venv not found at $HERMES_VENV, trying system python..."
    HERMES_VENV=""
fi

if [[ -n "$HERMES_VENV" ]]; then
    if "$HERMES_VENV/bin/python" -c "import slixmpp" 2>/dev/null; then
        info "slixmpp already installed"
    else
        echo "Installing slixmpp..."
        "$HERMES_VENV/bin/pip" install slixmpp
        info "slixmpp installed"
    fi
else
    if python3 -c "import slixmpp" 2>/dev/null; then
        info "slixmpp already installed (system)"
    else
        warn "Cannot find Hermes venv. Install slixmpp manually:"
        warn "  ~/.hermes/hermes-agent/venv/bin/pip install slixmpp"
    fi
fi

# 3. Скопировать файлы плагина
PLUGIN_DIR="${HERMES_HOME}/plugins/platforms/xmpp"

echo "Copying plugin files to $PLUGIN_DIR ..."
mkdir -p "$PLUGIN_DIR"

cp "$SCRIPT_DIR/adapter.py"    "$PLUGIN_DIR/adapter.py"
cp "$SCRIPT_DIR/plugin.yaml"   "$PLUGIN_DIR/plugin.yaml"
cp "$SCRIPT_DIR/__init__.py"   "$PLUGIN_DIR/__init__.py"

info "Plugin files copied"

# 4. Включить плагин
echo "Enabling plugin..."
hermes plugins enable platforms/xmpp 2>/dev/null || true
info "Plugin enabled"

# 5. Настроить конфигурацию (если указаны --jid / --password)
if [[ -n "$JID" && -n "$PASSWORD" ]]; then
    echo "Configuring XMPP platform..."

    # Определить сервер из JID
    SERVER=$(echo "$JID" | cut -d'@' -f2)

    hermes config set gateway.platforms.xmpp.enabled true
    hermes config set gateway.platforms.xmpp.extra.jid "$JID"
    hermes config set gateway.platforms.xmpp.extra.password "$PASSWORD"
    hermes config set gateway.platforms.xmpp.extra.server "$SERVER"
    hermes config set gateway.platforms.xmpp.extra.port 5222
    hermes config set gateway.platforms.xmpp.extra.use_tls true
    hermes config set gateway.platforms.xmpp.extra.allow_all_users true

    info "Configuration saved: JID=$JID, server=$SERVER"
else
    # Добавить заготовку в config.yaml если её там нет
    if ! hermes config get gateway.platforms.xmpp.enabled 2>/dev/null | grep -q true; then
        echo "Adding placeholder config to config.yaml..."
        hermes config set gateway.platforms.xmpp.enabled true
        hermes config set gateway.platforms.xmpp.extra.jid "bot@your-domain.com"
        hermes config set gateway.platforms.xmpp.extra.password "your-password"
        hermes config set gateway.platforms.xmpp.extra.use_tls true
        hermes config set gateway.platforms.xmpp.extra.allow_all_users false
        warn "Edit ~/.hermes/config.yaml and set your real JID and password"
        warn "Or re-run: $0 --jid bot@your-domain.com --password your-password"
    else
        info "XMPP config already exists in config.yaml"
    fi
fi

# 6. Перезапустить gateway
echo "Restarting gateway..."
hermes gateway restart 2>/dev/null || true
info "Gateway restarted"

echo ""
echo "=== Installation complete! ==="
echo ""
echo "Next steps:"
echo "  1. Check logs:    tail -20 ~/.hermes/logs/gateway.log | grep -i xmpp"
echo "  2. Send test:     hermes send -t xmpp:user@domain.com 'Hello!'"
echo "  3. Write to the bot JID from any XMPP client"
echo ""
if [[ -z "$JID" ]]; then
    warn "Remember to set your JID and password in config.yaml or .env!"
fi