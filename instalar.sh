#!/bin/bash
# =============================================================================
#  Instalador: Sync Omie -> PostgreSQL
#  Uso: sudo bash instalar.sh
# =============================================================================

# Verificar se está rodando como root
if [ "$EUID" -ne 0 ]; then
    echo "Execute com sudo: sudo bash instalar.sh"
    exit 1
fi

set -e

INSTALL_DIR="/opt/omie-sync"
SERVICE="omie-sync"

echo "=== Instalando Sync Omie ==="

# 1. Criar diretório
mkdir -p "$INSTALL_DIR/logs"

# 2. Copiar arquivos
cp sync_omie.py "$INSTALL_DIR/sync_omie.py"
chmod +x "$INSTALL_DIR/sync_omie.py"

# Copiar .env apenas se não existir (não sobrescrever config existente)
if [ ! -f "$INSTALL_DIR/.env" ]; then
    if [ -f ".env" ]; then
        cp .env "$INSTALL_DIR/.env"
        echo "  .env copiado"
    elif [ -f ".env.example" ]; then
        cp .env.example "$INSTALL_DIR/.env"
        echo "  .env.example copiado como .env (preencha os dados!)"
    fi
else
    echo "  .env ja existe, nao sobrescrito"
fi

# Sempre copiar o .env.example como referência
[ -f ".env.example" ] && cp .env.example "$INSTALL_DIR/.env.example"

# 3. Python venv
if [ ! -d "$INSTALL_DIR/venv" ]; then
    python3 -m venv "$INSTALL_DIR/venv"
fi
"$INSTALL_DIR/venv/bin/pip" install -q --upgrade pip
"$INSTALL_DIR/venv/bin/pip" install -q psycopg2-binary requests

# 4. Systemd service
cat > /etc/systemd/system/${SERVICE}.service <<EOF
[Unit]
Description=Sync Omie para PostgreSQL
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
WorkingDirectory=$INSTALL_DIR
ExecStart=$INSTALL_DIR/venv/bin/python $INSTALL_DIR/sync_omie.py
StandardOutput=journal
StandardError=journal
TimeoutStartSec=600

[Install]
WantedBy=multi-user.target
EOF

# 5. Systemd timer (a cada hora)
cat > /etc/systemd/system/${SERVICE}.timer <<EOF
[Unit]
Description=Timer: Sync Omie a cada 5 minutos

[Timer]
OnCalendar=*:0/5:00
Persistent=true


[Install]
WantedBy=timers.target
EOF

# 6. Ativar
systemctl daemon-reload
systemctl enable ${SERVICE}.timer
systemctl start ${SERVICE}.timer

echo ""
echo "=== Instalado com sucesso! ==="
echo ""
echo "  Arquivos:"
echo "    Script:  $INSTALL_DIR/sync_omie.py"
echo "    Config:  $INSTALL_DIR/.env          <-- edite aqui"
echo "    Logs:    $INSTALL_DIR/logs/sync.log"
echo ""
echo "  Comandos:"
echo "    Editar clientes:  nano $INSTALL_DIR/.env"
echo "    Executar agora:   sudo systemctl start $SERVICE.service"
echo "    Ver status:       sudo systemctl status $SERVICE.timer"
echo "    Ver logs:         sudo journalctl -u $SERVICE -f"
echo "    Proximo run:      systemctl list-timers $SERVICE.timer"
echo ""