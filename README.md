# Sincronizador Omie → PostgreSQL 🚀

Este projeto é uma ferramenta de automação que sincroniza dados financeiros (Movimentos, Clientes, Contas Correntes, Projetos) do ERP Omie para um banco de dados PostgreSQL.

Foi desenvolvido com foco em **performance** e **resiliência**, utilizando processamento paralelo e estratégias inteligentes para evitar bloqueios da API.

## ✨ Principais Funcionalidades

*   **Sincronização Incremental**: Após a primeira carga completa, o script busca apenas os registros alterados, economizando tempo e recursos.
*   **Busca Paralela**: Utiliza múltiplas threads para buscar Clientes, Contas, Projetos e Movimentos simultaneamente.
*   **Multi-Cliente**: Suporta sincronização de múltiplas contas Omie (diferentes App Keys) para diferentes bancos de dados em uma única execução.
*   **Resiliência a Falhas**:
    *   Tratamento automático de erro **HTTP 425** (Too Early/API Blocked) com espera dinâmica.
    *   Retentativas automáticas (retry) com backoff exponencial.
    *   Recuperação automática de falhas no sync incremental (fallback para completo).
*   **Provisionamento Automático**: Cria automaticamente os bancos de dados e tabelas no PostgreSQL se não existirem.

## 🛠️ Pré-requisitos

*   **Python 3.10+**
*   **PostgreSQL** (local ou remoto)
*   **Credenciais da API Omie** (App Key e App Secret)

## 📦 Instalação

### Opção 1: Instalação Automática (Linux/VPS)

O script `instalar.sh` automatiza todo o processo, criando o ambiente virtual, copiando arquivos para `/opt/omie-sync` e configurando o serviço no systemd para rodar a cada 5 minutos.

```bash
sudo bash instalar.sh
```

### Opção 2: Instalação Manual (Windows/Linux)

1.  Clone este repositório.
2.  Crie um ambiente virtual:
    ```bash
    python3 -m venv venv
    source venv/bin/activate  # Linux/Mac
    venv\Scripts\activate     # Windows
    ```
3.  Instale as dependências:
    ```bash
    pip install psycopg2-binary requests
    ```

## ⚙️ Configuração

A configuração é feita inteiramente via variáveis de ambiente.

1.  Copie o exemplo de configuração:
    ```bash
    cp .env.example .env
    ```
2.  Edite o arquivo `.env` com suas credenciais:

    ```ini
    # Configuração Geral
    DATA_INICIAL=01/01/2025  # Ignora movimentos anteriores a esta data

    # Cliente 1
    CLIENTE_1_NOME=EmpresaExemplo
    CLIENTE_1_OMIE_KEY=sua_app_key_aqui
    CLIENTE_1_OMIE_SECRET=seu_app_secret_aqui
    CLIENTE_1_DB_HOST=localhost
    CLIENTE_1_DB_NAME=banco_empresa
    CLIENTE_1_DB_USER=postgres
    CLIENTE_1_DB_PASS=senha_banco

    # Cliente 2 (opcional)
    # CLIENTE_2_NOME=...
    ```

## 🚀 Como Rodar

### Execução Manual

Para testar ou forçar uma sincronização:

```bash
# Com venv ativado
python3 sync_omie.py
```

### Serviço Automático (Systemd)

Se instalado via `instalar.sh`, o serviço roda automaticamente a cada 5 minutos.

*   **Verificar status do timer:**
    ```bash
    systemctl list-timers omie-sync.timer
    ```
*   **Verificar logs em tempo real:**
    ```bash
    journalctl -u omie-sync.service -f
    ```
*   **Forçar execução imediata do serviço:**
    ```bash
    systemctl start omie-sync.service
    ```

## 📂 Estrutura do Banco de Dados

O script cria automaticamente a tabela `dashboard_financeiro_omie` com as seguintes colunas principais:

*   `id_movimento` (Chave Primária)
*   `valor_liquido`, `valor_titulo`
*   `data_vencimento`, `data_pagamento`, `data_emissao`, `data_competencia`
*   `status`, `categoria_codigo`
*   `nome_cliente`, `nome_projeto`, `nome_conta_corrente`

## 🔍 Como funciona a Lógica de Sync

1.  **Leitura do Estado**: O script verifica o arquivo `sync_state/last_sync_{cliente}.json` para saber quando foi o último sucesso.
2.  **Decisão de Modo**:
    *   **Primeira vez**: Roda em modo **COMPLETO**, baixando tudo a partir da `DATA_INICIAL`.
    *   **Rodadas seguintes**: Roda em modo **INCREMENTAL**, filtrando na API apenas registros alterados desde o último sync (com margem de segurança de 10 minutos).
3.  **Processamento**:
    *   Busca dados na API Omie (paginado).
    *   Transforma e limpa os dados.
    *   Executa **UPSERT** no PostgreSQL (insere novos, atualiza existentes se houver mudança).

## 🐛 Debug e Logs

Os logs são salvos em `logs/sync.log` e também exibidos no console.
Se houver erros de API (como 425 ou 500), o script tenta automaticamente novamente (retry) antes de desistir.

---
**Desenvolvido para automação robusta de dashboards financeiros.**
