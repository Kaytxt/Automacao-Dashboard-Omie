#!/usr/bin/env python3
"""
# =============================================================================
#   Dashboard Financeiro
#
#   A ideia é ler o .env e não precisar mexer em código
#   pra configurar nada. Tudo automático!
#
#   O que eu fiz aqui:
#     1. Uso threads (busca paralela) pra baixar tudo rapidão
#     2. Sincronizo vários clientes ao mesmo tempo se precisar
#     3. Só baixo o que mudou (incremental) pra não sobrecarregar a API
# =============================================================================
"""

import re
import requests
import psycopg2
from psycopg2.extras import execute_values
import time
import logging
import sys
import os
import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, Dict
from concurrent.futures import ThreadPoolExecutor, as_completed

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURAÇÃO DE LOGS (Pra gente saber o que tá acontecendo)
# ─────────────────────────────────────────────────────────────────────────────
LOG_DIR = Path(__file__).parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "sync.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("omie_sync")

# ─────────────────────────────────────────────────────────────────────────────
# LENDO AS VARIÁVEIS DE AMBIENTE (.ENV)
# ─────────────────────────────────────────────────────────────────────────────
ENV_FILE = Path(__file__).parent / ".env"
SYNC_DIR = Path(__file__).parent / "sync_state"


def carregar_env():
    """
    Aqui a gente carrega o arquivo .env na mão mesmo, sem usar bibliotecas extras.
    É bom pra garantir que funciona em qualquer lugar sem instalar muita coisa.
    """
    if not ENV_FILE.exists():
        logger.error(f"Arquivo .env nao encontrado em: {ENV_FILE}")
        logger.error("   Crie o arquivo .env a partir do .env.example")
        sys.exit(1)

    with open(ENV_FILE, "r", encoding="utf-8") as f:
        for linha in f:
            linha = linha.strip()
            if not linha or linha.startswith("#"):
                continue
            if "=" not in linha:
                continue
            chave, _, valor = linha.partition("=")
            chave = chave.strip()
            valor = valor.strip()
            if len(valor) >= 2 and valor[0] == valor[-1] and valor[0] in ('"', "'"):
                valor = valor[1:-1]
            os.environ[chave] = valor


def montar_clientes() -> list:
    """
    Essa função varre as variáveis de ambiente procurando CLIENTE_1_..., CLIENTE_2_...
    e monta uma lista com as credenciais de cada um.
    """
    clientes = []
    n = 1
    while True:
        prefixo = f"CLIENTE_{n}_"
        nome = os.environ.get(f"{prefixo}NOME")
        if not nome:
            break

        omie_key = os.environ.get(f"{prefixo}OMIE_KEY", "")
        omie_secret = os.environ.get(f"{prefixo}OMIE_SECRET", "")
        db_host = os.environ.get(f"{prefixo}DB_HOST", "")
        db_port = int(os.environ.get(f"{prefixo}DB_PORT", "5432"))
        db_name = os.environ.get(f"{prefixo}DB_NAME", "")
        db_user = os.environ.get(f"{prefixo}DB_USER", "postgres")
        db_pass = os.environ.get(f"{prefixo}DB_PASS", "")

        if not omie_key or not omie_secret:
            logger.warning(f"  CLIENTE_{n} ({nome}): faltam credenciais Omie, pulando")
            n += 1
            continue
        if not db_host or not db_name:
            logger.warning(f"  CLIENTE_{n} ({nome}): faltam dados do banco, pulando")
            n += 1
            continue

        clientes.append({
            "nome": nome,
            "omie": {
                "app_key": omie_key,
                "app_secret": omie_secret,
            },
            "banco": {
                "host": db_host,
                "port": db_port,
                "dbname": db_name,
                "user": db_user,
                "password": db_pass,
            },
        })
        n += 1

    return clientes


# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURAÇÕES DA API (ENDPOINTS E LIMITES)
# ─────────────────────────────────────────────────────────────────────────────
OMIE_ENDPOINTS = {
    "movimentos":       "https://app.omie.com.br/api/v1/financas/mf/",
    "clientes":         "https://app.omie.com.br/api/v1/geral/clientes/",
    "contas_correntes": "https://app.omie.com.br/api/v1/geral/contacorrente/",
    "projetos":         "https://app.omie.com.br/api/v1/geral/projetos/",
}

DELAY_ENTRE_REQUESTS = 1.0   # 1 sec de delay para não sobrecarregar a API
REGISTROS_POR_PAGINA = 100   # O máximo que a Omie deixa trazer por vez é 100


# ─────────────────────────────────────────────────────────────────────────────
# CONTROLE DO SYNC INCREMENTAL (PRA NÃO BAIXAR TUDO DE NOVO)
# ─────────────────────────────────────────────────────────────────────────────

def _sync_file(nome_cliente: str) -> Path:
    """Devolve onde fica o arquivinho JSON que guarda a data do ultimo sync."""
    SYNC_DIR.mkdir(exist_ok=True)
    # Sanitiza nome para usar como arquivo
    safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in nome_cliente)
    return SYNC_DIR / f"last_sync_{safe}.json"


def get_last_sync(nome_cliente: str) -> Optional[dict]:
    """
    Tenta ler quando foi a última vez que rodou com sucesso.
    Se não achar o arquivo, retorna None para saber que é a primeira vez.
    """
    f = _sync_file(nome_cliente)
    if not f.exists():
        return None
    try:
        with open(f, "r") as fh:
            return json.load(fh)
    except (json.JSONDecodeError, OSError):
        return None


def save_last_sync(nome_cliente: str, dt: datetime):
    """Salva a data/hora atual no JSON pra gente saber depois."""
    f = _sync_file(nome_cliente)
    data = {
        "data": dt.strftime("%d/%m/%Y"),
        "hora": dt.strftime("%H:%M:%S"),
        "iso": dt.isoformat(),
    }
    with open(f, "w") as fh:
        json.dump(data, fh, indent=2)


# ─────────────────────────────────────────────────────────────────────────────
# FUNÇÕES QUE FALAM COM A OMIE
# ─────────────────────────────────────────────────────────────────────────────

def _extrair_wait_time(resp) -> int:
    """Se tomar bloqueio 425, a Omie diz quantos segundos esperar. Aqui eu pego esse número."""
    try:
        body = resp.json()
        msg = body.get("faultstring", "")
        match = re.search(r"(\d+)\s*segundos", msg)
        if match:
            return int(match.group(1))
    except Exception:
        pass
    return 300  # fallback: 5 minutos


def omie_request(endpoint: str, call: str, params: dict, creds: dict) -> dict:
    """Faz o POST na API. Se der erro, tenta de novo (retry) até 5 vezes."""
    payload = {
        "call": call,
        "app_key": creds["app_key"],
        "app_secret": creds["app_secret"],
        "param": [params],
    }

    for tentativa in range(5):
        try:
            resp = requests.post(
                endpoint, json=payload,
                headers={"Content-Type": "application/json"},
                timeout=120,
            )
            resp.raise_for_status()
            return resp.json()

        except requests.exceptions.HTTPError:
            if resp.status_code == 425:
                wait = _extrair_wait_time(resp) + 5
                logger.warning(f"  API bloqueada (425), aguardando {wait}s...")
                time.sleep(wait)
                continue
            elif resp.status_code in (429, 500) and tentativa < 4:
                wait = (tentativa + 1) * 5
                logger.warning(f"  Erro {resp.status_code}, retry em {wait}s...")
                time.sleep(wait)
                continue
            logger.error(f"  Erro HTTP {resp.status_code}: {resp.text[:300]}")
            raise

        except requests.exceptions.RequestException as e:
            if tentativa < 4:
                logger.warning(f"  Erro conexão (tentativa {tentativa+1}): {e}")
                time.sleep(3)
                continue
            raise


def buscar_paginado(endpoint: str, call: str, creds: dict,
                    key_pagina: str, key_registros: str,
                    key_lista: str, extra_params: dict = None,
                    silent: bool = False, delay: float = None) -> list:
    """Pede pagina por pagina ate acabar"""
    todos = []
    pagina = 1
    delay = delay if delay is not None else DELAY_ENTRE_REQUESTS
    t0 = time.time()

    while True:
        params = {key_pagina: pagina, key_registros: REGISTROS_POR_PAGINA}
        if extra_params:
            params.update(extra_params)
        data = omie_request(endpoint, call, params, creds)

        registros = data.get(key_lista, [])
        todos.extend(registros)

        total_pag = data.get("total_de_paginas", data.get("nTotPaginas", 1))
        total_reg = data.get("total_de_registros", data.get("nTotRegistros", 0))

        if silent:
            # Na primeira página, estima tempo e exibe resumo
            if pagina == 1 and total_pag > 1:
                tempo_pag = time.time() - t0
                est = tempo_pag * total_pag + delay * (total_pag - 1)
                logger.info(f"    {call}: {total_reg} registros em {total_pag} páginas "
                             f"(tempo estimado: ~{est:.0f}s)")
        else:
            logger.info(f"    {call}: pag {pagina}/{total_pag} "
                         f"({len(todos)}/{total_reg})")

        if pagina >= total_pag:
            break
        pagina += 1
        time.sleep(delay)

    if silent and total_pag > 1:
        dt = time.time() - t0
        logger.info(f"    {call}: concluído em {dt:.1f}s ({len(todos)} registros)")

    return todos


# ─────────────────────────────────────────────────────────────────────────────
# MÉTODOS ESPECÍFICOS DE CADA TIPO DE DADO
# ─────────────────────────────────────────────────────────────────────────────

def buscar_movimentos(creds: dict, filtro_incremental: dict = None) -> list:
    """
    Pega os movimentos financeiros.
    Filtro incremental caso tenha alguma alteração
    """
    if filtro_incremental:
        logger.info(f"  Buscando movimentos (incremental desde "
                     f"{filtro_incremental.get('dDtAltDe', '?')})...")
    else:
        logger.info("  Buscando movimentos financeiros (sync completo)...")

    return buscar_paginado(
        OMIE_ENDPOINTS["movimentos"], "ListarMovimentos", creds,
        "nPagina", "nRegPorPagina", "movimentos",
        extra_params=filtro_incremental, silent=True, delay=0.3)


def buscar_clientes(creds: dict) -> dict:
    logger.info("  Buscando clientes...")
    registros = buscar_paginado(
        OMIE_ENDPOINTS["clientes"], "ListarClientes", creds,
        "pagina", "registros_por_pagina", "clientes_cadastro")

    resultado = {}
    for c in registros:
        cod = c.get("codigo_cliente_omie")
        if cod:
            resultado[cod] = {
                "nome": c.get("razao_social") or c.get("nome_fantasia", ""),
                "documento": c.get("cnpj_cpf", ""),
            }
    logger.info(f"    -> {len(resultado)} clientes")
    return resultado


def buscar_contas_correntes(creds: dict) -> dict:
    logger.info("  Buscando contas correntes...")
    registros = buscar_paginado(
        OMIE_ENDPOINTS["contas_correntes"], "ListarContasCorrentes", creds,
        "pagina", "registros_por_pagina", "ListarContasCorrentes")

    resultado = {}
    for cc in registros:
        cod = cc.get("nCodCC")
        if cod:
            resultado[cod] = cc.get("descricao", "")
    logger.info(f"    -> {len(resultado)} contas correntes")
    return resultado


def buscar_projetos(creds: dict) -> dict:
    logger.info("  Buscando projetos...")
    registros = buscar_paginado(
        OMIE_ENDPOINTS["projetos"], "ListarProjetos", creds,
        "pagina", "registros_por_pagina", "cadastro")

    resultado = {}
    for p in registros:
        cod = p.get("codigo")
        if cod:
            resultado[cod] = p.get("nome", "")
    logger.info(f"    -> {len(resultado)} projetos")
    return resultado


# ─────────────────────────────────────────────────────────────────────────────
# RODAR TUDO AO MESMO TEMPO (THREADS)
# ─────────────────────────────────────────────────────────────────────────────

def buscar_dados_paralelo(creds: dict, filtro_incremental: dict = None) -> tuple:
    """
    Lança 4 buscas ao mesmo tempo: clientes, contas, projetos e movimentos.
    Isso faz o script rodar muito mais rápido do que esperar um por um.
    """
    resultados = {}
    erros = []

    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="omie") as pool:
        futures = {
            pool.submit(buscar_clientes, creds): "clientes",
            pool.submit(buscar_contas_correntes, creds): "contas",
            pool.submit(buscar_projetos, creds): "projetos",
            pool.submit(buscar_movimentos, creds, filtro_incremental): "movimentos",
        }

        for future in as_completed(futures):
            nome_task = futures[future]
            try:
                resultados[nome_task] = future.result()
            except Exception as e:
                erros.append(f"{nome_task}: {e}")
                resultados[nome_task] = {} if nome_task != "movimentos" else []

    if erros:
        for err in erros:
            logger.error(f"  Erro na busca paralela - {err}")

    return (
        resultados["clientes"],
        resultados["contas"],
        resultados["projetos"],
        resultados["movimentos"],
    )


# ─────────────────────────────────────────────────────────────────────────────
# TRANSFORMAÇÃO DE DADOS (ARRUMANDO A BAGUNÇA)
# ─────────────────────────────────────────────────────────────────────────────

def parse_data(s: str):
    """Transforma string de data (DD/MM/YYYY) para objeto Date do Python."""
    if not s or not s.strip():
        return None
    try:
        return datetime.strptime(s.strip(), "%d/%m/%Y").date()
    except ValueError:
        return None


def tipo_movimento(grupo: str) -> str:
    return {"CONTA_A_PAGAR": "PAGAR", "CONTA_A_RECEBER": "RECEBER"}.get(
        grupo, (grupo or "OUTRO")[:10])


def transformar(movimentos: list, clientes: dict,
                contas: dict, projetos: dict,
                data_minima: str = None) -> list:
    """
    Recebe os dados crus da Omie e transforma em tuplas pro banco de dados.
    Também faz uma limpeza: remove duplicatas e filtra por data.
    """
    dt_min = None
    if data_minima:
        try:
            dt_min = datetime.strptime(data_minima, "%d/%m/%Y").date()
        except ValueError:
            logger.warning(f"    Data minima invalida: {data_minima}, ignorando filtro")

    por_id = {}
    agora = datetime.now()
    descartados_data = 0

    for mov in movimentos:
        det = mov.get("detalhes", {})
        res = mov.get("resumo", {})

        id_mov = det.get("nCodTitulo")
        if not id_mov:
            continue

        # Filtro por data
        if dt_min:
            data_ref = parse_data(det.get("dDtRegistro")) or parse_data(det.get("dDtEmissao"))
            if data_ref and data_ref < dt_min:
                descartados_data += 1
                continue

        id_cli = det.get("nCodCliente")
        id_cc = det.get("nCodCC")
        id_proj = det.get("nCodProjeto")

        info_cli = clientes.get(id_cli, {})
        doc = det.get("cCPFCNPJCliente", "") or info_cli.get("documento", "")

        row = (
            id_mov,
            id_cli,
            id_cc,
            id_proj,
            info_cli.get("nome", ""),
            doc[:20] if doc else None,
            contas.get(id_cc, ""),
            projetos.get(id_proj, "") if id_proj else None,
            det.get("cNumDocFiscal", ""),
            tipo_movimento(det.get("cGrupo", "")),
            det.get("cStatus", ""),
            det.get("cCodCateg", ""),
            res.get("nValLiquido"),
            det.get("nValorTitulo"),
            parse_data(det.get("dDtVenc")),
            parse_data(det.get("dDtPagamento")),
            parse_data(det.get("dDtEmissao")),
            parse_data(det.get("dDtRegistro")),
            agora,
            agora,
        )

        if id_mov not in por_id:
            por_id[id_mov] = row
        else:
            existente = por_id[id_mov]
            dt_pag_novo = row[15]
            dt_pag_exist = existente[15]
            dt_reg_novo = row[17]
            dt_reg_exist = existente[17]

            substituir = False
            if dt_pag_novo and dt_pag_exist:
                substituir = dt_pag_novo > dt_pag_exist
            elif dt_pag_novo and not dt_pag_exist:
                substituir = True
            elif not dt_pag_novo and not dt_pag_exist:
                if dt_reg_novo and dt_reg_exist:
                    substituir = dt_reg_novo > dt_reg_exist

            if substituir:
                por_id[id_mov] = row

    rows = list(por_id.values())
    descartados_dup = len(movimentos) - descartados_data - len(por_id)
    partes = [f"{len(rows)} movimentos unicos"]
    if descartados_data > 0:
        partes.append(f"{descartados_data} anteriores a {data_minima}")
    if descartados_dup > 0:
        partes.append(f"{descartados_dup} duplicados")
    logger.info(f"    -> {' | '.join(partes)}")
    return rows


# ─────────────────────────────────────────────────────────────────────────────
# BANCO DE DADOS (POSTGRESQL)
# ─────────────────────────────────────────────────────────────────────────────

def get_conn(cfg: dict):
    return psycopg2.connect(
        host=cfg["host"], port=cfg["port"], dbname=cfg["dbname"],
        user=cfg["user"], password=cfg["password"], connect_timeout=30)


def criar_tabela(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS dashboard_financeiro_omie (
                id_movimento BIGINT PRIMARY KEY,
                id_cliente BIGINT,
                id_conta_corrente BIGINT,
                id_projeto BIGINT,
                nome_cliente TEXT,
                documento_cliente VARCHAR(20),
                nome_conta_corrente TEXT,
                nome_projeto TEXT,
                numero_documento TEXT,
                tipo_movimento VARCHAR(10),
                status VARCHAR(20),
                categoria_codigo VARCHAR(20),
                valor_liquido NUMERIC(15, 2),
                valor_titulo NUMERIC(15, 2),
                data_vencimento DATE,
                data_pagamento DATE,
                data_emissao DATE,
                data_competencia DATE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_cliente ON dashboard_financeiro_omie(id_cliente);
            CREATE INDEX IF NOT EXISTS idx_data_venc ON dashboard_financeiro_omie(data_vencimento);
            CREATE INDEX IF NOT EXISTS idx_tipo_mov ON dashboard_financeiro_omie(tipo_movimento);
            CREATE INDEX IF NOT EXISTS idx_status ON dashboard_financeiro_omie(status);
            CREATE INDEX IF NOT EXISTS idx_categoria ON dashboard_financeiro_omie(categoria_codigo);
        """)
    conn.commit()


def upsert(conn, rows: list):
    """
    UPSERT = UPDATE + INSERT.
    Se o registro já existe, atualiza. Se não existe, cria novo.
    Isso evita duplicidade no banco.
    """
    if not rows:
        logger.warning("  Nenhum registro para gravar")
        return

    sql = """
        INSERT INTO dashboard_financeiro_omie (
            id_movimento, id_cliente, id_conta_corrente, id_projeto,
            nome_cliente, documento_cliente, nome_conta_corrente, nome_projeto,
            numero_documento, tipo_movimento, status, categoria_codigo,
            valor_liquido, valor_titulo,
            data_vencimento, data_pagamento, data_emissao, data_competencia,
            created_at, updated_at
        ) VALUES %s
        ON CONFLICT (id_movimento) DO UPDATE SET
            id_cliente          = EXCLUDED.id_cliente,
            id_conta_corrente   = EXCLUDED.id_conta_corrente,
            id_projeto          = EXCLUDED.id_projeto,
            nome_cliente        = EXCLUDED.nome_cliente,
            documento_cliente   = EXCLUDED.documento_cliente,
            nome_conta_corrente = EXCLUDED.nome_conta_corrente,
            nome_projeto        = EXCLUDED.nome_projeto,
            numero_documento    = EXCLUDED.numero_documento,
            tipo_movimento      = EXCLUDED.tipo_movimento,
            status              = EXCLUDED.status,
            categoria_codigo    = EXCLUDED.categoria_codigo,
            valor_liquido       = EXCLUDED.valor_liquido,
            valor_titulo        = EXCLUDED.valor_titulo,
            data_vencimento     = EXCLUDED.data_vencimento,
            data_pagamento      = EXCLUDED.data_pagamento,
            data_emissao        = EXCLUDED.data_emissao,
            data_competencia    = EXCLUDED.data_competencia,
            updated_at          = EXCLUDED.updated_at
        WHERE
            dashboard_financeiro_omie.status          IS DISTINCT FROM EXCLUDED.status
         OR dashboard_financeiro_omie.valor_liquido   IS DISTINCT FROM EXCLUDED.valor_liquido
         OR dashboard_financeiro_omie.valor_titulo    IS DISTINCT FROM EXCLUDED.valor_titulo
         OR dashboard_financeiro_omie.data_vencimento IS DISTINCT FROM EXCLUDED.data_vencimento
         OR dashboard_financeiro_omie.data_pagamento  IS DISTINCT FROM EXCLUDED.data_pagamento
         OR dashboard_financeiro_omie.data_emissao    IS DISTINCT FROM EXCLUDED.data_emissao
         OR dashboard_financeiro_omie.data_competencia IS DISTINCT FROM EXCLUDED.data_competencia
         OR dashboard_financeiro_omie.nome_cliente    IS DISTINCT FROM EXCLUDED.nome_cliente
         OR dashboard_financeiro_omie.documento_cliente IS DISTINCT FROM EXCLUDED.documento_cliente
         OR dashboard_financeiro_omie.nome_conta_corrente IS DISTINCT FROM EXCLUDED.nome_conta_corrente
         OR dashboard_financeiro_omie.nome_projeto    IS DISTINCT FROM EXCLUDED.nome_projeto
         OR dashboard_financeiro_omie.numero_documento IS DISTINCT FROM EXCLUDED.numero_documento
         OR dashboard_financeiro_omie.tipo_movimento  IS DISTINCT FROM EXCLUDED.tipo_movimento
         OR dashboard_financeiro_omie.categoria_codigo IS DISTINCT FROM EXCLUDED.categoria_codigo;
    """

    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dashboard_financeiro_omie")
        antes = cur.fetchone()[0]

        BATCH = 1000
        for i in range(0, len(rows), BATCH):
            execute_values(cur, sql, rows[i:i+BATCH], page_size=BATCH)
        conn.commit()

        cur.execute("SELECT COUNT(*) FROM dashboard_financeiro_omie")
        depois = cur.fetchone()[0]

    novos = depois - antes
    logger.info(f"    -> Banco: {antes} -> {depois} registros (+{novos} novos)")


# ─────────────────────────────────────────────────────────────────────────────
# PROVISIONAMENTO (CRIAR BANCOS E TABELAS SOZINHO)
# ─────────────────────────────────────────────────────────────────────────────

def criar_database(db: dict) -> bool:
    """
    Conecta no banco 'postgres' (o padrão) pra criar o banco do cliente.
    """
    conn = psycopg2.connect(
        host=db["host"], port=db["port"], dbname="postgres",
        user=db["user"], password=db["password"], connect_timeout=30)
    conn.autocommit = True

    try:
        with conn.cursor() as cur:
            # Verifica se o database já existe
            cur.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s;",
                (db["dbname"],)
            )
            if cur.fetchone():
                return False

            # Cria o database (com aspas duplas para nomes com espaços/acentos)
            cur.execute(
                f'CREATE DATABASE "{db["dbname"]}";'
            )
            return True
    finally:
        conn.close()


def provisionar_bancos(clientes: list):
    """
    Passa por cada cliente e garante que o banco e a tabela existem.
    Se não existirem, cria na hora.
    """
    logger.info(f"\n{'─'*60}")
    logger.info("  PROVISIONAMENTO: verificando databases e tabelas...")
    logger.info(f"{'─'*60}")

    for cfg in clientes:
        nome = cfg["nome"]
        db = cfg["banco"]
        try:
            # Passo 1: Criar database se não existir
            db_criado = criar_database(db)
            if db_criado:
                logger.info(f"  ✔ {nome}: database '{db['dbname']}' CRIADO com sucesso")
            else:
                logger.info(f"  ✔ {nome}: database '{db['dbname']}' já existe")

            # Passo 2: Criar tabela se não existir
            conn = get_conn(db)
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT EXISTS (
                            SELECT FROM information_schema.tables
                            WHERE table_name = 'dashboard_financeiro_omie'
                        );
                    """)
                    tabela_existe = cur.fetchone()[0]

                if tabela_existe:
                    logger.info(f"  ✔ {nome}: tabela já existe em '{db['dbname']}'")
                else:
                    criar_tabela(conn)
                    logger.info(f"  ✔ {nome}: tabela CRIADA com sucesso em '{db['dbname']}'")
            finally:
                conn.close()

        except Exception as e:
            logger.error(f"  ✘ {nome}: erro ao provisionar '{db['dbname']}': {e}")

    logger.info(f"{'─'*60}\n")


# ─────────────────────────────────────────────────────────────────────────────
# SINCRONIZAÇÃO (A HORA DA VERDADE)
# ─────────────────────────────────────────────────────────────────────────────

def sincronizar_cliente(config: dict, data_inicial: str):
    nome = config["nome"]
    creds = config["omie"]
    db = config["banco"]

    logger.info(f"\n{'='*60}")
    logger.info(f"  SINCRONIZANDO: {nome}")

    t0 = time.time()
    sync_inicio = datetime.now()

    try:
        # ── Decidir se vai buscar tudo ou só o que mudou ──
        last_sync = get_last_sync(nome)
        filtro_incremental = None

        if last_sync:
            # Sync incremental: buscar apenas movimentos alterados
            # Dou uma folga de 10 min pra trás pra garantir que não perdi nada
            try:
                dt_last = datetime.fromisoformat(last_sync["iso"])
                dt_margin = dt_last - timedelta(minutes=10)
                filtro_incremental = {
                    "dDtAltDe": dt_margin.strftime("%d/%m/%Y"),
                    "dDtAltAte": (sync_inicio + timedelta(days=1)).strftime("%d/%m/%Y"), # Até amanhã para garantir
                }
                logger.info(f"  Modo: INCREMENTAL ({filtro_incremental['dDtAltDe']} a {filtro_incremental['dDtAltAte']})")
            except (KeyError, ValueError):
                logger.warning("  Arquivo de sync corrompido, fazendo sync completo")
                filtro_incremental = None
        
        if not filtro_incremental:
            logger.info(f"  Modo: COMPLETO (filtro: movimentos a partir de {data_inicial})")

        # ── Buscar dados em paralelo (várias threads) ──
        try:
            clientes, contas, projetos, movimentos = buscar_dados_paralelo(
                creds, filtro_incremental)
        except Exception as e:
            if filtro_incremental:
                logger.warning(f"  Sync incremental falhou ({e}), tentando sync completo...")
                filtro_incremental = None
                clientes, contas, projetos, movimentos = buscar_dados_paralelo(
                    creds, None)
            else:
                raise

        rows = transformar(movimentos, clientes, contas, projetos,
                           data_minima=data_inicial)

        logger.info(f"  Conectando ao banco {db['dbname']}...")
        conn = get_conn(db)
        try:
            criar_tabela(conn)
            upsert(conn, rows)
        finally:
            conn.close()

        # Salva o horário pra próxima vez ser incremental
        save_last_sync(nome, sync_inicio)

        dt = time.time() - t0
        logger.info(f"  ✔ {nome} concluido em {dt:.1f}s")

    except Exception as e:
        dt = time.time() - t0
        logger.error(f"  ✘ ERRO em {nome} apos {dt:.1f}s: {e}", exc_info=True)


def executar():
    carregar_env()

    data_inicial = os.environ.get("DATA_INICIAL", "01/01/2025")
    clientes = montar_clientes()

    if not clientes:
        logger.error("Nenhum cliente configurado no .env!")
        logger.error("   Adicione pelo menos CLIENTE_1_NOME, CLIENTE_1_OMIE_KEY, etc.")
        sys.exit(1)

    # Cria o banco e tabela se for cliente novo
    provisionar_bancos(clientes)

    logger.info(f"\n{'#'*60}")
    logger.info(f"  SYNC OMIE - {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}")
    logger.info(f"  Clientes: {len(clientes)}")
    logger.info(f"  Data minima: {data_inicial}")
    logger.info(f"{'#'*60}")

    t0 = time.time()

    # ── Sincronizar clientes UM POR VEZ ──
    # Pra não travar tudo e não ser bloqueado por excesso de conexões
    for cfg in clientes:
        sincronizar_cliente(cfg, data_inicial)

    logger.info(f"\n{'#'*60}")
    logger.info(f"  FINALIZADO em {time.time()-t0:.1f}s")
    logger.info(f"{'#'*60}\n")


if __name__ == "__main__":
    executar()