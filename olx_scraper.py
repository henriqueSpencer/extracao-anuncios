"""
OLX Scraper — Apartamentos a venda em Natal-RN.

Coleta dados da listagem de busca da OLX a partir do JSON embutido na pagina:
streaming do Next.js (self.__next_f.push, observado em dezembro/2026) ou, no
formato antigo, <script id="__NEXT_DATA__">. A OLX pode alterar chaves internas
sem aviso; se nada for coletado, o script encerra com erro e preserva o CSV.

Etapa 2 (enriquecimento): visita a pagina individual de cada anuncio para
extrair descricao, CEP, coordenadas e dados adicionais. Usa ViaCEP para
logradouro e Nominatim/OpenStreetMap para lat/lng a partir do CEP.

Modo incremental (padrao): le o CSV existente, coleta apenas anuncios novos
e enriquece apenas os que ainda nao tem dados detalhados.

Coleta interrompida (bloqueio, queda): fica um arquivo '<csv>.incompleto' e a
proxima execucao passa pelas paginas ja conhecidas ate completar o que faltou.

Precos: quando um anuncio conhecido reaparece com outro preco, o CSV e atualizado
e a mudanca vai para '<csv>-historico-precos.csv'.

Uso rapido:
    python olx_scraper.py                                  # todos de Natal-RN
    python olx_scraper.py --neighborhood "Lagoa Nova"      # filtra por bairro
    python olx_scraper.py --full                           # coleta do zero
    python olx_scraper.py --skip-enrich                    # so listagem
    python olx_scraper.py --max-pages 2                    # teste rapido
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import aiohttp
import pandas as pd
import requests
from bs4 import BeautifulSoup

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

DEFAULT_URL = (
    "https://www.olx.com.br/imoveis/venda/apartamentos/"
    "estado-rn/rio-grande-do-norte/natal?sf=1"
)

USER_AGENTS = [
    (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/123.0.0.0 Safari/537.36"
    ),
    (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) "
        "Gecko/20100101 Firefox/125.0"
    ),
    (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) "
        "Version/17.4 Safari/605.1.15"
    ),
    (
        "Mozilla/5.0 (X11; Linux x86_64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
]

BASE_HEADERS = {
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

PROPERTY_COLUMNS = [
    "category",
    "real_estate_type",
    "condominio",
    "iptu",
    "size",
    "rooms",
    "bathrooms",
    "garage_spaces",
    "re_features",
    "re_complex_features",
]

# Colunas do CSV final — listagem + enriquecimento
CSV_COLUMNS = [
    "listId",
    "title",
    "price",
    "oldPrice",
    "preco_m2",
    "isoDate",
    "dateDisplay",
    "origListTime",
    "neighborhood",
    "city",
    "uf",
    "ddd",
    "real_estate_type",
    "category",
    "rooms",
    "bathrooms",
    "garage_spaces",
    "size",
    "size_m2",
    "condominio",
    "iptu",
    "re_features",
    "re_complex_features",
    # --- Colunas de enriquecimento ---
    "description",
    "zipcode",
    "address",
    "latitude",
    "longitude",
    "re_types",
    "userName",
    "diretoComProprietario",
    "professionalAd",
    "imageCount",
    "url",
]

# Ritmo da coleta: devagar de proposito, para nao sobrecarregar o site
PAGE_DELAY = 10.0              # segundos entre paginas da listagem (+ jitter)
DETAIL_DELAY = (5.0, 10.0)     # segundos entre paginas individuais (min, max)
BLOCK_WAIT = 60.0              # 1a espera apos HTTP 403/429; dobra a cada vez
MAX_CONSECUTIVE_BLOCKS = 3     # paginas individuais bloqueadas ate desistir

MAX_LISTING_PAGES = 100        # limite padrao de paginas da listagem

TZ_RECIFE = ZoneInfo("America/Recife")

logger = logging.getLogger("olx_scraper")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _extract_number(value: str | None) -> float | None:
    """Extrai valor numerico de strings como 'R$ 903.000', '55m2', '1.200'."""
    if not value:
        return None
    cleaned = re.sub(r"[^\d.,]", "", str(value))
    cleaned = cleaned.replace(".", "").replace(",", ".")
    try:
        return float(cleaned)
    except ValueError:
        return None


def _random_headers() -> dict:
    """Retorna headers com User-Agent aleatorio."""
    headers = dict(BASE_HEADERS)
    headers["User-Agent"] = random.choice(USER_AGENTS)
    return headers


def _sleep_with_jitter(base_delay: float) -> None:
    """Dorme base_delay + jitter aleatorio (0 a 1.5s) para parecer humano."""
    jitter = random.uniform(0, 1.5)
    total = base_delay + jitter
    logger.debug("Aguardando %.1fs (delay=%.1f + jitter=%.1f)", total, base_delay, jitter)
    time.sleep(total)


def _fetch_with_retry(
    url: str,
    session: requests.Session,
    *,
    delay: float = 3.0,
    max_retries: int = 3,
) -> requests.Response | None:
    """GET com retry, backoff e tratamento de 429/403."""
    for attempt in range(1, max_retries + 1):
        try:
            headers = _random_headers()
            resp = session.get(url, headers=headers, timeout=30)

            if resp.status_code in (429, 403):
                if attempt == max_retries:
                    break
                wait = BLOCK_WAIT * (2 ** (attempt - 1)) + random.uniform(1, 5)
                logger.warning(
                    "HTTP %d em %s — bloqueado. Aguardando %.1fs (%d/%d).",
                    resp.status_code,
                    url[:80],
                    wait,
                    attempt,
                    max_retries,
                )
                time.sleep(wait)
                continue

            resp.raise_for_status()
            return resp
        except requests.RequestException as exc:
            wait = delay * (2 ** (attempt - 1))
            logger.warning(
                "Tentativa %d/%d falhou para %s: %s — aguardando %.1fs",
                attempt,
                max_retries,
                url[:80],
                exc,
                wait,
            )
            time.sleep(wait)

    logger.error("Falha ao baixar %s apos %d tentativas.", url[:80], max_retries)
    return None


def _parse_properties(properties: list[dict] | None) -> dict:
    """Transforma a lista de properties [{name, label, value}, ...] em dict."""
    result: dict = {col: None for col in PROPERTY_COLUMNS}
    if not properties:
        return result
    for prop in properties:
        name = prop.get("name")
        if name in result:
            result[name] = prop.get("value")
    return result


def _ad_timestamp(ad: dict) -> int | None:
    """Data do anuncio (epoch). 'origListTime' foi trocado por 'date' em 2026.

    Atencao: 'date' e a data exibida na listagem e muda quando o anuncio e
    renovado; nao e necessariamente a data da primeira publicacao.
    """
    ts = ad.get("origListTime")
    return ts if ts is not None else ad.get("date")


def _parse_ad(ad: dict, target_year: int) -> dict | None:
    """Converte um anuncio bruto do JSON da listagem em dict normalizado."""
    list_id = ad.get("listId")
    if list_id is None:
        return None  # banner

    orig_ts = _ad_timestamp(ad)
    if orig_ts is None:
        logger.debug("Anuncio %s sem data — ignorado.", list_id)
        return None

    dt_utc = datetime.fromtimestamp(orig_ts, tz=timezone.utc)
    if dt_utc.year != target_year:
        return None

    dt_recife = dt_utc.astimezone(TZ_RECIFE)

    location = ad.get("locationDetails") or {}
    user_info = ad.get("user") or {}
    professional = ad.get("professionalAd", True)

    props = _parse_properties(ad.get("properties"))

    return {
        "listId": list_id,
        "title": ad.get("subject"),
        "price": ad.get("priceValue"),
        "oldPrice": ad.get("oldPrice"),
        "isoDate": dt_utc.isoformat(),
        "dateDisplay": dt_recife.strftime("%d/%m/%Y %H:%M:%S"),
        "origListTime": orig_ts,
        "neighborhood": location.get("neighbourhood"),
        "city": location.get("municipality"),
        "uf": location.get("uf"),
        "ddd": location.get("ddd"),
        **props,
        "userName": user_info.get("name"),
        "diretoComProprietario": "Sim" if not professional else "Nao",
        "professionalAd": professional,
        "imageCount": ad.get("imageCount"),
        "url": ad.get("url"),
    }


def _load_existing_csv(path: str) -> tuple[pd.DataFrame, set[int]]:
    """Carrega CSV existente e retorna (DataFrame, set de listIds conhecidos)."""
    csv_path = Path(path)
    if not csv_path.exists():
        logger.info("CSV '%s' nao encontrado — coleta completa.", path)
        return pd.DataFrame(columns=CSV_COLUMNS), set()

    try:
        df = pd.read_csv(csv_path, encoding="utf-8-sig", dtype={"zipcode": str})
        known_ids = set(df["listId"].dropna().astype(int))
        logger.info(
            "CSV existente carregado: %d registros, %d IDs unicos.",
            len(df),
            len(known_ids),
        )
        return df, known_ids
    except Exception as exc:
        logger.warning("Erro ao ler CSV existente: %s — coleta completa.", exc)
        return pd.DataFrame(columns=CSV_COLUMNS), set()


# ---------------------------------------------------------------------------
# Fetch & parse — listagem
# ---------------------------------------------------------------------------


def _fetch_listing_page(
    page: int,
    session: requests.Session,
    base_url: str,
    *,
    cache_dir: Path | None = None,
    use_cache: bool = False,
    delay: float = PAGE_DELAY,
) -> str:
    """Baixa (ou le do cache) o HTML de uma pagina da listagem."""
    cache_file = cache_dir / f"page_{page}.html" if cache_dir else None

    if use_cache and cache_file and cache_file.exists():
        logger.debug("Cache hit: %s", cache_file)
        return cache_file.read_text(encoding="utf-8")

    sep = "&" if "?" in base_url else "?"
    url = base_url if page <= 1 else f"{base_url}{sep}o={page}"
    logger.info("Baixando pagina %d — %s", page, url)

    resp = _fetch_with_retry(url, session, delay=delay)
    if resp is None:
        raise RuntimeError(f"Falha ao baixar pagina {page}.")

    html = resp.text

    if cache_dir:
        cache_dir.mkdir(parents=True, exist_ok=True)
        cache_file.write_text(html, encoding="utf-8")  # type: ignore[union-attr]
        logger.debug("Pagina %d salva em %s", page, cache_file)

    return html


def _extract_ads_from_stream(html: str) -> list[dict]:
    """Extrai anuncios do streaming do Next.js (self.__next_f.push)."""
    chunks = re.findall(
        r'self\.__next_f\.push\(\[1,("(?:\\.|[^"\\])*")\]\)', html
    )
    try:
        buffer = "".join(json.loads(c) for c in chunks)
    except json.JSONDecodeError as exc:
        logger.error("Erro ao decodificar self.__next_f: %s", exc)
        return []

    decoder = json.JSONDecoder()
    for match in re.finditer(r'"ads":(?=\[)', buffer):
        try:
            ads, _ = decoder.raw_decode(buffer, match.end())
        except json.JSONDecodeError:
            continue
        ads = [ad for ad in ads if isinstance(ad, dict)]
        if any(ad.get("listId") is not None for ad in ads):
            return ads
    return []


def _extract_ads_from_html(html: str) -> list[dict]:
    """Extrai a lista de anuncios do HTML (formato antigo ou atual)."""
    script_tag = BeautifulSoup(html, "html.parser").find("script", id="__NEXT_DATA__")
    if script_tag and script_tag.string:
        try:
            ads = json.loads(script_tag.string)["props"]["pageProps"]["ads"]
            if isinstance(ads, list):
                return ads
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            logger.warning("__NEXT_DATA__ em formato inesperado: %s", exc)

    ads = _extract_ads_from_stream(html)
    if not ads:
        logger.warning(
            "Nenhum anuncio encontrado no HTML — bloqueio ou mudanca na estrutura do site."
        )
    return ads


# ---------------------------------------------------------------------------
# Enriquecimento — pagina individual de cada anuncio
# ---------------------------------------------------------------------------


def _parse_ad_detail_html(html: str, url: str) -> dict | None:
    """Extrai dados detalhados do HTML da pagina individual do anuncio."""
    soup = BeautifulSoup(html, "html.parser")

    init_tag = soup.find("script", id="initial-data")
    if not init_tag:
        logger.warning("Tag initial-data nao encontrada em %s", url[:80])
        return None

    raw_json = init_tag.get("data-json", "")
    if not raw_json:
        logger.warning("Atributo data-json vazio em %s", url[:80])
        return None

    try:
        data = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        logger.error("Erro JSON em initial-data de %s: %s", url[:80], exc)
        return None

    ad = data.get("ad")
    if not ad:
        logger.warning("Chave 'ad' nao encontrada no initial-data de %s", url[:80])
        return None

    location = ad.get("location") or {}

    # Descricao (HTML com <br>, converter para texto)
    description_raw = ad.get("body") or ad.get("description") or ""
    description = re.sub(r"<br\s*/?>", "\n", description_raw)
    description = re.sub(r"<[^>]+>", "", description).strip()

    # Properties detalhadas
    props = ad.get("properties") or []
    re_types = None
    for p in props:
        if p.get("name") == "re_types":
            re_types = p.get("value")

    lat = location.get("mapLati") or 0
    lng = location.get("mapLong") or 0

    return {
        "description": description,
        "zipcode": location.get("zipcode"),
        "address": location.get("address"),
        "latitude": lat if lat != 0 else None,
        "longitude": lng if lng != 0 else None,
        "re_types": re_types,
    }


_consecutive_blocks = 0


async def _async_fetch(
    aio_session: aiohttp.ClientSession,
    url: str,
    semaphore: asyncio.Semaphore,
    *,
    max_retries: int = 3,
) -> str | None:
    """Fetch async com semaforo, retry e backoff.

    O semaforo controla concorrencia; ha uma pausa de DETAIL_DELAY antes de cada
    pagina. Apos MAX_CONSECUTIVE_BLOCKS paginas bloqueadas, para de acessar o site.
    """
    global _consecutive_blocks
    async with semaphore:
        if _consecutive_blocks >= MAX_CONSECUTIVE_BLOCKS:
            return None
        await asyncio.sleep(random.uniform(*DETAIL_DELAY))

        for attempt in range(1, max_retries + 1):
            try:
                headers = _random_headers()
                async with aio_session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    # 410 Gone / 404 = anuncio removido — nao fazer retry
                    if resp.status in (410, 404):
                        logger.debug("HTTP %d em %s — anuncio removido.", resp.status, url[:80])
                        return "__GONE__"
                    if resp.status in (429, 403):
                        _consecutive_blocks += 1
                        wait = BLOCK_WAIT * (2 ** (_consecutive_blocks - 1))
                        logger.warning(
                            "HTTP %d em %s — bloqueado (%d/%d seguidos).",
                            resp.status, url[:80],
                            _consecutive_blocks, MAX_CONSECUTIVE_BLOCKS,
                        )
                        if _consecutive_blocks < MAX_CONSECUTIVE_BLOCKS:
                            logger.info("Aguardando %.0fs antes da proxima pagina.", wait)
                            await asyncio.sleep(wait)
                        return None
                    resp.raise_for_status()
                    _consecutive_blocks = 0
                    return await resp.text()
            except Exception as exc:
                exc_str = str(exc)
                # 410/404 dentro de exception — anuncio removido
                if "410" in exc_str or "404" in exc_str:
                    logger.debug("HTTP 410/404 em %s — anuncio removido.", url[:80])
                    return "__GONE__"
                wait = 2.0 * (2 ** (attempt - 1))
                logger.warning(
                    "Tentativa %d/%d falhou para %s: %s — aguardando %.1fs",
                    attempt, max_retries, url[:80], exc, wait,
                )
                await asyncio.sleep(wait)

    logger.error("Falha ao baixar %s apos %d tentativas.", url[:80], max_retries)
    return None


async def _async_geocode_cep(
    aio_session: aiohttp.ClientSession,
    cep: str,
    geo_semaphore: asyncio.Semaphore,
) -> dict:
    """Consulta ViaCEP + Nominatim de forma async.

    ViaCEP: sem rate limit relevante — dispara direto.
    Nominatim: hard limit de 1 req/s — geo_semaphore(1) + sleep 1.05s.
    """
    result: dict = {"address": None, "latitude": None, "longitude": None}
    if not cep or len(cep) < 8:
        return result

    cep_clean = re.sub(r"\D", "", cep)

    # ViaCEP — sem semaforo, sem delay (API livre)
    try:
        async with aio_session.get(
            f"https://viacep.com.br/ws/{cep_clean}/json/",
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            if resp.ok:
                viacep = await resp.json(content_type=None)
                if not viacep.get("erro"):
                    parts = [
                        viacep.get("logradouro", ""),
                        viacep.get("bairro", ""),
                        viacep.get("localidade", ""),
                        viacep.get("uf", ""),
                    ]
                    result["address"] = ", ".join(p for p in parts if p)
    except Exception as exc:
        logger.debug("ViaCEP falhou para %s: %s", cep_clean, exc)

    # Nominatim — semaforo separado garante max 1 req/s
    async with geo_semaphore:
        await asyncio.sleep(1.05)
        try:
            params = {
                "postalcode": cep_clean,
                "country": "BR",
                "format": "json",
                "limit": "1",
            }
            nominatim_headers = {
                "User-Agent": "OLX-Scraper-ApartamentosNatal/1.0 (pesquisa pessoal)",
            }
            async with aio_session.get(
                "https://nominatim.openstreetmap.org/search",
                params=params,
                headers=nominatim_headers,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.ok:
                    results = await resp.json(content_type=None)
                    if results:
                        result["latitude"] = float(results[0].get("lat", 0)) or None
                        result["longitude"] = float(results[0].get("lon", 0)) or None
        except Exception as exc:
            logger.debug("Nominatim falhou para %s: %s", cep_clean, exc)

    return result


class _ProgressCounter:
    """Contador thread-safe para progresso do enriquecimento async."""

    def __init__(self, total: int) -> None:
        self.total = total
        self._done = 0
        self._ok = 0
        self._fail = 0
        self._lock = asyncio.Lock()

    async def tick(self, list_id: int, success: bool) -> None:
        async with self._lock:
            self._done += 1
            if success:
                self._ok += 1
            else:
                self._fail += 1
            # Log a cada conclusao — mostra progresso real
            status = "OK" if success else "FALHA"
            logger.info(
                "[%d/%d] listId=%-12s %s  (ok=%d, falha=%d)",
                self._done, self.total, list_id, status, self._ok, self._fail,
            )


async def _enrich_single_ad(
    aio_session: aiohttp.ClientSession,
    url: str,
    list_id: int,
    semaphore: asyncio.Semaphore,
    geo_semaphore: asyncio.Semaphore,
    cep_cache: dict[str, asyncio.Task],
    progress: _ProgressCounter,
) -> tuple[int, dict | None]:
    """Enriquece um unico anuncio: fetch + parse + geocode se necessario."""
    html = await _async_fetch(aio_session, url, semaphore)
    if html is None:
        await progress.tick(list_id, success=False)
        return (list_id, None)

    # Anuncio removido (410/404) — marcar para nao tentar de novo
    if html == "__GONE__":
        await progress.tick(list_id, success=False)
        return (list_id, {"_gone": True})

    detail = _parse_ad_detail_html(html, url)
    if detail is None:
        await progress.tick(list_id, success=False)
        return (list_id, None)

    # Se falta address ou lat/lng, geocodificar pelo CEP
    cep = detail.get("zipcode")
    if cep and (not detail.get("address") or not detail.get("latitude")):
        if cep not in cep_cache:
            cep_cache[cep] = asyncio.ensure_future(
                _async_geocode_cep(aio_session, cep, geo_semaphore)
            )
        geo = await cep_cache[cep]

        if not detail.get("address") and geo.get("address"):
            detail["address"] = geo["address"]
        if not detail.get("latitude") and geo.get("latitude"):
            detail["latitude"] = geo["latitude"]
        if not detail.get("longitude") and geo.get("longitude"):
            detail["longitude"] = geo["longitude"]

    await progress.tick(list_id, success=True)
    return (list_id, detail)


async def _async_enrich_all(
    pending_rows: list[tuple[int, dict]],
    *,
    max_concurrent: int = 1,
) -> dict[int, dict]:
    """Orquestra o enriquecimento async de todos os anuncios pendentes.

    max_concurrent=1: uma pagina da OLX por vez, com pausa de DETAIL_DELAY.
    Geocode usa semaforo separado (1) por causa do rate limit do Nominatim.
    """
    olx_semaphore = asyncio.Semaphore(max_concurrent)
    geo_semaphore = asyncio.Semaphore(1)
    cep_cache: dict[str, asyncio.Task] = {}
    progress = _ProgressCounter(len(pending_rows))

    async with aiohttp.ClientSession() as aio_session:
        tasks = []
        for df_idx, row in pending_rows:
            task = _enrich_single_ad(
                aio_session,
                row["url"],
                row["listId"],
                olx_semaphore,
                geo_semaphore,
                cep_cache,
                progress,
            )
            tasks.append((df_idx, task))

        results: dict[int, dict] = {}
        gathered = await asyncio.gather(*(t for _, t in tasks), return_exceptions=True)

        for (df_idx, _), result in zip(tasks, gathered):
            if isinstance(result, Exception):
                logger.error("Erro enriquecendo idx=%d: %s", df_idx, result)
                continue
            _, detail = result
            if detail:
                results[df_idx] = detail

    return results


def _apply_enrichment_results(df: pd.DataFrame, results: dict[int, dict]) -> None:
    """Aplica resultados de enriquecimento no DataFrame (in-place)."""
    # Garantir que colunas de texto sejam object (evita erro ao atribuir
    # string em coluna que o pandas inferiu como float ao ler o CSV)
    for col in ["description", "zipcode", "address", "re_types"]:
        if col in df.columns:
            df[col] = df[col].astype(object)

    for df_idx, detail in results.items():
        # Anuncio removido (410/404) — marcar description para nao tentar de novo
        if detail.get("_gone"):
            df.at[df_idx, "description"] = "[REMOVIDO]"
            continue
        df.at[df_idx, "description"] = detail.get("description")
        df.at[df_idx, "zipcode"] = detail.get("zipcode")
        df.at[df_idx, "re_types"] = detail.get("re_types")
        if detail.get("address"):
            df.at[df_idx, "address"] = detail["address"]
        if detail.get("latitude"):
            df.at[df_idx, "latitude"] = detail["latitude"]
        if detail.get("longitude"):
            df.at[df_idx, "longitude"] = detail["longitude"]


def enrich_ads(df: pd.DataFrame, output_path: str) -> pd.DataFrame:
    """Enriquece anuncios em lotes de 50, salvando CSV apos cada lote.

    Se o processo cair no meio, os lotes anteriores ja estao no CSV.
    Na proxima execucao, anuncios com description preenchida sao pulados.

    Delays calibrados:
    - OLX: uma pagina por vez, com pausa de DETAIL_DELAY
    - ViaCEP: sem limite — dispara direto
    - Nominatim: 1 req/s (hard limit) via semaforo dedicado
    """
    BATCH_SIZE = 50

    for col in ["description", "zipcode", "address", "latitude", "longitude", "re_types"]:
        if col not in df.columns:
            df[col] = None

    mask = df["description"].isna() | (df["description"] == "")
    pending_indices = df[mask].index.tolist()

    if not pending_indices:
        logger.info("Todos os anuncios ja estao enriquecidos — nada a fazer.")
        return df

    pending_rows = []
    for idx in pending_indices:
        row = df.loc[idx]
        url = row.get("url")
        if not url or pd.isna(url):
            continue
        pending_rows.append((idx, {"url": str(url), "listId": row.get("listId")}))

    total = len(pending_rows)
    num_batches = (total + BATCH_SIZE - 1) // BATCH_SIZE
    logger.info(
        "Enriquecendo %d anuncios em %d lotes de ate %d — salvando CSV apos cada lote.",
        total, num_batches, BATCH_SIZE,
    )

    enriched_total = 0

    for batch_num in range(num_batches):
        start = batch_num * BATCH_SIZE
        end = min(start + BATCH_SIZE, total)
        batch = pending_rows[start:end]

        logger.info(
            "--- Lote %d/%d (%d anuncios: %d a %d de %d) ---",
            batch_num + 1, num_batches, len(batch), start + 1, end, total,
        )

        results = asyncio.run(_async_enrich_all(batch))
        _apply_enrichment_results(df, results)
        enriched_total += len(results)

        # Salvar CSV apos cada lote (checkpoint)
        df.to_csv(output_path, index=False, encoding="utf-8-sig")
        logger.info(
            "Lote %d/%d salvo em %s (%d enriquecidos neste lote, %d total acumulado).",
            batch_num + 1, num_batches, output_path, len(results), enriched_total,
        )

        if not results:
            logger.warning(
                "Nenhuma pagina individual abriu neste lote (provavel bloqueio) — "
                "parando o enriquecimento. Os pendentes ficam para a proxima execucao."
            )
            break

    logger.info("Enriquecimento concluido: %d/%d anuncios preenchidos.", enriched_total, total)

    return df


# ---------------------------------------------------------------------------
# Colunas calculadas
# ---------------------------------------------------------------------------


def _compute_derived_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Calcula size_m2 e preco_m2 no DataFrame."""
    import numpy as np
    df["size_m2"] = df["size"].apply(_extract_number).replace(0, np.nan)
    price_num = df["price"].apply(_extract_number)
    preco_m2_raw = price_num / df["size_m2"]
    preco_m2_raw = preco_m2_raw.replace([np.inf, -np.inf], np.nan).round(0)
    df["preco_m2"] = preco_m2_raw.apply(
        lambda v: f"R$ {int(v):,}".replace(",", ".") if pd.notna(v) else None
    )
    return df


# ---------------------------------------------------------------------------
# Coleta principal
# ---------------------------------------------------------------------------


def collect(
    *,
    base_url: str = DEFAULT_URL,
    neighborhood: str | None = None,
    target_year: int | None = None,
    max_pages: int = MAX_LISTING_PAGES,
    delay: float = PAGE_DELAY,
    cache_dir: str | None = None,
    use_cache: bool = False,
    output: str | None = None,
    full: bool = False,
    skip_enrich: bool = False,
) -> pd.DataFrame:
    """Coleta anuncios paginando a listagem da OLX.

    Modo incremental (full=False): le o CSV existente, coleta apenas paginas
    com anuncios novos e mescla tudo.

    Se neighborhood for None, coleta todos os bairros.

    Retorna DataFrame completo (antigos + novos), deduplicado e enriquecido.
    """
    import time as _time
    t_start = _time.monotonic()
    target_year = target_year or datetime.now(TZ_RECIFE).year
    output = output or f"apartamentos-natal-{target_year}.csv"

    # --- Config ---
    filter_label = neighborhood if neighborhood else "TODOS os bairros"
    print("=" * 60)
    print("CONFIGURACAO DA COLETA")
    print("=" * 60)
    print(f"  URL base:       {base_url}")
    print(f"  Bairro:         {filter_label}")
    print(f"  Ano:            {target_year}")
    print(f"  Max paginas:    {max_pages}")
    print(f"  Output:         {output}")
    print(f"  Modo:           {'COMPLETO' if full else 'INCREMENTAL'}")
    print(f"  Enriquecimento: {'SIM' if not skip_enrich else 'NAO'}")
    print("=" * 60 + "\n")

    # --- Carregar dados existentes ---
    if full:
        df_existing = pd.DataFrame(columns=CSV_COLUMNS)
        known_ids: set[int] = set()
        logger.info("Modo --full: ignorando CSV existente.")
    else:
        df_existing, known_ids = _load_existing_csv(output)

    # Marcador de coleta incompleta: criado ao comecar, removido so ao completar
    marker = Path(f"{output}.incompleto")
    scope = neighborhood or "todos"
    resuming = marker.exists() and not full
    if resuming:
        logger.info("Coleta anterior incompleta — passando pelas paginas conhecidas.")

    history_path = Path(output).with_name(f"{Path(output).stem}-historico-precos.csv")
    row_by_id = {int(v): i for i, v in df_existing["listId"].dropna().items()}
    price_changes: list[dict] = []
    total_price_changes = 0

    def _update_price(ad: dict) -> None:
        """Atualiza o preco de um anuncio conhecido, registrando o anterior."""
        idx = row_by_id.get(ad["listId"])
        new_price = ad.get("priceValue")
        if idx is None or _extract_number(new_price) is None:
            return
        old_price = df_existing.at[idx, "price"]
        if _extract_number(old_price) == _extract_number(new_price):
            return
        df_existing.at[idx, "price"] = new_price
        price_changes.append({
            "listId": ad["listId"],
            "data": datetime.now(TZ_RECIFE).strftime("%Y-%m-%d %H:%M:%S"),
            "preco_anterior": old_price,
            "preco_novo": new_price,
            "url": ad.get("url"),
        })

    cache_path = Path(cache_dir) if cache_dir else None
    session = requests.Session()

    CHECKPOINT_EVERY = 10  # salvar CSV a cada N paginas

    new_records: list[dict] = []
    skipped_neighborhood: dict[str, int] = {}  # bairros descartados e contagem
    pages_visited = 0
    total_raw = 0
    should_stop = False
    incomplete = False
    last_checkpoint = 0

    def _save_checkpoint(reason: str) -> pd.DataFrame:
        """Mescla novos registros com existentes e salva CSV e historico de precos."""
        nonlocal total_price_changes
        df_new = pd.DataFrame(new_records)
        if not df_existing.empty and not df_new.empty:
            df = pd.concat([df_new, df_existing], ignore_index=True)
        elif not df_new.empty:
            df = df_new.copy()
        else:
            df = df_existing.copy()
        for col in CSV_COLUMNS:
            if col not in df.columns:
                df[col] = None
        df = df[CSV_COLUMNS]
        df = df.drop_duplicates(subset="listId", keep="first")
        df = _compute_derived_columns(df)
        df.to_csv(output, index=False, encoding="utf-8-sig")
        if price_changes:
            is_new = not history_path.exists()
            pd.DataFrame(price_changes).to_csv(
                history_path, mode="a", header=is_new, index=False,
                encoding="utf-8-sig" if is_new else "utf-8",
            )
            total_price_changes += len(price_changes)
            price_changes.clear()
        logger.info(
            "Checkpoint salvo (%s): %d registros em %s",
            reason, len(df), output,
        )
        return df

    for page in range(1, max_pages + 1):
        t_page = _time.monotonic()

        try:
            html = _fetch_listing_page(
                page,
                session,
                base_url,
                cache_dir=cache_path,
                use_cache=use_cache,
                delay=delay,
            )
        except RuntimeError as exc:
            logger.error("Falha na pagina %d: %s — salvando checkpoint e encerrando.", page, exc)
            if new_records or price_changes:
                _save_checkpoint(f"erro na pag {page}")
            incomplete = True
            break

        raw_ads = _extract_ads_from_html(html)
        pages_visited += 1

        if not raw_ads:
            # Sem os dados do Next.js nao e o fim da lista: e bloqueio ou mudanca
            incomplete = "__next_f" not in html and "__NEXT_DATA__" not in html
            should_stop = True
            logger.info("Pagina %d sem anuncios — encerrando.", page)
            break

        if not marker.exists():
            marker.write_text(scope, encoding="utf-8")

        page_records: list[dict] = []
        older_count = 0
        newer_count = 0
        known_count = 0
        page_skipped_neighborhood = 0

        for ad in raw_ads:
            list_id = ad.get("listId")
            if list_id is None:
                continue  # banner
            total_raw += 1

            if list_id in known_ids:
                known_count += 1
                _update_price(ad)
                continue

            orig_ts = _ad_timestamp(ad)
            if orig_ts is not None:
                dt_utc = datetime.fromtimestamp(orig_ts, tz=timezone.utc)
                if dt_utc.year < target_year:
                    older_count += 1
                    continue
                if dt_utc.year > target_year:
                    newer_count += 1
                    continue

            parsed = _parse_ad(ad, target_year)
            if parsed is None:
                continue

            # Filtro de bairro (opcional)
            ad_neighborhood = parsed.get("neighborhood") or "Desconhecido"
            if neighborhood and ad_neighborhood != neighborhood:
                page_skipped_neighborhood += 1
                skipped_neighborhood[ad_neighborhood] = (
                    skipped_neighborhood.get(ad_neighborhood, 0) + 1
                )
                continue

            page_records.append(parsed)

        new_records.extend(page_records)

        # Log detalhado da pagina
        real_ads = sum(1 for a in raw_ads if a.get("listId") is not None)
        elapsed = _time.monotonic() - t_start
        elapsed_str = f"{elapsed:.0f}s"

        parts = [
            f"Pag {page}/{max_pages}",
            f"{real_ads} anuncios",
            f"{known_count} conhecidos",
        ]
        if page_skipped_neighborhood > 0:
            parts.append(f"{page_skipped_neighborhood} outro bairro")
        parts.append(f"{len(page_records)} novos")
        parts.append(f"acumulado={len(new_records)}")
        parts.append(f"tempo={elapsed_str}")

        logger.info(" | ".join(parts))

        # Checkpoint a cada N paginas
        if page - last_checkpoint >= CHECKPOINT_EVERY and (new_records or price_changes):
            _save_checkpoint(f"pag {page}")
            last_checkpoint = page

        # So para quando a pagina inteira e conhecida/antiga: anuncios renovados
        # ou em destaque aparecem fora de ordem no meio dos novos.
        nothing_new = not (page_records or page_skipped_neighborhood or newer_count)
        if nothing_new and (older_count or (known_count and not (full or resuming))):
            logger.info(
                "Pagina %d sem novidades (%d conhecidos, %d anteriores a %d) — encerrando.",
                page, known_count, older_count, target_year,
            )
            should_stop = True

        if should_stop:
            break

        if page < max_pages:
            _sleep_with_jitter(delay)

    if total_raw == 0:
        raise RuntimeError(
            "Nenhum anuncio foi lido da OLX — bloqueio (HTTP 403) ou mudanca no "
            "site. O CSV nao foi alterado."
        )
    # Chegou ao limite de paginas sem alcancar o fim nem os anuncios conhecidos
    if not should_stop and not incomplete:
        logger.warning("Limite de %d paginas atingido; pode haver anuncios mais antigos.", page)
        # No limite padrao, repetir nao alcancaria mais nada: considera completa
        incomplete = page < MAX_LISTING_PAGES

    t_listing = _time.monotonic() - t_start
    logger.info(
        "Listagem concluida em %.0fs: %d paginas, %d anuncios brutos, %d novos aprovados.",
        t_listing, pages_visited, total_raw, len(new_records),
    )

    if skipped_neighborhood:
        logger.info(
            "Bairros descartados pelo filtro: %s",
            ", ".join(f"{k}({v})" for k, v in sorted(skipped_neighborhood.items(), key=lambda x: -x[1])[:10]),
        )

    # --- Montar DataFrame final ---
    df = _save_checkpoint("final")

    if incomplete:
        logger.warning(
            "COLETA INCOMPLETA: parou na pagina %d. Rode de novo para completar.", page
        )
    elif marker.exists() and (neighborhood is None or marker.read_text(encoding="utf-8") == scope):
        marker.unlink()

    if total_price_changes:
        logger.info("%d precos atualizados — historico em %s", total_price_changes, history_path)

    # --- Enriquecimento (uma pagina por vez, salva a cada 50) ---
    if not skip_enrich and not df.empty:
        print("\n--- Iniciando enriquecimento (paginas individuais, async) ---")
        df = enrich_ads(df, output)

    # Reordenar colunas
    df = df[[c for c in CSV_COLUMNS if c in df.columns]]

    t_total = _time.monotonic() - t_start

    # Estatisticas
    _print_summary(
        pages_visited=pages_visited,
        total_new=len(new_records),
        total_existing=len(df_existing),
        total_dedup=len(df),
        df=df,
        incremental=not full and len(known_ids) > 0,
        elapsed_seconds=t_total,
    )

    return df


# ---------------------------------------------------------------------------
# Resumo no console
# ---------------------------------------------------------------------------


def _format_duration(seconds: float) -> str:
    """Formata duracao em formato legivel."""
    if seconds < 60:
        return f"{seconds:.0f}s"
    m, s = divmod(int(seconds), 60)
    if m < 60:
        return f"{m}m {s}s"
    h, m = divmod(m, 60)
    return f"{h}h {m}m {s}s"


def _print_summary(
    *,
    pages_visited: int,
    total_new: int,
    total_existing: int,
    total_dedup: int,
    df: pd.DataFrame,
    incremental: bool = False,
    elapsed_seconds: float = 0,
) -> None:
    print("\n" + "=" * 60)
    print("RESUMO DA COLETA")
    print("=" * 60)
    if incremental:
        print(f"Modo:                    INCREMENTAL")
        print(f"Registros no CSV antigo: {total_existing}")
        print(f"Novos anuncios coletados:{total_new}")
    else:
        print(f"Modo:                    COMPLETO")
        print(f"Anuncios coletados:      {total_new}")
    print(f"Paginas visitadas:       {pages_visited}")
    print(f"Total final (dedup):     {total_dedup}")
    print(f"Tempo total:             {_format_duration(elapsed_seconds)}")

    # Enriquecimento
    if "description" in df.columns:
        enriched = df["description"].notna().sum()
        print(f"Anuncios enriquecidos:   {enriched}/{len(df)}")
    if "latitude" in df.columns:
        geo = df["latitude"].notna().sum()
        print(f"Com coordenadas:         {geo}/{len(df)}")

    if not df.empty and "neighborhood" in df.columns:
        hood_dist = df["neighborhood"].value_counts()
        print(f"\nDistribuicao por bairro (top 15 de {len(hood_dist)}):")
        for hood, count in hood_dist.head(15).items():
            print(f"  {hood:30s} {count:>4d}")
        if len(hood_dist) > 15:
            others = hood_dist.iloc[15:].sum()
            print(f"  {'(outros)':30s} {others:>4d}")

    if not df.empty and "origListTime" in df.columns:
        df_ts = df["origListTime"].dropna()
        if not df_ts.empty:
            months = df_ts.apply(
                lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m")
            )
            dist = months.value_counts().sort_index()
            print("\nDistribuicao por mes de publicacao:")
            for month, count in dist.items():
                print(f"  {month}: {count}")

    if "diretoComProprietario" in df.columns:
        direto = (df["diretoComProprietario"] == "Sim").sum()
        imob = (df["diretoComProprietario"] == "Nao").sum()
        print(f"\nDireto com proprietario: {direto}")
        print(f"Via imobiliaria:         {imob}")

    print("=" * 60)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Coleta apartamentos a venda na OLX — Natal-RN."
    )
    parser.add_argument(
        "--url",
        default=DEFAULT_URL,
        help="URL base da listagem OLX (default: todos apts Natal-RN).",
    )
    parser.add_argument(
        "--neighborhood",
        default=None,
        help="Bairro a filtrar (default: None = todos os bairros).",
    )
    parser.add_argument(
        "--year",
        type=int,
        default=datetime.now(TZ_RECIFE).year,
        help="Ano do anuncio a manter (default: ano atual).",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Caminho do CSV de saida (default: apartamentos-natal-<ano>.csv).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=MAX_LISTING_PAGES,
        help=f"Numero maximo de paginas a percorrer (default: {MAX_LISTING_PAGES}).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=PAGE_DELAY,
        help=f"Delay base em segundos entre paginas de listagem (default: {PAGE_DELAY:.0f}).",
    )
    parser.add_argument(
        "--cache-dir",
        default=None,
        help="Diretorio para cache de HTML bruto (default: sem cache).",
    )
    parser.add_argument(
        "--use-cache",
        action="store_true",
        help="Usar cache existente em vez de baixar novamente.",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Forcar coleta completa, ignorando CSV existente.",
    )
    parser.add_argument(
        "--skip-enrich",
        action="store_true",
        help="Pular enriquecimento (nao visitar paginas individuais).",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Ativa logging em nivel DEBUG.",
    )
    return parser.parse_args()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    args = parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    args.output = args.output or f"apartamentos-natal-{args.year}.csv"

    try:
        df = collect(
            base_url=args.url,
            neighborhood=args.neighborhood,
            target_year=args.year,
            max_pages=args.max_pages,
            delay=args.delay,
            cache_dir=args.cache_dir,
            use_cache=args.use_cache,
            output=args.output,
            full=args.full,
            skip_enrich=args.skip_enrich,
        )
    except RuntimeError as exc:
        raise SystemExit(f"ERRO: {exc}")

    df.to_csv(args.output, index=False, encoding="utf-8-sig")
    print(f"\nCSV exportado: {args.output} ({len(df)} registros)")


if __name__ == "__main__":
    main()
