"""
VivaReal Scraper — Apartamentos a venda em Natal-RN.

Coleta dados da listagem do VivaReal a partir do streaming SSR do Next.js
(self.__next_f.push). Estrutura observada em abril/2026 — pode mudar.

Usa curl_cffi para bypass do Cloudflare (impersona TLS do Chrome).
Nao precisa de etapa de enriquecimento: a listagem ja traz descricao,
lat/lng, endereco completo, condominio, IPTU, etc.

Modo incremental (padrao): le o CSV existente, coleta apenas paginas com
anuncios novos e salva checkpoint a cada 5 paginas.

Uso rapido:
    python vivareal_scraper.py                           # todos de Natal-RN
    python vivareal_scraper.py --neighborhood "Lagoa Nova"
    python vivareal_scraper.py --full
    python vivareal_scraper.py --max-pages 2             # teste rapido
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import random
import re
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
from curl_cffi import requests as cffi_requests

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

DEFAULT_URL = (
    "https://www.vivareal.com.br/venda/rio-grande-do-norte/natal/"
    "apartamento_residencial/"
    "?onde=%2CRio+Grande+do+Norte%2CNatal%2C%2C%2C%2C%2Ccity%2C"
    "BR%3ERio+Grande+do+Norte%3ENULL%3ENatal%2C-5.78417%2C-35.199971%2C"
    "&tipos=apartamento_residencial&ordem=MOST_RECENT"
)

# URL alternativa: apenas imoveis com stamp "Datazap" (abaixo de mercado)
DATAZAP_URL = DEFAULT_URL.replace("?onde=", "?stamps=Datazap&onde=")

CHROME_VERSIONS = ["chrome120", "chrome123", "chrome124"]

BASE_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-User": "?1",
}

ADS_PER_PAGE = 30

CSV_COLUMNS = [
    "id",
    "externalId",
    "title",
    "price",
    "preco_m2",
    "condominium",
    "iptu",
    "neighborhood",
    "city",
    "uf",
    "street",
    "streetNumber",
    "latitude",
    "longitude",
    "usableAreas",
    "bedrooms",
    "bathrooms",
    "parkingSpaces",
    "floors",
    "description",
    "advertiserName",
    "advertiserPhone",
    "listingType",
    "unitType",
    "condominiumName",
    "publicationType",
    "stamps",
    "imageCount",
    # --- Colunas de enriquecimento (pagina individual) ---
    "createdAt",
    "updatedAt",
    "amenities_imovel",
    "amenities_condominio",
    "amenities_localizacao",
    "isApproximateLocation",
    "enriched",
    "url",
]

logger = logging.getLogger("vivareal_scraper")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _sleep_with_jitter(base: float) -> None:
    jitter = random.uniform(0, 2.0)
    total = base + jitter
    logger.debug("Aguardando %.1fs", total)
    time.sleep(total)


def _format_duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f}s"
    m, s = divmod(int(seconds), 60)
    if m < 60:
        return f"{m}m {s}s"
    h, m = divmod(m, 60)
    return f"{h}h {m}m {s}s"


def _format_brl(value: float | int | None) -> str | None:
    if value is None:
        return None
    return f"R$ {int(value):,}".replace(",", ".")


def _safe_first(arr: list | None) -> int | float | None:
    """Retorna o primeiro elemento de um array ou None."""
    if arr and isinstance(arr, list) and len(arr) > 0:
        return arr[0]
    return None


def _clean_undefined(val):
    """Trata '$undefined' como None."""
    if val == "$undefined":
        return None
    return val


# ---------------------------------------------------------------------------
# Fetch & parse
# ---------------------------------------------------------------------------


def _fetch_page(
    page: int,
    session: cffi_requests.Session,
    base_url: str,
    *,
    delay: float = 3.0,
    max_retries: int = 3,
    referer: str | None = None,
) -> tuple[str, str]:
    """Baixa uma pagina da listagem. Retorna (html, url_usada)."""
    sep = "&" if "?" in base_url else "?"
    url = base_url if page <= 1 else f"{base_url}{sep}pagina={page}"

    logger.info("Baixando pagina %d — %s", page, url[:120])

    headers = dict(BASE_HEADERS)
    if referer:
        headers["Referer"] = referer

    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(url, headers=headers, timeout=30)

            if resp.status_code in (403, 429, 503):
                wait = delay * (3 ** attempt) + random.uniform(2, 8)
                logger.warning(
                    "HTTP %d na pagina %d — Cloudflare/rate limit. "
                    "Aguardando %.1fs (%d/%d).",
                    resp.status_code, page, wait, attempt, max_retries,
                )
                time.sleep(wait)
                continue

            resp.raise_for_status()
            return resp.text, url

        except Exception as exc:
            wait = delay * (2 ** attempt)
            logger.warning(
                "Tentativa %d/%d falhou para pagina %d: %s — aguardando %.1fs",
                attempt, max_retries, page, exc, wait,
            )
            time.sleep(wait)

    raise RuntimeError(f"Falha ao baixar pagina {page} apos {max_retries} tentativas.")


def _extract_next_chunks(html: str) -> str:
    """Extrai e concatena todos os chunks self.__next_f.push do HTML."""
    pattern = r'self\.__next_f\.push\(\[1,(\"(?:\\.|[^\"\\])*\")\]\)'
    matches = re.findall(pattern, html)

    if not matches:
        logger.warning("Nenhum chunk self.__next_f.push encontrado no HTML.")
        return ""

    buffer = ""
    for m in matches:
        try:
            decoded = json.loads(m)
            buffer += decoded
        except (json.JSONDecodeError, ValueError):
            buffer += m

    return buffer


_TEXT_REF = re.compile(r"^\$[0-9a-f]+$")


def _extract_text_rows(buffer: str) -> dict[str, str]:
    """Mapeia id -> texto das linhas 'id:T<tamanho hex em bytes>,<texto>'.

    O Next.js manda textos longos nessas linhas separadas e deixa no anuncio
    so uma referencia, como '$39'.
    """
    # Reune pares substitutos (emojis) antes de medir em bytes UTF-8
    data = (
        buffer.encode("utf-16", "surrogatepass").decode("utf-16", "replace").encode("utf-8")
    )
    header = re.compile(rb"([0-9a-f]+):T([0-9a-f]+),")
    rows: dict[str, str] = {}
    pos = 0
    while pos < len(data):
        match = header.match(data, pos)
        if match:
            pos = match.end() + int(match.group(2), 16)
            rows[match.group(1).decode()] = data[match.end():pos].decode("utf-8", "replace")
        else:
            newline = data.find(b"\n", pos)
            if newline == -1:
                break
            pos = newline + 1
    return rows


def _resolve_text(value, text_rows: dict[str, str]) -> str | None:
    """Troca uma referencia '$39' pelo texto; None se nao houver texto."""
    if not isinstance(value, str) or value == "$undefined":
        return None
    if _TEXT_REF.match(value):
        return text_rows.get(value[1:])
    return value[1:] if value.startswith("$$") else value


def _extract_listings(buffer: str) -> list[dict]:
    """Extrai objetos de anuncio do buffer concatenado."""
    listings = []
    text_rows = _extract_text_rows(buffer)
    marker = '"contractType":"REAL_ESTATE"'
    search_start = 0

    while True:
        pos = buffer.find(marker, search_start)
        if pos == -1:
            break

        # Voltar ate encontrar o { que abre o objeto
        obj_start = pos
        brace_count = 0
        for i in range(pos, -1, -1):
            if buffer[i] == "}":
                brace_count += 1
            elif buffer[i] == "{":
                if brace_count == 0:
                    obj_start = i
                    break
                brace_count -= 1

        # Avancar ate fechar o objeto (com tracking de strings)
        brace_count = 0
        obj_end = pos
        in_string = False
        escape_next = False

        for i in range(obj_start, len(buffer)):
            c = buffer[i]
            if escape_next:
                escape_next = False
                continue
            if c == "\\":
                if in_string:
                    escape_next = True
                continue
            if c == '"':
                in_string = not in_string
                continue
            if in_string:
                continue
            if c == "{":
                brace_count += 1
            elif c == "}":
                brace_count -= 1
                if brace_count == 0:
                    obj_end = i + 1
                    break

        json_str = buffer[obj_start:obj_end]
        try:
            obj = json.loads(json_str)
            if obj.get("contractType") == "REAL_ESTATE" and "id" in obj:
                obj["description"] = _resolve_text(obj.get("description"), text_rows)
                listings.append(obj)
        except json.JSONDecodeError:
            logger.debug("Erro parse JSON em posicao %d — pulando.", pos)

        search_start = max(obj_end, pos + 1)

    return listings


def _extract_total_count(buffer: str) -> int | None:
    """Extrai totalCount do buffer."""
    match = re.search(r'"totalCount":(\d+)', buffer)
    if match:
        return int(match.group(1))
    return None


def _parse_listing(raw: dict) -> dict:
    """Normaliza um anuncio bruto em dict para o CSV."""
    address = raw.get("address") or {}
    prices = raw.get("prices") or {}
    amenities = raw.get("amenities") or {}
    advertiser = raw.get("advertiser") or {}
    point = address.get("point") or {}
    images = raw.get("imageList") or []

    price = prices.get("mainValue")
    area = _safe_first(amenities.get("usableAreas"))

    # Preco por m2
    preco_m2 = None
    if price and area and area > 0:
        preco_m2 = round(price / area)

    phones = advertiser.get("phoneNumbers") or []

    stamps = raw.get("stamps") or []

    return {
        "id": raw.get("id"),
        "externalId": raw.get("externalId"),
        "title": raw.get("title"),
        "price": _format_brl(price),
        "preco_m2": _format_brl(preco_m2),
        "condominium": _format_brl(prices.get("condominium")),
        "iptu": _format_brl(prices.get("iptu")),
        "neighborhood": address.get("neighborhood"),
        "city": address.get("city"),
        "uf": address.get("stateAcronym"),
        "street": _clean_undefined(address.get("street")),
        "streetNumber": _clean_undefined(address.get("streetNumber")),
        "latitude": point.get("lat") if point.get("lat") else None,
        "longitude": point.get("lon") if point.get("lon") else None,
        "usableAreas": area,
        "bedrooms": _safe_first(amenities.get("bedrooms")),
        "bathrooms": _safe_first(amenities.get("bathrooms")),
        "parkingSpaces": _safe_first(amenities.get("parkingSpaces")),
        "floors": _safe_first(amenities.get("floors")),
        "description": raw.get("description") if isinstance(raw.get("description"), str) else None,
        "advertiserName": advertiser.get("name"),
        "advertiserPhone": phones[0] if phones else None,
        "listingType": raw.get("listingType"),
        "unitType": raw.get("unitType"),
        "condominiumName": raw.get("condominiumName") or None,
        "publicationType": raw.get("publicationType"),
        "stamps": ", ".join(stamps) if stamps else None,
        "imageCount": len(images),
        "createdAt": None,           # preenchido no enriquecimento
        "updatedAt": None,
        "amenities_imovel": None,
        "amenities_condominio": None,
        "amenities_localizacao": None,
        "isApproximateLocation": None,
        "enriched": None,
        "url": raw.get("href"),
    }


# ---------------------------------------------------------------------------
# Classificacao de amenities — codigos padronizados do VivaReal
# ---------------------------------------------------------------------------

# Caracteristicas do IMOVEL (unidade): pertencem ao apartamento em si
AMENITIES_IMOVEL = {
    "BALCONY", "GOURMET_BALCONY", "KITCHEN", "AMERICAN_KITCHEN",
    "SERVICE_AREA", "CLOSET", "BEDROOM_CLOSET", "KITCHEN_CABINETS",
    "BATHROOM_CABINETS", "BEDROOM_WARDROBE", "BUILTIN_WARDROBE",
    "AIR_CONDITIONING", "FURNISHED", "LAUNDRY", "FIREPLACE", "SUITE",
    "LAVABO", "PANTRY", "OFFICE", "LIVING_ROOM", "DINNER_ROOM",
    "THERMAL_PIPING", "NATURAL_GAS", "SOLAR_ENERGY",
    "INTEGRATED_ENVIRONMENTS", "EXTERIOR_VIEW", "SEA_VIEW",
    "GAS_SHOWER", "EMPLOYEE_DEPENDENCY", "LUNCH_ROOM",
}

# Caracteristicas do CONDOMINIO (infraestrutura compartilhada)
AMENITIES_CONDOMINIO = {
    "GARAGE", "GYM", "FITNESS_ROOM", "CONCIERGE_24H", "CONCIERGE",
    "GARDEN", "POOL", "PRIVATE_POOL", "SEMI_OLYMPIC_POOL",
    "SPORTS_COURT", "MULTI_SPORTS_COURT", "TENNIS_COURT", "SQUASH",
    "INDOOR_SOCCER", "SAND_PIT",
    "ADULT_GAME_ROOM", "GAMES_ROOM", "WATCHMAN", "DOORMAN", "CARETAKER",
    "JANITOR", "SECURITY_CABIN", "SAFETY_CIRCUIT",
    "GATED_COMMUNITY", "PARTY_HALL", "ELEVATOR", "PLAYGROUND",
    "BARBECUE_GRILL", "GOURMET_SPACE", "RECREATION_AREA", "GREEN_SPACE",
    "SQUARE", "BICYCLES_PLACE", "BIKE_RACK", "STAIR", "INTERCOM",
    "FULL_CABLING", "INTERNET_ACCESS", "ELECTRONIC_GATE", "DIGITAL_LOCKER",
    "SECURITY_CAMERA", "ALARM_SYSTEM", "CINEMA", "SAUNA", "SPA",
    "COWORKING", "PET_PLACE", "ROOFTOP", "PETS_ALLOWED",
    "DISABLED_ACCESS", "ECO_GARBAGE_COLLECTOR", "RECEPTION",
    "ADMINISTRATION",
}

# Localizacao (nao e amenity do imovel nem do condominio)
AMENITIES_LOCALIZACAO = {
    "NEAR_PUBLIC_TRANSPORT", "NEAR_SHOPPING_CENTER", "NEAR_SCHOOL",
    "NEAR_HOSPITAL", "ESSENTIAL_PUBLIC_SERVICES", "PAVED_STREET",
    "NEAR_ACCESS_ROADS",
}


def _classify_amenities(values: list[str]) -> dict:
    """Separa amenities em imovel, condominio e localizacao.

    Retorna dict com listas de codigos padronizados (ordenados).
    Codigos desconhecidos vao para imovel por default.
    """
    imovel = []
    condominio = []
    localizacao = []

    for code in sorted(set(values)):
        if code in AMENITIES_IMOVEL:
            imovel.append(code)
        elif code in AMENITIES_CONDOMINIO:
            condominio.append(code)
        elif code in AMENITIES_LOCALIZACAO:
            localizacao.append(code)
        else:
            # Codigo desconhecido — classificar como imovel
            imovel.append(code)

    return {
        "imovel": imovel,
        "condominio": condominio,
        "localizacao": localizacao,
    }


# ---------------------------------------------------------------------------
# Enriquecimento — pagina individual de cada anuncio
# ---------------------------------------------------------------------------


def _parse_ad_detail_buffer(buffer: str, url: str) -> dict | None:
    """Extrai dados detalhados do buffer da pagina individual."""
    marker = '"contractType":"REAL_ESTATE"'
    pos = buffer.find(marker)
    if pos == -1:
        logger.debug("contractType nao encontrado em %s", url[:80])
        return None

    # Encontrar inicio do objeto
    obj_start = pos
    bc = 0
    for i in range(pos, -1, -1):
        if buffer[i] == "}":
            bc += 1
        elif buffer[i] == "{":
            if bc == 0:
                obj_start = i
                break
            bc -= 1

    # Encontrar fim do objeto
    bc = 0
    obj_end = pos
    in_s = False
    esc = False
    for i in range(obj_start, len(buffer)):
        c = buffer[i]
        if esc:
            esc = False
            continue
        if c == "\\" and in_s:
            esc = True
            continue
        if c == '"':
            in_s = not in_s
            continue
        if in_s:
            continue
        if c == "{":
            bc += 1
        elif c == "}":
            bc -= 1
            if bc == 0:
                obj_end = i + 1
                break

    try:
        ad = json.loads(buffer[obj_start:obj_end])
    except json.JSONDecodeError:
        logger.debug("Erro parse JSON da pagina individual %s", url[:80])
        return None

    amenities_obj = ad.get("amenities") or {}
    address = ad.get("address") or {}
    point = address.get("point") or {}
    values = amenities_obj.get("values") or []

    classified = _classify_amenities(values)

    # createdAt/updatedAt — buscar no buffer (unica ocorrencia cada)
    created_match = re.search(r'"createdAt":"([^"]+)"', buffer)
    updated_match = re.search(r'"updatedAt":"([^"]+)"', buffer)

    created_at = None
    updated_at = None
    if created_match:
        try:
            dt = datetime.fromisoformat(created_match.group(1).replace("Z", "+00:00"))
            created_at = dt.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            pass
    if updated_match:
        try:
            dt = datetime.fromisoformat(updated_match.group(1).replace("Z", "+00:00"))
            updated_at = dt.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            pass

    return {
        "description": _resolve_text(ad.get("description"), _extract_text_rows(buffer)),
        "createdAt": created_at,
        "updatedAt": updated_at,
        "amenities_imovel": "; ".join(classified["imovel"]) if classified["imovel"] else None,
        "amenities_condominio": "; ".join(classified["condominio"]) if classified["condominio"] else None,
        "amenities_localizacao": "; ".join(classified["localizacao"]) if classified["localizacao"] else None,
        "floors": _safe_first(amenities_obj.get("floors")),
        "streetNumber": _clean_undefined(address.get("streetNumber")),
        "latitude": point.get("lat") if point.get("lat") else None,
        "longitude": point.get("lon") if point.get("lon") else None,
        "isApproximateLocation": address.get("isApproximateLocation"),
    }


class _ProgressCounter:
    """Contador para progresso do enriquecimento."""

    def __init__(self, total: int) -> None:
        self.total = total
        self._done = 0
        self._ok = 0
        self._fail = 0

    def tick(self, ad_id: str, success: bool) -> None:
        self._done += 1
        if success:
            self._ok += 1
        else:
            self._fail += 1
        status = "OK" if success else "FALHA"
        logger.info(
            "[%d/%d] id=%-12s %s  (ok=%d, falha=%d)",
            self._done, self.total, ad_id, status, self._ok, self._fail,
        )


def _enrich_single_ad(
    session: cffi_requests.Session,
    url: str,
    ad_id: str,
    progress: _ProgressCounter,
    max_retries: int = 2,
) -> dict | None:
    """Visita pagina individual e extrai dados de enriquecimento.

    - 404 = anuncio removido, nao faz retry (marca como REMOVIDO)
    - 403/429/503 = Cloudflare, faz retry com backoff longo
    - Delay entre requests controlado pelo caller (enrich_ads)
    """
    for attempt in range(1, max_retries + 1):
        try:
            headers = dict(BASE_HEADERS)
            resp = session.get(url, headers=headers, timeout=30)

            # 404 = anuncio removido — nao tentar de novo
            if resp.status_code == 404:
                logger.debug("404 em %s — anuncio removido.", url[:80])
                progress.tick(ad_id, success=False)
                return {"_removed": True}

            if resp.status_code in (403, 429, 503):
                wait = 15.0 * attempt + random.uniform(5, 15)
                logger.warning(
                    "HTTP %d em %s — Cloudflare. Pausa de %.0fs (%d/%d).",
                    resp.status_code, url[:80], wait, attempt, max_retries,
                )
                time.sleep(wait)
                continue

            resp.raise_for_status()

            buffer = _extract_next_chunks(resp.text)
            if not buffer:
                progress.tick(ad_id, success=False)
                return None

            detail = _parse_ad_detail_buffer(buffer, url)
            if detail:
                progress.tick(ad_id, success=True)
            else:
                progress.tick(ad_id, success=False)
            return detail

        except Exception as exc:
            if "404" in str(exc):
                logger.debug("404 em %s — anuncio removido.", url[:80])
                progress.tick(ad_id, success=False)
                return {"_removed": True}
            wait = 10.0 * attempt + random.uniform(3, 8)
            logger.warning(
                "Tentativa %d/%d falhou para %s: %s — aguardando %.0fs",
                attempt, max_retries, url[:80], exc, wait,
            )
            time.sleep(wait)

    progress.tick(ad_id, success=False)
    return None


def _apply_enrichment(df: pd.DataFrame, results: dict[int, dict]) -> None:
    """Aplica resultados de enriquecimento no DataFrame (in-place)."""
    for col in ["amenities_imovel", "amenities_condominio", "amenities_localizacao",
                 "isApproximateLocation", "enriched", "createdAt", "updatedAt"]:
        if col in df.columns:
            df[col] = df[col].astype(object)

    for df_idx, detail in results.items():
        has_broken_text = bool(_TEXT_REF.match(str(df.at[df_idx, "description"])))
        # Anuncio removido — marcar como enriquecido para nao tentar de novo
        if detail.get("_removed"):
            df.at[df_idx, "enriched"] = "Sim"
            if has_broken_text:
                df.at[df_idx, "description"] = None
            continue
        if has_broken_text:
            df.at[df_idx, "description"] = detail.get("description")
        if detail.get("createdAt"):
            df.at[df_idx, "createdAt"] = detail["createdAt"]
        if detail.get("updatedAt"):
            df.at[df_idx, "updatedAt"] = detail["updatedAt"]
        if detail.get("amenities_imovel"):
            df.at[df_idx, "amenities_imovel"] = detail["amenities_imovel"]
        if detail.get("amenities_condominio"):
            df.at[df_idx, "amenities_condominio"] = detail["amenities_condominio"]
        if detail.get("amenities_localizacao"):
            df.at[df_idx, "amenities_localizacao"] = detail["amenities_localizacao"]
        if detail.get("floors") is not None:
            df.at[df_idx, "floors"] = detail["floors"]
        if detail.get("streetNumber"):
            df.at[df_idx, "streetNumber"] = detail["streetNumber"]
        if detail.get("latitude"):
            df.at[df_idx, "latitude"] = detail["latitude"]
        if detail.get("longitude"):
            df.at[df_idx, "longitude"] = detail["longitude"]
        if detail.get("isApproximateLocation") is not None:
            df.at[df_idx, "isApproximateLocation"] = detail["isApproximateLocation"]
        df.at[df_idx, "enriched"] = "Sim"


def enrich_ads(df: pd.DataFrame, output_path: str, session: cffi_requests.Session) -> pd.DataFrame:
    """Enriquece anuncios visitando pagina individual de cada um.

    Processa em lotes de 30, salvando CSV apos cada lote.
    Renova sessao curl_cffi a cada lote para evitar fingerprint acumulado.
    Delay de 3-5s entre requests + pausa de 15-25s entre lotes.
    """
    BATCH_SIZE = 30
    DELAY_BETWEEN_REQUESTS = (3.0, 5.0)  # min, max
    DELAY_BETWEEN_BATCHES = (15.0, 25.0)

    for col in ["createdAt", "updatedAt", "amenities_imovel", "amenities_condominio",
                 "amenities_localizacao", "isApproximateLocation", "enriched", "floors"]:
        if col not in df.columns:
            df[col] = None

    # Re-enriquecer anuncios antigos que nao tem createdAt (coluna nova)
    mask = (df["enriched"].isna() | (df["enriched"] != "Sim") |
            (df["createdAt"].isna() & df["enriched"].eq("Sim")) |
            # Descricoes salvas so como referencia ('$39') por versoes antigas
            df["description"].astype(str).str.match(_TEXT_REF))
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
        pending_rows.append((idx, {"url": str(url), "id": str(row.get("id", ""))}))

    total = len(pending_rows)
    num_batches = (total + BATCH_SIZE - 1) // BATCH_SIZE
    logger.info(
        "Enriquecendo %d anuncios em %d lotes de ate %d "
        "(delay %.0f-%.0fs entre requests, %.0f-%.0fs entre lotes).",
        total, num_batches, BATCH_SIZE,
        *DELAY_BETWEEN_REQUESTS, *DELAY_BETWEEN_BATCHES,
    )

    enriched_total = 0

    for batch_num in range(num_batches):
        start = batch_num * BATCH_SIZE
        end = min(start + BATCH_SIZE, total)
        batch = pending_rows[start:end]

        # Renovar sessao a cada lote (novo TLS fingerprint + cookies limpos)
        batch_session = cffi_requests.Session(
            impersonate=random.choice(CHROME_VERSIONS)
        )

        logger.info(
            "--- Lote %d/%d (%d anuncios: %d a %d de %d) [sessao renovada] ---",
            batch_num + 1, num_batches, len(batch), start + 1, end, total,
        )

        progress = _ProgressCounter(len(batch))
        results: dict[int, dict] = {}

        for i, (df_idx, row_info) in enumerate(batch):
            # Delay entre requests (nao antes do primeiro)
            if i > 0:
                wait = random.uniform(*DELAY_BETWEEN_REQUESTS)
                time.sleep(wait)

            detail = _enrich_single_ad(
                batch_session, row_info["url"], row_info["id"], progress,
            )
            if detail:
                results[df_idx] = detail

        _apply_enrichment(df, results)
        enriched_total += len(results)

        # Checkpoint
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

        # Pausa longa entre lotes para o Cloudflare esfriar
        if batch_num + 1 < num_batches:
            pause = random.uniform(*DELAY_BETWEEN_BATCHES)
            logger.info("Pausa entre lotes: %.0fs...", pause)
            time.sleep(pause)

    logger.info("Enriquecimento concluido: %d/%d anuncios preenchidos.", enriched_total, total)
    return df


# ---------------------------------------------------------------------------
# CSV helpers
# ---------------------------------------------------------------------------


def _load_existing_csv(path: str) -> tuple[pd.DataFrame, set[str]]:
    csv_path = Path(path)
    if not csv_path.exists():
        logger.info("CSV '%s' nao encontrado — coleta completa.", path)
        return pd.DataFrame(columns=CSV_COLUMNS), set()
    try:
        df = pd.read_csv(csv_path, encoding="utf-8-sig", dtype={"id": str})

        # Migrar coluna antiga 'amenities' para novo formato se existir
        if "amenities" in df.columns and "amenities_imovel" not in df.columns:
            logger.info("Migrando coluna 'amenities' antiga — forcar re-enriquecimento.")
            df.drop(columns=["amenities"], inplace=True)
            df["enriched"] = None  # forcar re-enriquecimento com novo formato

        # Remover coluna antiga se sobrou
        if "amenities" in df.columns:
            df.drop(columns=["amenities"], inplace=True)

        known_ids = set(df["id"].dropna().astype(str))
        logger.info(
            "CSV existente carregado: %d registros, %d IDs unicos.",
            len(df), len(known_ids),
        )
        return df, known_ids
    except Exception as exc:
        logger.warning("Erro ao ler CSV existente: %s — coleta completa.", exc)
        return pd.DataFrame(columns=CSV_COLUMNS), set()


def _compute_derived_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Recalcula preco_m2 para linhas onde esta faltando."""
    import numpy as np

    mask = df["preco_m2"].isna() & df["price"].notna() & df["usableAreas"].notna()
    if mask.any():
        from olx_scraper import _extract_number

        price_num = df.loc[mask, "price"].apply(_extract_number)
        area = df.loc[mask, "usableAreas"].astype(float).replace(0, np.nan)
        preco = (price_num / area).round(0)
        df.loc[mask, "preco_m2"] = preco.apply(
            lambda v: _format_brl(v) if pd.notna(v) and abs(v) != float("inf") else None
        )
    return df


# ---------------------------------------------------------------------------
# Coleta principal
# ---------------------------------------------------------------------------


def collect(
    *,
    base_url: str = DEFAULT_URL,
    neighborhood: str | None = None,
    max_pages: int = 25,
    delay: float = 3.0,
    output: str = "apartamentos-natal-vivareal-2026.csv",
    full: bool = False,
    skip_enrich: bool = False,
) -> pd.DataFrame:
    """Coleta anuncios paginando a listagem do VivaReal."""
    CHECKPOINT_EVERY = 5

    t_start = time.monotonic()

    filter_label = neighborhood if neighborhood else "TODOS os bairros"
    print("=" * 60)
    print("CONFIGURACAO DA COLETA — VIVAREAL")
    print("=" * 60)
    print(f"  URL base:       {base_url[:100]}...")
    print(f"  Bairro:         {filter_label}")
    print(f"  Max paginas:    {max_pages}")
    print(f"  Output:         {output}")
    print(f"  Modo:           {'COMPLETO' if full else 'INCREMENTAL'}")
    print(f"  Enriquecimento: {'SIM' if not skip_enrich else 'NAO'}")
    print("=" * 60 + "\n")

    # Carregar dados existentes
    if full:
        df_existing = pd.DataFrame(columns=CSV_COLUMNS)
        known_ids: set[str] = set()
        logger.info("Modo --full: ignorando CSV existente.")
    else:
        df_existing, known_ids = _load_existing_csv(output)

    session = cffi_requests.Session(impersonate=random.choice(CHROME_VERSIONS))

    new_records: list[dict] = []
    skipped_neighborhood: dict[str, int] = {}
    pages_visited = 0
    total_raw = 0
    total_count: int | None = None
    total_pages_expected: int | None = None
    should_stop = False
    incomplete = False
    last_checkpoint = 0
    last_url = base_url

    def _save_checkpoint(reason: str) -> pd.DataFrame:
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
        df = df.drop_duplicates(subset="id", keep="first")
        df.to_csv(output, index=False, encoding="utf-8-sig")
        logger.info("Checkpoint salvo (%s): %d registros em %s", reason, len(df), output)
        return df

    for page in range(1, max_pages + 1):
        try:
            html, last_url = _fetch_page(
                page, session, base_url,
                delay=delay, referer=last_url,
            )
        except RuntimeError as exc:
            logger.error("Falha na pagina %d: %s — salvando checkpoint.", page, exc)
            if new_records:
                _save_checkpoint(f"erro na pag {page}")
            incomplete = True
            break

        buffer = _extract_next_chunks(html)
        if not buffer:
            logger.info("Pagina %d sem dados — encerrando.", page)
            break

        # totalCount na primeira pagina
        if total_count is None:
            total_count = _extract_total_count(buffer)
            if total_count:
                total_pages_expected = math.ceil(total_count / ADS_PER_PAGE)
                logger.info(
                    "Total de anuncios no VivaReal: %d (~%d paginas).",
                    total_count, total_pages_expected,
                )

        raw_listings = _extract_listings(buffer)
        pages_visited += 1

        if not raw_listings:
            logger.info("Pagina %d sem anuncios — encerrando.", page)
            break

        page_records: list[dict] = []
        known_count = 0
        page_skipped = 0

        for raw in raw_listings:
            ad_id = str(raw.get("id", ""))
            total_raw += 1

            if ad_id in known_ids:
                known_count += 1
                continue

            parsed = _parse_listing(raw)

            # Filtro de bairro
            ad_hood = parsed.get("neighborhood") or "Desconhecido"
            if neighborhood and ad_hood != neighborhood:
                page_skipped += 1
                skipped_neighborhood[ad_hood] = skipped_neighborhood.get(ad_hood, 0) + 1
                continue

            page_records.append(parsed)
            known_ids.add(ad_id)

        new_records.extend(page_records)

        # Log detalhado
        elapsed = time.monotonic() - t_start
        display_max = total_pages_expected or max_pages
        parts = [
            f"Pag {page}/{display_max}",
            f"{len(raw_listings)} anuncios",
            f"{known_count} conhecidos",
        ]
        if page_skipped > 0:
            parts.append(f"{page_skipped} outro bairro")
        parts.append(f"{len(page_records)} novos")
        parts.append(f"acumulado={len(new_records)}")
        parts.append(f"tempo={_format_duration(elapsed)}")
        logger.info(" | ".join(parts))

        # Checkpoint
        if page - last_checkpoint >= CHECKPOINT_EVERY and new_records:
            _save_checkpoint(f"pag {page}")
            last_checkpoint = page

        # Condicao de parada incremental
        # So para quando a pagina inteira e conhecida: anuncios em destaque
        # aparecem fora de ordem no meio dos novos.
        if known_count and not page_records and not page_skipped and not full:
            logger.info(
                "Pagina %d sem novidades (%d conhecidos) — encerrando.",
                page, known_count,
            )
            should_stop = True

        # Condicao de parada por total de paginas
        if total_pages_expected and page >= total_pages_expected:
            logger.info("Todas as %d paginas coletadas.", total_pages_expected)
            should_stop = True

        if should_stop:
            break

        if page < max_pages:
            _sleep_with_jitter(delay)

    if total_raw == 0:
        raise RuntimeError(
            "Nenhum anuncio foi lido do VivaReal — bloqueio (HTTP 403) ou mudanca "
            "no site. O CSV nao foi alterado."
        )
    if incomplete:
        logger.warning("COLETA INCOMPLETA: a listagem foi interrompida na pagina %d.", page)

    t_listing = time.monotonic() - t_start
    logger.info(
        "Listagem concluida em %s: %d paginas, %d brutos, %d novos.",
        _format_duration(t_listing), pages_visited, total_raw, len(new_records),
    )

    if skipped_neighborhood:
        logger.info(
            "Bairros descartados: %s",
            ", ".join(f"{k}({v})" for k, v in sorted(
                skipped_neighborhood.items(), key=lambda x: -x[1]
            )[:10]),
        )

    # Montar DataFrame final
    df_new = pd.DataFrame(new_records)
    if not df_existing.empty and not df_new.empty:
        df = pd.concat([df_new, df_existing], ignore_index=True)
    elif not df_new.empty:
        df = df_new
    else:
        df = df_existing

    for col in CSV_COLUMNS:
        if col not in df.columns:
            df[col] = None
    df = df[CSV_COLUMNS]
    df = df.drop_duplicates(subset="id", keep="first")

    # --- Enriquecimento (sincrono, lotes de 50) ---
    if not skip_enrich and not df.empty:
        print("\n--- Iniciando enriquecimento (paginas individuais) ---")
        df = enrich_ads(df, output, session)

    # Reordenar colunas
    df = df[[c for c in CSV_COLUMNS if c in df.columns]]

    t_total = time.monotonic() - t_start

    # Resumo
    _print_summary(
        pages_visited=pages_visited,
        total_new=len(new_records),
        total_existing=len(df_existing),
        total_dedup=len(df),
        total_count=total_count,
        df=df,
        incremental=not full and len(df_existing) > 0,
        elapsed_seconds=t_total,
    )

    return df


# ---------------------------------------------------------------------------
# Resumo
# ---------------------------------------------------------------------------


def _print_summary(
    *,
    pages_visited: int,
    total_new: int,
    total_existing: int,
    total_dedup: int,
    total_count: int | None,
    df: pd.DataFrame,
    incremental: bool = False,
    elapsed_seconds: float = 0,
) -> None:
    print("\n" + "=" * 60)
    print("RESUMO DA COLETA — VIVAREAL")
    print("=" * 60)
    if incremental:
        print(f"Modo:                    INCREMENTAL")
        print(f"Registros no CSV antigo: {total_existing}")
        print(f"Novos anuncios coletados:{total_new}")
    else:
        print(f"Modo:                    COMPLETO")
        print(f"Anuncios coletados:      {total_new}")
    if total_count:
        print(f"Total no VivaReal:       {total_count}")
    print(f"Paginas visitadas:       {pages_visited}")
    print(f"Total final (dedup):     {total_dedup}")
    print(f"Tempo total:             {_format_duration(elapsed_seconds)}")

    if "enriched" in df.columns:
        enriched = (df["enriched"] == "Sim").sum()
        print(f"Enriquecidos:            {enriched}/{len(df)}")

    if "latitude" in df.columns:
        geo = df["latitude"].notna().sum()
        print(f"Com coordenadas:         {geo}/{len(df)}")

    if "amenities_imovel" in df.columns:
        with_ai = df["amenities_imovel"].notna().sum()
        with_ac = df["amenities_condominio"].notna().sum()
        print(f"Com amenities imovel:    {with_ai}/{len(df)}")
        print(f"Com amenities condominio:{with_ac}/{len(df)}")

    if "description" in df.columns:
        desc = df["description"].notna().sum()
        print(f"Com descricao:           {desc}/{len(df)}")

    if not df.empty and "neighborhood" in df.columns:
        hood_dist = df["neighborhood"].value_counts()
        print(f"\nDistribuicao por bairro (top 15 de {len(hood_dist)}):")
        for hood, count in hood_dist.head(15).items():
            print(f"  {hood:30s} {count:>4d}")
        if len(hood_dist) > 15:
            others = hood_dist.iloc[15:].sum()
            print(f"  {'(outros)':30s} {others:>4d}")

    if not df.empty and "listingType" in df.columns:
        lt_dist = df["listingType"].value_counts()
        print(f"\nTipo de imovel:")
        for lt, count in lt_dist.items():
            print(f"  {lt:30s} {count:>4d}")

    print("=" * 60)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Coleta apartamentos a venda no VivaReal — Natal-RN."
    )
    parser.add_argument(
        "--url", default=DEFAULT_URL,
        help="URL base da listagem VivaReal.",
    )
    parser.add_argument(
        "--neighborhood", default=None,
        help="Filtrar por bairro (default: todos).",
    )
    parser.add_argument(
        "--output", default="apartamentos-natal-vivareal-2026.csv",
        help="Caminho do CSV de saida.",
    )
    parser.add_argument(
        "--max-pages", type=int, default=25,
        help="Numero maximo de paginas (default: 25).",
    )
    parser.add_argument(
        "--delay", type=float, default=3.0,
        help="Delay base entre paginas em segundos (default: 3.0).",
    )
    parser.add_argument(
        "--datazap", action="store_true",
        help="Filtrar apenas imoveis com stamp Datazap (abaixo de mercado).",
    )
    parser.add_argument(
        "--full", action="store_true",
        help="Forcar coleta completa, ignorando CSV existente.",
    )
    parser.add_argument(
        "--skip-enrich", action="store_true",
        help="Pular enriquecimento (nao visitar paginas individuais).",
    )
    parser.add_argument(
        "-v", "--verbose", action="store_true",
        help="Ativa logging em nivel DEBUG.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Se --datazap, usa URL com filtro; senao usa --url (default = todos)
    url = DATAZAP_URL if args.datazap else args.url

    try:
        df = collect(
            base_url=url,
            neighborhood=args.neighborhood,
            max_pages=args.max_pages,
            delay=args.delay,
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
