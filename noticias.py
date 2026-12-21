"""
Monitor de noticias de minería – resumen por correo a las 7:00 y 15:00 (hora de Lima)
====================================================================================
Cómo funciona:
  1. RECOLECTAR (cron-job.org cada 30 min): lee los canales de titulares (RSS) de
     cada medio y unas pocas búsquedas de Google News; se queda solo con lo relevante
     (reglas fijas, abajo) y lo guarda en noticias.json. Se recolecta seguido porque
     algunos canales solo muestran sus últimos ~10 titulares.
  2. ALERTA (en la misma recolección): si aparece una noticia importante de una empresa
     cubierta (empresa + palabra de evento + medio de primer nivel), se envía al toque
     un correo [ALERTA NOTICIA]. Máximo una alerta por historia. Resultados, dividendos
     y bonos no alertan: ya llegan al instante como hecho de importancia (SMV/CMF).
  3. EDICIÓN (cron-job.org a las 7:00, antes de la apertura, y 15:00, al cierre): envía por correo lo recolectado que
     aún no se envió, agrupado por empresa (lo importante primero, ⚡ = ya alertado),
     con título, medio, hora y enlace. Al final dice qué fuentes no respondieron.
  4. HISTÓRICO: cada titular nuevo se agrega a historico_noticias.csv (en el
     repositorio), para abrirlo en Excel o Power BI.

Solo titulares y enlaces: no copia el texto de las notas.

    python noticias.py recolectar
    python noticias.py edicion
    python noticias.py prueba      -> envía [PRUEBA] con lo relevante de las últimas
                                      24 h y cuántos titulares leyó cada fuente;
                                      no guarda nada.
"""

from __future__ import annotations

import html
import json
import os
import re
import smtplib
import sys
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from urllib.parse import quote, urlparse

import feedparser
import requests

LIMA = timezone(timedelta(hours=-5))
ESTADO = Path(__file__).with_name("noticias.json")
TIMEOUT = 25
MAX_EDAD_H = 36           # titulares más antiguos que esto se ignoran
AVISAR_FUENTE_TRAS = 4    # fallas seguidas para que una fuente salga como "no respondió"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                         "(KHTML, like Gecko) Chrome/131.0 Safari/537.36",
           "Accept": "application/rss+xml, application/atom+xml, application/xml;q=0.9, "
                     "text/xml;q=0.8, */*;q=0.7",
           "Accept-Language": "es-PE,es;q=0.9,en;q=0.8"}

# ---------------------------------------------------------------------------
# EMPRESAS: "fuertes" basta con que aparezcan; "debiles" son nombres ambiguos
# (Buenaventura también es un puerto en Colombia; "Southern" o "CAP" son palabras
# comunes) y solo cuentan si en el mismo título aparece alguna palabra de "contexto".
# ---------------------------------------------------------------------------
EMPRESAS = [
    {"id": "BVN", "nombre": "Buenaventura",
     "fuertes": ["MINAS BUENAVENTURA", "BVN"],
     "debiles": ["BUENAVENTURA"],
     "contexto": ["MINA", "MINER", "ORO", "PLATA", "COBRE", "GOLD", "SILVER", "COPPER",
                  "YANACOCHA", "EL BROCAL", "SAN GABRIEL", "TROMPETERIA", "ACCION", "SHARES",
                  "STOCK", "UTILIDAD", "PRODUCCION", "EARNINGS"]},
    {"id": "CVERDE", "nombre": "Cerro Verde",
     "fuertes": ["CERRO VERDE"], "debiles": [], "contexto": []},
    {"id": "MINSUR", "nombre": "Minsur",
     "fuertes": ["MINSUR"], "debiles": [], "contexto": []},
    {"id": "SCCO", "nombre": "Southern Copper",
     "fuertes": ["SOUTHERN COPPER", "SOUTHERN PERU", "SCCO", "TIA MARIA"],
     "excluir": ["GREAT SOUTHERN"],           # Great Southern Copper es otra empresa
     "debiles": ["SOUTHERN"],
     "contexto": ["MINA", "MINER", "COBRE", "COPPER", "TOQUEPALA", "CUAJONE", "ILO",
                  "MEXICO", "GRUPO MEXICO", "PERU"]},
    {"id": "FCX", "nombre": "Freeport-McMoRan",
     "fuertes": ["FREEPORT-MCMORAN", "FREEPORT MCMORAN", "FCX"],
     "debiles": ["FREEPORT"],
     "contexto": ["COBRE", "COPPER", "GRASBERG", "MINA", "MINE", "MINING", "MINER",
                  "INDONESIA", "CERRO VERDE", "GOLD", "ORO"]},
    {"id": "SQM", "nombre": "SQM",
     "fuertes": ["SQM", "SOCIEDAD QUIMICA Y MINERA"], "debiles": [], "contexto": []},
    {"id": "CAP", "nombre": "CAP",
     "fuertes": ["GRUPO CAP", "CAP S.A.", "CAP MINERIA", "CAP ACERO", "HUACHIPATO",
                 "COMPANIA MINERA DEL PACIFICO"],
     "debiles": ["CAP", "CMP"],
     "contexto": ["ACERO", "HIERRO", "SIDERUR", "MINER", "MINERIA", "PELLET", "IRON",
                  "STEEL", "HUACHIPATO", "CHILE"]},
    {"id": "VAPORES", "nombre": "Vapores (CSAV)",
     "fuertes": ["SUD AMERICANA DE VAPORES", "CSAV"],
     "debiles": ["VAPORES"],
     "contexto": ["NAVIERA", "HAPAG", "QUINENCO", "LUKSIC", "ACCION", "DIVIDENDO",
                  "UTILIDAD", "SHIPPING", "IPSA"]},
    {"id": "HAPAG", "nombre": "Hapag-Lloyd",
     "fuertes": ["HAPAG-LLOYD", "HAPAG LLOYD"], "debiles": [], "contexto": []},
]

# Noticias del sector (sin empresa de la lista): basta con una palabra "minera" fuerte,
# o un metal precioso junto a una palabra de contexto (para no tomar "medalla de oro").
SECTOR_FUERTE = [
    "MINERIA", "MINERO", "MINERA", "MINERAS", "MINEROS", "MINING", "MINER ", "MINERS",
    "COBRE", "COPPER", "ZINC", "ESTANO", "LITIO", "LITHIUM", "MOLIBDENO", "MOLYBDENUM",
    "IRON ORE", "MINERAL DE HIERRO", "CODELCO", "ANTAMINA", "LAS BAMBAS", "QUELLAVECO",
    "MINEM", "COCHILCO", "SONAMI", "SNMPE", "CONCENTRADO", "FUNDICION", "SMELTER",
    # grandes mineras y pares (sus noticias mueven el sector aunque el título no diga
    # "minería"). No se incluyen "Vale" ni "Volcan": son palabras comunes en español.
    "BARRICK", "NEWMONT", "ANGLO AMERICAN", "GLENCORE", "BHP", "RIO TINTO", "TECK",
    "ANTOFAGASTA", "FIRST QUANTUM", "HUDBAY", "HOCHSCHILD", "NEXA RESOURCES", "AGNICO",
    "KINROSS", "ZIJIN", "LUNDIN", "FIRST MAJESTIC", "PAN AMERICAN SILVER", "ENDEAVOUR SILVER",
    "ALBEMARLE", "ARCADIUM", "TIANQI", "GANFENG", "CHINALCO", "MMG", "IVANHOE",
]
PRECIOSOS = ["ORO", "GOLD", "PLATA", "SILVER"]
CONTEXTO_PRECIOSOS = ["ONZA", "OUNCE", "PRECIO", "PRICE", "PRODUCCION", "PRODUCTION",
                      "MINA", "MINE", "METAL", "FUTUROS", "FUTURES", "RECORD", "COTIZA"]
EXCLUIR = ["MEDALLA", "FUTBOL", "HOROSCOPO", "CRUCERO", "CRUISE", "ROBO", "ROBA", "HURTO",
           "DELINCUEN", "BANDA CRIMINAL",
           # páginas de cotización y opciones (Yahoo, etc.) y homónimos no mineros
           "HISTORICAL PRICES", "STOCK PRICE", "OPTION CHAIN", "CALL (", "PUT (",
           "COPPER EQUITIES"]

# ---------------------------------------------------------------------------
# ALERTAS: palabras de EVENTO (lo que mueve el precio o la tesis de una empresa).
# Se comparan como inicio de palabra: "ADQUI" toma adquiere, adquisición, adquirir.
# ---------------------------------------------------------------------------
EVENTO = [
    # M&A y transacciones
    "ADQUI", "COMPRA", "VENDE", "VENTA DE", "FUSION", "OPA", "OFERTA POR", "ACUERDO",
    "ALIANZA", "JOINT VENTURE", "PARTICIPACION", "ACQUI", "MERGER", "TAKEOVER", "BID FOR",
    "STAKE", "DEAL",
    # Operación
    "HUELGA", "PARO ", "PARALIZ", "BLOQUEO", "CONFLICTO", "ACCIDENTE", "FALLEC", "DERRAME",
    "CIERRE", "SUSPEN", "FUERZA MAYOR", "STRIKE", "HALT", "SUSPEND", "ACCIDENT", "SPILL",
    "FORCE MAJEURE", "SHUTDOWN",
    # Producción y guía
    "PRODUCCION", "PRODUCTION", "OUTPUT",
    # Permisos, regulación y litigios
    "PERMISO", "EIA", "LICENCIA", "APRUEBA", "AUTORIZA", "SANCION", "MULTA", "OEFA",
    "DEMANDA", "ARBITRAJE", "REGALIA", "PERMIT", "APPROV", "FINE", "LAWSUIT", "ROYALT",
    # Gobierno corporativo
    "RENUNCIA", "NOMBRA", "NUEVO CEO", "GERENTE GENERAL", "DIRECTORIO", "SUCEDER",
    "RESIGN", "APPOINT", "CEO",
    # Analistas y calificadoras (un banco o una palabra de recomendación; "eleva" sola
    # no sirve: "eleva su dividendo", "eleva su producción")
    "RECOMENDACION", "PRECIO OBJETIVO", "SOBREPONDERAR", "INFRAPONDERAR", "CALIFICACION",
    "UPGRADE", "DOWNGRADE", "PRICE TARGET", "OVERWEIGHT", "UNDERWEIGHT", "MOODY", "FITCH",
    "JP MORGAN", "JPMORGAN", "GOLDMAN", "MORGAN STANLEY", "BANK OF AMERICA", "BOFA", "CITI ",
    "UBS", "BTG", "SCOTIABANK", "BARCLAYS", "JEFFERIES", "BERNSTEIN",
]
# Resultados, capital y deuda: NO disparan alerta, porque la empresa los publica como
# hecho de importancia (SMV) o hecho esencial (CMF) y eso ya llega al instante por el
# monitor de hechos. En el resumen sí salen arriba y en negrita.
EVENTO_SOLO_RESUMEN = [
    "RESULTADOS", "UTILIDAD", "GANANCIA", "PERDIDA", "EBITDA", "DIVIDENDO", "RECOMPRA",
    "BONOS", "EMISION", "FINANCIAMIENTO", "GUIDANCE", "EARNINGS", "PROFIT", "NET LOSS",
    "DIVIDEND", "BUYBACK", "BOND",
]
# Medios de primer nivel: solo estos pueden disparar una alerta inmediata.
PRIMER_NIVEL = {
    "gestion.pe", "elcomercio.pe", "semanaeconomica.com", "rumbominero.com", "df.cl",
    "elmercurio.com", "latercera.com", "bnamericas.com", "reuters.com", "bloomberg.com",
    "bloomberglinea.com", "wsj.com", "ft.com", "andina.pe", "mch.cl", "mining.com",
    "kitco.com",
}
MAX_ALERTAS_DIA = 12       # tope de seguridad: después, lo demás va solo al resumen
VENTANA_ALERTA_H = 6       # solo se alertan titulares detectados en las últimas 6 h
HISTORICO = Path(__file__).with_name("historico_noticias.csv")

# ---------------------------------------------------------------------------
# FUENTES
# ---------------------------------------------------------------------------
# Canales propios de cada medio (verificados el 18/12/2026, salvo donde se indica).
FEEDS = [
    {"nombre": "Semana Económica", "url": "https://semanaeconomica.com/feed",
     "enlace_por_busqueda": "semanaeconomica.com"},   # su enlace lleva a una sección rota
    {"nombre": "Gestión", "url": "https://gestion.pe/arc/outboundfeeds/rss/?outputType=xml"},
    {"nombre": "El Comercio", "url": "https://elcomercio.pe/arc/outboundfeeds/rss/?outputType=xml"},  # mismo sistema que Gestión
    {"nombre": "Rumbo Minero", "url": "https://www.rumbominero.com/feed/"},
    {"nombre": "Diario Financiero", "url": "https://www.df.cl/noticias/site/list/port/rss.xml"},
    {"nombre": "Mining.com", "url": "https://www.mining.com/feed/"},   # sin verificar aún
    {"nombre": "Yahoo Finance",
     "url": "https://feeds.finance.yahoo.com/rss/2.0/headline?s=BVN,SCCO,FCX,SQM&region=US&lang=en-US"},
]

# Búsquedas de Google News (pocas y combinadas: Google limita las consultas seguidas).
GN_REGION = {"PE": ("es-419", "PE", "PE:es-419"), "CL": ("es-419", "CL", "CL:es-419"),
             "US": ("en-US", "US", "US:en")}
BUSQUEDAS = [
    # grupo A (recolección de los :15 y las ediciones) / grupo B (recolección de los :45).
    # Así cada recolección hace solo 4–5 búsquedas: Google bloquea si son muchas seguidas.
    ("A", "Google News: empresas Perú", '"Buenaventura" OR "Cerro Verde" OR "Minsur" OR '
     '"Southern Copper" OR "Southern Perú" when:2d', "PE"),
    ("A", "Google News: empresas Chile", '"SQM" OR "Grupo CAP" OR "CAP S.A." OR "CSAV" OR '
     '"Sud Americana de Vapores" OR "Hapag-Lloyd" when:2d', "CL"),
    ("A", "Google News: minería Perú", "minería Perú (cobre OR oro OR zinc OR proyecto) when:1d", "PE"),
    ("A", "El Mercurio y BNamericas", "(site:elmercurio.com OR site:bnamericas.com) "
     "(minería OR minera OR cobre OR litio OR SQM OR Codelco)", "CL"),
    ("A", "Semana Económica (vía Google)", 'site:semanaeconomica.com (minería OR minera OR cobre OR '
     'oro OR Minsur OR Buenaventura OR Southern OR "Cerro Verde")', "PE"),
    ("B", "Google News: empresas (inglés)", '"Freeport-McMoRan" OR "Southern Copper" OR '
     '"Buenaventura" OR "SQM" OR "Hapag-Lloyd" when:2d', "US"),
    ("B", "Google News: minería Chile", "minería Chile (cobre OR litio OR Codelco) when:1d", "CL"),
    ("B", "Wood Mackenzie y Mining.com", "(site:woodmac.com OR site:mining.com) "
     "(copper OR mining OR lithium OR gold OR metals)", "US"),
    # Kitco y WSJ aparte y solo del último día: el WSJ publica tanto que taparía al resto
    # (la búsqueda devuelve como máximo 100 resultados).
    ("B", "Kitco y WSJ", "(site:kitco.com OR site:wsj.com) (copper OR gold OR silver OR lithium "
     'OR mining OR miner OR Freeport OR "Southern Copper" OR SQM OR "Hapag-Lloyd") when:1d', "US"),
]
PAUSA_GOOGLE_S = 8
# De Google News solo se aceptan estos medios (evita radios locales, Facebook, etc.).
MEDIOS_CONFIABLES = {
    "gestion.pe", "elcomercio.pe", "semanaeconomica.com", "rumbominero.com", "andina.pe",
    "larepublica.pe", "infobae.com", "energiminas.com", "iimp.org.pe", "mineriaenlinea.pe",
    "bnamericas.com", "df.cl", "elmercurio.com", "latercera.com", "emol.com", "mch.cl",
    "reporteminero.cl", "portalminero.com", "redimin.cl", "diarioestrategia.cl",
    "americaeconomia.com", "bloomberglinea.com", "reuters.com", "bloomberg.com", "ft.com",
    "wsj.com", "cnbc.com", "apnews.com", "mining.com", "mining-journal.com",
    "miningweekly.com", "kitco.com", "spglobal.com", "fastmarkets.com", "argusmedia.com",
    "woodmac.com", "finance.yahoo.com", "investing.com", "marketscreener.com", "nasdaq.com",
    "businesswire.com", "prnewswire.com", "globenewswire.com", "barrons.com",
    "seatrade-maritime.com", "joc.com", "splash247.com", "lloydslist.com", "hellenicshippingnews.com",
}


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------
def log(msg: str) -> None:
    print(f"[{datetime.now(LIMA):%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


def ahora_lima() -> datetime:
    return datetime.now(LIMA)


def normalizar(texto: str) -> str:
    t = unicodedata.normalize("NFKD", html.unescape(texto or ""))
    t = "".join(c for c in t if not unicodedata.combining(c))
    return " " + re.sub(r"\s+", " ", t.upper()).strip() + " "


def contiene(texto_norm: str, palabra: str) -> bool:
    """Palabra completa (o inicio de palabra si termina sin espacio en la lista)."""
    p = re.escape(palabra.strip())
    if palabra.endswith(" "):
        return re.search(rf"(?<![A-Z0-9]){p}(?![A-Z0-9])", texto_norm) is not None
    return re.search(rf"(?<![A-Z0-9]){p}", texto_norm) is not None


def palabra_exacta(texto_norm: str, palabra: str) -> bool:
    p = re.escape(palabra)
    return re.search(rf"(?<![A-Z0-9]){p}(?![A-Z0-9])", texto_norm) is not None


def empresas_en(titulo: str) -> list[str]:
    t = normalizar(titulo)
    ids = []
    for e in EMPRESAS:
        if any(palabra_exacta(t, x) for x in e.get("excluir", [])):
            continue
        if any(palabra_exacta(t, a) for a in e["fuertes"]):
            ids.append(e["id"])
        elif any(palabra_exacta(t, a) for a in e["debiles"]) and \
                any(contiene(t, c) for c in e["contexto"]):
            ids.append(e["id"])
    return ids


def es_relevante(titulo: str) -> tuple[bool, list[str]]:
    t = normalizar(titulo)
    if any(contiene(t, x) for x in EXCLUIR):
        return False, []
    ids = empresas_en(titulo)
    if ids:
        return True, ids
    if any(contiene(t, x) for x in SECTOR_FUERTE):
        return True, []
    if any(palabra_exacta(t, x) for x in PRECIOSOS) and any(contiene(t, c) for c in CONTEXTO_PRECIOSOS):
        return True, []
    return False, []


STOP = set("DE LA EL LOS LAS EN Y A POR PARA CON DEL AL SU SUS UN UNA SE QUE ES O "
           "THE OF TO IN AND FOR ON WITH AT BY AS IS A AN FROM".split())


def tokens(titulo: str) -> set[str]:
    t = re.sub(r"[^A-Z0-9 ]", " ", normalizar(titulo))
    return {w for w in t.split() if w not in STOP and len(w) > 1}


def similares(a: str, b: str) -> bool:
    ta, tb = tokens(a), tokens(b)
    if not ta or not tb:
        return False
    return len(ta & tb) / len(ta | tb) >= 0.55


def dominio(url: str) -> str:
    d = urlparse(url or "").netloc.lower()
    return d[4:] if d.startswith("www.") else d


def medio_confiable(url_medio: str) -> bool:
    d = dominio(url_medio)
    return any(d == m or d.endswith("." + m) for m in MEDIOS_CONFIABLES)


def es_evento_alerta(titulo: str) -> bool:
    t = normalizar(titulo)
    return any(contiene(t, x) for x in EVENTO)


def es_evento(titulo: str) -> bool:
    """Importante para el resumen (negrita y arriba): eventos de alerta + resultados/capital."""
    t = normalizar(titulo)
    return es_evento_alerta(titulo) or any(contiene(t, x) for x in EVENTO_SOLO_RESUMEN)


def es_primer_nivel(enlace: dict) -> bool:
    d = enlace.get("dominio", "")
    return any(d == m or d.endswith("." + m) for m in PRIMER_NIVEL)


GENERICAS = set("PERU CHILE LIMA MEXICO CHINA CANADA AREQUIPA MOQUEGUA TACNA CUSCO APURIMAC "
                "JUNIN PASCO ANCASH CAJAMARCA ANTOFAGASTA ATACAMA SANTIAGO PROYECTO MINERA "
                "MINERO MINERIA MINA EMPRESA ANUNCIA MILLONES US NUEVO NUEVA PLAN ESTE ESTA "
                "SOBRE TRAS ANTE PARA SEGUN COBRE ORO PLATA COPPER GOLD MINING".split())
ALIAS_TOKENS = {w for e in EMPRESAS for a in e["fuertes"] + e["debiles"] for w in tokens(a)}


def _distintivas(t: str) -> set[str]:
    return {w for w in tokens(t) if len(w) >= 4 and w not in GENERICAS
            and w not in ALIAS_TOKENS
            and not any(w.startswith(x.strip()) for x in EVENTO + EVENTO_SOLO_RESUMEN)}


def _nombres_propios(t: str) -> set[str]:
    """Palabras con mayúscula inicial que no abren el título (proyectos, lugares,
    contrapartes: 'Lacsha', 'Zim', 'Latin Metals')."""
    palabras = re.findall(r"[A-Za-zÁÉÍÓÚÑáéíóúñÜü]+", t)[1:]
    return {w for w in tokens(" ".join(p for p in palabras if p[0].isupper()))
            if len(w) >= 3 and w not in GENERICAS and w not in ALIAS_TOKENS
            and not any(w.startswith(x.strip()) for x in EVENTO)}


def misma_historia(a: str, b: str) -> bool:
    """Dos titulares distintos sobre el mismo hecho: comparten un nombre propio, o 2+
    palabras distintivas (sin contar la empresa, palabras de evento ni genéricas)."""
    return bool(_nombres_propios(a) & _nombres_propios(b)) or \
        len(_distintivas(a) & _distintivas(b)) >= 2


def fecha_de(entry) -> datetime | None:
    for k in ("published_parsed", "updated_parsed"):
        v = entry.get(k)
        if v:
            return datetime(*v[:6], tzinfo=timezone.utc)
    return None


# ---------------------------------------------------------------------------
# Lectura de fuentes
# ---------------------------------------------------------------------------
class LimiteGoogle(RuntimeError):
    pass


def descargar(session: requests.Session, url: str) -> bytes:
    ultimo = None
    for intento in range(2):
        try:
            r = session.get(url, timeout=TIMEOUT)
            if r.status_code == 429 and "news.google.com" in url:
                raise LimiteGoogle("Google News limitó las consultas (429)")
            if r.status_code == 429:
                raise RuntimeError("el sitio limitó las consultas (429)")
            r.raise_for_status()
            return r.content
        except LimiteGoogle:
            raise
        except Exception as e:
            ultimo = e
            time.sleep(3)
    raise RuntimeError(f"no respondió: {ultimo}")


def titular(titulo, fuente, url, fecha, ids, dom=""):
    return {"titulo": titulo, "fuente": fuente, "url": url, "dominio": dom,
            "fecha": fecha.isoformat() if fecha else None, "empresas": ids}


def leer_feed(session, f: dict, ahora: datetime) -> tuple[list[dict], int]:
    d = feedparser.parse(descargar(session, f["url"]))
    if not d.entries:
        raise RuntimeError("el canal no trajo titulares")
    salida = []
    for e in d.entries:
        titulo = html.unescape((e.get("title") or "").strip())
        fecha = fecha_de(e)
        if not titulo or (fecha and ahora - fecha > timedelta(hours=MAX_EDAD_H)):
            continue
        ok, ids = es_relevante(titulo)
        if not ok:
            continue
        if f.get("enlace_por_busqueda"):
            url = ("https://www.google.com/search?q=" +
                   quote(f'site:{f["enlace_por_busqueda"]} "{titulo}"'))
        else:
            url = e.get("link", "")
        salida.append(titular(titulo, f["nombre"], url, fecha, ids, dominio(f["url"])))
    return salida, len(d.entries)


def leer_google(session, nombre: str, q: str, region: str, ahora: datetime) -> tuple[list[dict], int]:
    hl, gl, ceid = GN_REGION[region]
    url = (f"https://news.google.com/rss/search?q={quote(q)}&hl={hl}&gl={gl}&ceid={ceid}")
    d = feedparser.parse(descargar(session, url))
    salida = []
    for e in d.entries:
        src = e.get("source") or {}
        medio, url_medio = src.get("title", ""), src.get("href", "")
        titulo = html.unescape((e.get("title") or "").strip())
        if medio and titulo.endswith(" - " + medio):
            titulo = titulo[: -len(" - " + medio)].strip()
        fecha = fecha_de(e)
        if not titulo or not medio_confiable(url_medio):
            continue
        if fecha and ahora - fecha > timedelta(hours=MAX_EDAD_H):
            continue
        ok, ids = es_relevante(titulo)
        if ok:
            salida.append(titular(titulo, medio, e.get("link", ""), fecha, ids, dominio(url_medio)))
    return salida, len(d.entries)


def grupo_de(ahora: datetime) -> str:
    return "A" if ahora.minute < 30 else "B"


def recolectar_todo(ahora: datetime, grupos: str | None = None,
                    pausa: float | None = None) -> tuple[list[dict], dict]:
    """Devuelve (titulares relevantes, estado por fuente {nombre: (ok, leidos|error)}).
    grupos: qué búsquedas de Google hacer ("A", "B" o "AB"); por defecto, según la hora."""
    grupos = grupos or grupo_de(ahora)
    pausa = PAUSA_GOOGLE_S if pausa is None else pausa
    session = requests.Session()
    session.headers.update(HEADERS)
    titulares, estado = [], {}
    for f in FEEDS:
        try:
            t, n = leer_feed(session, f, ahora)
            titulares += t
            estado[f["nombre"]] = (True, n)
            log(f"{f['nombre']}: {n} titulares leídos, {len(t)} relevantes")
        except Exception as e:
            estado[f["nombre"]] = (False, str(e)[:150])
            log(f"ERROR {f['nombre']}: {e}")
    google_bloqueado = None
    for grupo, nombre, q, region in BUSQUEDAS:
        if grupo not in grupos:
            continue
        if google_bloqueado:
            estado[nombre] = (False, google_bloqueado)
            continue
        try:
            t, n = leer_google(session, nombre, q, region, ahora)
            titulares += t
            estado[nombre] = (True, n)
            log(f"{nombre}: {n} titulares leídos, {len(t)} relevantes (medios confiables)")
        except LimiteGoogle as e:
            google_bloqueado = str(e)
            estado[nombre] = (False, google_bloqueado)
            log(f"ERROR {nombre}: {e}; se omiten las demás búsquedas de Google en esta vuelta")
        except Exception as e:
            estado[nombre] = (False, str(e)[:150])
            log(f"ERROR {nombre}: {e}")
        time.sleep(pausa)
    return titulares, estado


# ---------------------------------------------------------------------------
# Estado (noticias.json): titulares agrupados, sin repetir
# ---------------------------------------------------------------------------
def cargar_estado() -> dict:
    try:
        e = json.loads(ESTADO.read_text(encoding="utf-8"))
    except FileNotFoundError:
        e = {}
    e.setdefault("items", [])
    e.setdefault("fuentes", {})
    e.setdefault("ultima_edicion", None)
    return e


def guardar_estado(e: dict, ahora: datetime) -> None:
    limite_enviados = ahora - timedelta(days=3)
    limite_todos = ahora - timedelta(days=7)

    def vigente(it):
        visto = datetime.fromisoformat(it["visto"])
        if visto < limite_todos:
            return False
        return not (it["enviado"] and visto < limite_enviados)

    e["items"] = [it for it in e["items"] if vigente(it)]
    ESTADO.write_text(json.dumps(e, ensure_ascii=False, indent=1), encoding="utf-8")


def agregar(e: dict, nuevos: list[dict], ahora: datetime) -> list[dict]:
    """Agrega titulares; si es la misma noticia que uno guardado (mismo enlace o
    título muy parecido), solo suma el medio como enlace adicional."""
    agregados = []
    for n in nuevos:
        existente = None
        for it in e["items"]:
            if any(l["url"] == n["url"] for l in it["enlaces"]) or similares(it["titulo"], n["titulo"]):
                existente = it
                break
        if existente:
            if not any(l["fuente"] == n["fuente"] for l in existente["enlaces"]) and \
                    not any(l["url"] == n["url"] for l in existente["enlaces"]):
                existente["enlaces"].append({"fuente": n["fuente"], "url": n["url"],
                                             "dominio": n.get("dominio", "")})
            for i in n["empresas"]:
                if i not in existente["empresas"]:
                    existente["empresas"].append(i)
            continue
        item = {"titulo": n["titulo"], "fecha": n["fecha"], "visto": ahora.isoformat(),
                "empresas": list(n["empresas"]), "enviado": False, "alertado": False,
                "evento": es_evento(n["titulo"]), "evento_alerta": es_evento_alerta(n["titulo"]),
                "enlaces": [{"fuente": n["fuente"], "url": n["url"], "dominio": n.get("dominio", "")}]}
        e["items"].append(item)
        agregados.append(item)
    return agregados


def actualizar_fuentes(e: dict, estado_fuentes: dict, ahora: datetime) -> None:
    for nombre, (ok, info) in estado_fuentes.items():
        f = e["fuentes"].setdefault(nombre, {"fallas": 0})
        if ok:
            f["fallas"], f["ultimo_ok"] = 0, ahora.isoformat()
        else:
            f["fallas"] = f.get("fallas", 0) + 1
            f["ultimo_error"] = info


# ---------------------------------------------------------------------------
# Correo
# ---------------------------------------------------------------------------
ORDEN = [e["id"] for e in EMPRESAS]
NOMBRE = {e["id"]: e["nombre"] for e in EMPRESAS}


def agrupar(items: list[dict]) -> list[tuple[str, list[dict]]]:
    grupos = {}
    for it in items:
        clave = next((i for i in ORDEN if i in it["empresas"]), "SECTOR")
        grupos.setdefault(clave, []).append(it)
    for lst in grupos.values():
        lst.sort(key=lambda x: x["fecha"] or x["visto"], reverse=True)
        lst.sort(key=lambda x: not x.get("evento", False))   # lo importante primero
    orden = [k for k in ORDEN if k in grupos] + (["SECTOR"] if "SECTOR" in grupos else [])
    return [(NOMBRE.get(k, "Sector minero y metales"), grupos[k]) for k in orden]


def hora_txt(it) -> str:
    f = it["fecha"] or it["visto"]
    return datetime.fromisoformat(f).astimezone(LIMA).strftime("%d/%m %H:%M")


def construir_correo(items, fuentes_caidas, titulo_edicion, prueba, extra_texto=""):
    grupos = agrupar(items)
    asunto = (f"{'[PRUEBA] ' if prueba else ''}[NOTICIAS] Minería – {titulo_edicion} – "
              f"{len(items)} titular{'es' if len(items) != 1 else ''}")
    # Texto plano (respaldo)
    lineas = [f"Resumen de noticias – {titulo_edicion}", ""]
    if not items:
        lineas.append("Sin titulares relevantes desde la edición anterior.")
    for g, lst in grupos:
        lineas += [g.upper(), ""]
        for it in lst:
            medios = " | ".join(l["fuente"] for l in it["enlaces"])
            marca = "⚡ " if it.get("alertado") else ""
            lineas.append(f"• {marca}{it['titulo']} ({medios}, {hora_txt(it)})")
            lineas.append(f"  {it['enlaces'][0]['url']}")
        lineas.append("")
    if fuentes_caidas:
        lineas += ["No respondieron (se revisan de nuevo en la próxima vuelta): " +
                   ", ".join(fuentes_caidas), ""]
    if extra_texto:
        lineas += [extra_texto, ""]
    lineas.append("Solo titulares y enlaces. Horas en hora de Lima. ⚡ = ya enviado como alerta.")
    # HTML
    h = [f"<div style='font-family:Arial,sans-serif;font-size:14px;color:#222'>"
         f"<p style='font-size:16px'><b>Resumen de noticias – {html.escape(titulo_edicion)}</b></p>"]
    if not items:
        h.append("<p>Sin titulares relevantes desde la edición anterior.</p>")
    for g, lst in grupos:
        h.append(f"<p style='margin:18px 0 6px;font-size:15px;border-bottom:1px solid #ccc'>"
                 f"<b>{html.escape(g)}</b></p><ul style='margin-top:4px;padding-left:18px'>")
        for it in lst:
            principal = it["enlaces"][0]
            otros = ", ".join(f"<a href='{html.escape(l['url'])}'>{html.escape(l['fuente'])}</a>"
                              for l in it["enlaces"][1:])
            marca = "⚡ " if it.get("alertado") else ""
            negrita = ("<b>", "</b>") if it.get("evento") else ("", "")
            h.append(f"<li style='margin-bottom:6px'>{marca}<a href='{html.escape(principal['url'])}'>"
                     f"{negrita[0]}{html.escape(it['titulo'])}{negrita[1]}</a> <span style='color:#777'>– "
                     f"{html.escape(principal['fuente'])}, {hora_txt(it)}</span>"
                     + (f"<br><span style='color:#777;font-size:12px'>También en: {otros}</span>"
                        if otros else "") + "</li>")
        h.append("</ul>")
    if fuentes_caidas:
        h.append("<p style='color:#a00;font-size:12px'>No respondieron (se revisan de nuevo en "
                 "la próxima vuelta): " + html.escape(", ".join(fuentes_caidas)) + "</p>")
    if extra_texto:
        h.append("<pre style='font-size:12px;color:#555'>" + html.escape(extra_texto) + "</pre>")
    h.append("<p style='color:#999;font-size:11px'>Solo titulares y enlaces. Horas en hora de "
             "Lima. ⚡ = ya enviado como alerta; en negrita, noticias con un evento "
             "(adquisición, resultados, huelga, permisos, etc.).</p></div>")
    usuario = os.environ["GMAIL_USER"]
    msg = EmailMessage()
    msg["Subject"] = asunto
    msg["From"] = f"Monitor de Noticias <{usuario}>"
    msg["To"] = ", ".join(d.strip() for d in os.environ["EMAIL_TO"].split(",") if d.strip())
    msg.set_content("\n".join(lineas))
    msg.add_alternative("".join(h), subtype="html")
    return msg


def construir_alerta(it: dict) -> EmailMessage:
    empresa = NOMBRE.get(next((i for i in ORDEN if i in it["empresas"]), ""), "")
    lineas = [it["titulo"], "", f"Empresa: {empresa}", f"Publicado: {hora_txt(it)} (hora de Lima)", ""]
    for l in it["enlaces"]:
        lineas += [f"{l['fuente']}: {l['url']}"]
    lineas += ["", "Alerta automática del monitor de noticias (empresa cubierta + evento + "
               "medio de primer nivel). También saldrá en el próximo resumen, marcada con ⚡."]
    h = (f"<div style='font-family:Arial,sans-serif;font-size:14px'>"
         f"<p style='font-size:16px'><b>{html.escape(it['titulo'])}</b></p>"
         f"<p>Empresa: {html.escape(empresa)}<br>Publicado: {hora_txt(it)} (hora de Lima)</p><p>"
         + "<br>".join(f"<a href='{html.escape(l['url'])}'>{html.escape(l['fuente'])}</a>"
                       for l in it["enlaces"])
         + "</p><p style='color:#999;font-size:11px'>Alerta automática (empresa cubierta + "
           "evento + medio de primer nivel). También saldrá en el próximo resumen, con ⚡.</p></div>")
    usuario = os.environ["GMAIL_USER"]
    msg = EmailMessage()
    msg["Subject"] = f"[ALERTA NOTICIA] {empresa} – {it['titulo'][:110]}"
    msg["From"] = f"Monitor de Noticias <{usuario}>"
    msg["To"] = ", ".join(d.strip() for d in os.environ["EMAIL_TO"].split(",") if d.strip())
    msg.set_content("\n".join(lineas))
    msg.add_alternative(h, subtype="html")
    return msg


def candidatos_alerta(e: dict, ahora: datetime) -> list[dict]:
    """Titulares que merecen alerta inmediata y aún no la tuvieron."""
    limite = ahora - timedelta(hours=VENTANA_ALERTA_H)
    alertados_recientes = [it for it in e["items"] if it.get("alertado")
                           and datetime.fromisoformat(it["visto"]) >= ahora - timedelta(hours=24)]
    salida = []
    for it in e["items"]:
        if it.get("alertado") or it.get("no_alertar") or it["enviado"] or not it["empresas"] \
                or not it.get("evento_alerta"):
            continue
        if datetime.fromisoformat(it["visto"]) < limite:
            continue
        if it["fecha"] and datetime.fromisoformat(it["fecha"]) < limite:
            continue                               # publicada hace más de 6 h: solo resumen
        if not any(es_primer_nivel(l) for l in it["enlaces"]):
            continue
        previas = alertados_recientes + salida
        if any(set(p["empresas"]) & set(it["empresas"]) and misma_historia(p["titulo"], it["titulo"])
               for p in previas):
            it["alertado"] = "misma_historia"      # ya se alertó esta historia con otro titular
            continue
        salida.append(it)
    return salida


CSV_COLUMNAS = ["fecha_publicacion", "detectado", "empresas", "evento", "titulo", "medio", "enlace"]


def agregar_historico(items: list[dict]) -> None:
    import csv
    nuevo = not HISTORICO.exists()
    with HISTORICO.open("a", encoding="utf-8-sig" if nuevo else "utf-8", newline="") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(CSV_COLUMNAS)
        for it in items:
            pub = it["fecha"] or it["visto"]
            w.writerow([
                datetime.fromisoformat(pub).astimezone(LIMA).strftime("%Y-%m-%d %H:%M"),
                datetime.fromisoformat(it["visto"]).astimezone(LIMA).strftime("%Y-%m-%d %H:%M"),
                "; ".join(NOMBRE[i] for i in it["empresas"] if i in NOMBRE) or "Sector",
                "sí" if it.get("evento") else "no",
                it["titulo"], it["enlaces"][0]["fuente"], it["enlaces"][0]["url"],
            ])


def enviar(msg: EmailMessage) -> None:
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=60) as s:
        s.login(os.environ["GMAIL_USER"], os.environ["GMAIL_APP_PASSWORD"].replace(" ", ""))
        s.send_message(msg)


def titulo_edicion(ahora: datetime) -> str:
    nombre = "7:00 am" if ahora.hour < 11 else "3:00 pm"
    return f"{nombre} {ahora:%d/%m}"


# ---------------------------------------------------------------------------
# Modos
# ---------------------------------------------------------------------------
def modo_recolectar() -> int:
    ahora = ahora_lima()
    e = cargar_estado()
    primera_vez = not e.get("alertas_activas")
    nuevos, estado_fuentes = recolectar_todo(ahora)
    agregados = agregar(e, nuevos, ahora)
    actualizar_fuentes(e, estado_fuentes, ahora)
    # Alertas inmediatas (la primera recolección solo registra, para no disparar
    # alertas de noticias de ayer).
    if primera_vez:
        for it in e["items"]:
            it["no_alertar"] = True                # lo de antes de activar el monitor
    alertas = [] if primera_vez else candidatos_alerta(e, ahora)
    hoy = ahora.strftime("%Y-%m-%d")
    enviadas_hoy = e.setdefault("alertas_por_dia", {}).get(hoy, 0)
    for it in alertas:
        if enviadas_hoy >= MAX_ALERTAS_DIA:
            log(f"Tope de {MAX_ALERTAS_DIA} alertas del día: '{it['titulo'][:60]}' va solo al resumen")
            continue
        try:
            enviar(construir_alerta(it))
            it["alertado"] = True
            enviadas_hoy += 1
            log(f"ALERTA enviada: {it['titulo'][:90]}")
        except Exception as ex:
            log(f"ERROR enviando alerta (se reintenta en la próxima vuelta): {ex}")
    e["alertas_por_dia"] = {hoy: enviadas_hoy}
    e["alertas_activas"] = True
    if agregados:
        agregar_historico(agregados)
    guardar_estado(e, ahora)
    log(f"Recolección: {len(agregados)} titular(es) nuevo(s); pendientes de enviar: "
        f"{sum(not it['enviado'] for it in e['items'])}")
    return 0


def modo_edicion() -> int:
    modo_recolectar()                         # última recolección antes de enviar
    ahora = ahora_lima()
    e = cargar_estado()
    pendientes = [it for it in e["items"] if not it["enviado"]]
    caidas = [n for n, f in e["fuentes"].items() if f.get("fallas", 0) >= AVISAR_FUENTE_TRAS]
    enviar(construir_correo(pendientes, caidas, titulo_edicion(ahora), prueba=False))
    for it in pendientes:
        it["enviado"] = True
    e["ultima_edicion"] = ahora.isoformat()
    guardar_estado(e, ahora)
    log(f"Edición enviada con {len(pendientes)} titular(es)")
    return 0


def modo_prueba() -> int:
    ahora = ahora_lima()
    global MAX_EDAD_H
    MAX_EDAD_H = 24
    nuevos, estado_fuentes = recolectar_todo(ahora, grupos="AB", pausa=10)
    e = {"items": [], "fuentes": {}}
    agregar(e, nuevos, ahora)
    for it in e["items"]:
        it["visto"] = ahora.isoformat()
    global VENTANA_ALERTA_H
    VENTANA_ALERTA_H = 24
    serian = candidatos_alerta(e, ahora)
    for it in serian:
        it["alertado"] = True                      # para verlas con ⚡ en el correo de prueba
    resumen = (f"Habrían sido ALERTA inmediata ({len(serian)}):\n" +
               ("\n".join(f"  ⚡ {it['titulo']}" for it in serian) or "  (ninguna)") + "\n\n")
    resumen += "Fuentes en esta prueba:\n" + "\n".join(
        f"  {'OK ' if ok else 'ERR'} {n}: " + (f"{info} titulares leídos" if ok else info)
        for n, (ok, info) in estado_fuentes.items())
    caidas = [n for n, (ok, _) in estado_fuentes.items() if not ok]
    enviar(construir_correo(e["items"], caidas, f"prueba {ahora:%d/%m %H:%M}", prueba=True,
                            extra_texto=resumen))
    log(f"Prueba enviada con {len(e['items'])} titular(es)\n{resumen}")
    return 0


def main() -> int:
    modo = (sys.argv[1] if len(sys.argv) > 1 else "recolectar").lower()
    faltan = [v for v in ("GMAIL_USER", "GMAIL_APP_PASSWORD", "EMAIL_TO") if not os.environ.get(v)]
    if modo in ("edicion", "prueba") and faltan:
        log(f"Faltan los Secrets: {', '.join(faltan)}")
        return 1
    return {"recolectar": modo_recolectar, "edicion": modo_edicion,
            "prueba": modo_prueba}.get(modo, modo_recolectar)()


if __name__ == "__main__":
    sys.exit(main())
