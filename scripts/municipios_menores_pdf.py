#!/usr/bin/env python3
"""
=============================================================================
CONTRATOS MENORES DE AYUNTAMIENTOS PUBLICADOS SOLO EN PDF
=============================================================================
Algunos ayuntamientos publicaron sus contratos menores de ciertos años solo
como PDF en su portal, sin cargarlos en el feed 1143 de la PLACSP ni en una
hoja de cálculo. scripts/municipios_menores.py no extrae los PDF (los anota
como NO ESTRUCTURADOS); este script los descarga tal cual, con todas sus
versiones, y los lee: un Parquet por ayuntamiento, con cada registro del PDF
y todo su texto, como texto.

Ejecutar:  python scripts/municipios_menores_pdf.py [--salida DIR] [--fuente F [F ...]]
           [--desde AÑO] [--hasta AÑO] [--solo-procesar] [--comprobar-todo]

Fuentes (clave de --fuente, código INE, años por defecto):
    ayto_alicante   Ayuntamiento de Alicante (03014), 2015-2017
    las_gabias      Ayuntamiento de Las Gabias (18083), 2020-2023

Salida (por defecto <repo>/municipios_menores_pdf/):
    raw/<fuente>/<nombre publicado>.pdf   PDF tal cual (con su nombre en el portal)
    raw/<fuente>/_inventario.json         lo que enlaza el portal: URL, año, trimestre, título y
                                          página de la que sale (también lo que no se lee)
    raw/.../_historico/                   versiones anteriores de cada fichero (nunca se borran)
    raw/_manifiesto.json                  URL, periodo, fecha de descarga y última comprobación de cada
                                          PDF y si el portal lo sigue enlazando
    raw/descarga_log.txt                  resumen de cada ejecución (se añade al final)
    <fuente>_menores_pdf.parquet          todos los registros de todos los PDF (texto)
    _historico/                           versiones anteriores de los Parquet

Columnas: las etiquetas o la cabecera de cada PDF, con su nombre (los saltos de
línea de una cabecera pasan a espacios), y las añadidas: _fuente (URL del PDF),
_municipio, _codigo_ine, _anio, _trimestre (periodo que el portal asigna al
fichero), _titulo (texto del enlace), _pagina_portal (página que enlaza el PDF),
_archivo_origen (ruta en raw/), _pagina (página del PDF donde empieza el
registro) y _orden (su posición en el PDF), los dos de la versión del PDF en
que se vio el registro por primera vez (no cuentan al comparar versiones: una
ficha nueva al principio no hace nuevas las demás), _titulo_tabla (el periodo
que escribe el PDF en su cabecera), _texto (Alicante: todas las líneas del
registro, tal cual, para no perder nada que no tenga etiqueta),
_continua_fila_anterior (Las Gabias: "sí" en las filas sin adjudicatario,
CIF, objeto, expediente ni duración, que en el PDF son la continuación de la
fila de encima: una celda combinada), _fecha_descarga y, de comun/historico.py,
_primera_descarga, _ultima_descarga y _en_ultima_descarga. Un registro que el
portal retira o cambia NO desaparece: sigue con _en_ultima_descarga=False.

Qué se descarga:
- De cada ayuntamiento se lee la página de contratos menores (y, en Alicante,
  las de cada año y la de cada documento) y se bajan los PDF de los años
  pedidos. Lo que no es PDF (las hojas de cálculo de Las Gabias desde 2024) se
  anota en el inventario y no se baja: es una tabla, cosa de
  scripts/municipios_menores.py.
- Se completan los que faltan; los ya bajados de años cerrados solo se vuelven
  a pedir con --comprobar-todo (o si cambia su URL). Todo pasa por
  comun.historico.guardar_version: si no cambia no se toca y si cambia la copia
  anterior queda en _historico/.
- Un PDF que la página deja de enlazar queda como retirado (sus filas se
  conservan), pero solo si la página se ha leído y enlaza algún PDF del
  periodo: si el portal falla no se retira nada y el script acaba con código 1.
- Pausa entre peticiones: la que pide el robots.txt de cada portal (Alicante,
  Crawl-delay: 10) o 7 s.

FUENTES (verificado en vivo el 2026-12-20)
-------
1. Ayuntamiento de Alicante
   Página: https://www.alicante.es/es/gobierno-abierto/transparencia/conceptos/b-contratos-menores-formalizados
   - 2015: un documento (/es/documentos/contratos-menores-2015) con un PDF del año
     (505 páginas, 1.009 contratos). 2016 y 2017: una página por año
     (/es/contenidos/contratos-menores-del-ayuntamiento-AAAA-trimestres) que enlaza
     un documento por trimestre, y cada documento, su PDF. 2016: 1.º-4.º trimestre
     (178, 125, 297 y 553 contratos) y una «Adenda Comercio» del 4.º trimestre
     (25 contratos de Comercio publicados el 26-4-2017). 2017: 1.º-3.º trimestre y
     uno titulado «completo» que es el 4.º (del 01-10 al 31-12-2017; 1.167). El
     3.º de 2017 empieza el 01-06 y repite junio, que ya está en el 2.º: 206 fichas
     salen en los dos ficheros (para contar, quitar las repetidas).
   - Cada contrato es una ficha con etiquetas: Nº Registro, Fecha adjudicación,
     Órgano gestor, Nº Expediente, Objeto del contrato, Tipo de contrato, Nombre o
     denominación social del adjudicatario, C.I.F. / N.I.F., Nacionalidad, Importe
     adjudicación con I.V.A. (debajo, a veces, «EXENTO I.V.A.» u otra nota:
     columna «Nota del importe») y Plazo de ejecución, duración o entrega (lo que
     va detrás de la etiqueta, tal cual: el PDF pega a ella un número, «entrega1:2
     meses»). Hay fichas con el adjudicatario, el NIF o el importe vacíos: así se
     publican. Un órgano gestor largo se monta en la etiqueta «Nº Expediente» y el
     texto sale mezclado («...PATRIMONNº IExpediente»): se separa por la etiqueta
     y el texto entero queda en _texto.
   - Desde 2018 los menores del Ayuntamiento están en el feed 1143 de la PLACSP
     (en 2016 solo 1 contrato menor y 7 en 2017).
2. Ayuntamiento de Las Gabias (Granada)
   Página: https://www.lasgabias.es/portal-transparencia/transparencia-en-contrataciones-convenios-y-subvenciones/contratos-menores/
   - Un bloque «AÑO AAAA» por año (2020-2026) con un enlace por trimestre: PDF
     hasta 2023 (y desde 2024 PDF y XLSX). 2020: una ficha por contrato y página
     (tabla de dos columnas: TIPOLOGÍA DEL CONTRATO, OBJETO, DURACIÓN, IMPORTE DE
     LICITACIÓN, IMPORTE DE ADJUDICACIÓN, PROCEDIMIENTO, ADJUDICACIÓN, PUBLICACIÓN,
     NÚMERO DE LICITADORES PARTICIPANTES, IDENTIDAD DEL ADJUDICATARIO con el CIF
     debajo; el EXPEDIENTE, en el texto de la página): 55 fichas; OBJETO, DURACIÓN
     y EXPEDIENTE van a las columnas Objeto, Duración y Expediente de la tabla
     (DuckDB no distingue mayúsculas). 2021-2023: tablas con cuadrícula:
     Adjudicatario, CIF, Objeto, Expediente, Duración, Importe (Base imponible,
     IVA, Importe total con IVA) y Fecha de adjudicación, firmadas en cada página
     (la tabla de la firma, de 3 columnas, no se lee). Personas físicas con «-» en
     el CIF.
   - 2022 no está en el feed 1143 de la PLACSP (2018-2021 sí, en parte).
"""

import argparse
import collections
import functools
import json
import os
import re
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse

import pandas as pd
from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import comun.salida  # noqa: E402
from comun.red import ErrorPortal, descargar, pedir_texto  # noqa: E402
from comun.salida import fecha_version, guardar_json, iso  # noqa: E402

URL_ALICANTE = "https://www.alicante.es/es/gobierno-abierto/transparencia/conceptos/b-contratos-menores-formalizados"
URL_LAS_GABIAS = ("https://www.lasgabias.es/portal-transparencia/transparencia-en-contrataciones-convenios-y-subvenciones/"
                  "contratos-menores/")

FUENTES = {
    "ayto_alicante": {"nombre": "Ayuntamiento de Alicante", "codigo_ine": "03014", "url": URL_ALICANTE,
                      "anios": (2015, 2017), "pausa": 11.0},
    "las_gabias": {"nombre": "Ayuntamiento de Las Gabias", "codigo_ine": "18083", "url": URL_LAS_GABIAS,
                   "anios": (2020, 2023), "pausa": 7.0},
}

SALIDA = Path(__file__).resolve().parent.parent / "municipios_menores_pdf"
TITULO = "CONTRATOS MENORES DE AYUNTAMIENTOS PUBLICADOS SOLO EN PDF"
ESTADOS_OK = ("nuevo", "actualizado", "sin_cambios")

# Del fichero (las mismas en todas sus filas) y de cada registro
METADATOS_FICHERO = ("_fuente", "_municipio", "_codigo_ine", "_anio", "_trimestre", "_titulo", "_pagina_portal",
                     "_archivo_origen")
METADATOS_REGISTRO = ("_pagina", "_orden", "_titulo_tabla", "_texto", "_continua_fila_anterior", "_fecha_descarga")
ORDEN_METADATOS = METADATOS_FICHERO + METADATOS_REGISTRO + ("_primera_descarga", "_ultima_descarga",
                                                            "_en_ultima_descarga")
# Al comparar un registro entre dos versiones del PDF no cuentan los metadatos del fichero ni la posición
# (una ficha nueva al principio corre el orden y la página de las demás, que no cambian); el texto sí
IGNORAR_AL_COMPARAR = METADATOS_FICHERO + ("_pagina", "_orden", "_fecha_descarga")


def ahora():
    return datetime.now(timezone.utc)


def _sin_acentos(texto):
    return (texto or "").translate(str.maketrans("áéíóúüñÁÉÍÓÚÜÑ", "aeiouunAEIOUUN"))


def _espacios(texto):
    return re.sub(r"\s+", " ", texto or "").strip()


# ----------------------------------------------------------------------------
# Inventario: lo que enlaza cada portal
# ----------------------------------------------------------------------------

@dataclass
class Recurso:
    url: str
    anio: str
    trimestre: str | None
    titulo: str
    pagina: str
    formato: str = "pdf"
    rel: str = field(default="")

    def metadatos(self):
        return {"_anio": self.anio, "_trimestre": self.trimestre, "_titulo": self.titulo, "_pagina_portal": self.pagina}


def _formato(url):
    ext = Path(urlparse(url).path).suffix.lower().lstrip(".")
    return ext or "html"


def _trimestre(texto):
    t = _sin_acentos(texto).lower()
    m = re.search(r"\b([1-4])\s*(?:º|o|er|r|ª)?\s*(?:trim|trimestre|t\b)", t)
    return m.group(1) if m else None


def descubrir_alicante(pedir, desde, hasta):
    """Página de contratos menores → páginas de cada año (2016-2017) o documento del año (2015) → documento de
    cada relación → su PDF. `pedir(url)` devuelve el HTML. Devuelve (recursos, otros)."""
    indice = BeautifulSoup(pedir(URL_ALICANTE), "html.parser")
    anuales, documentos = {}, []
    for a in indice.find_all("a", href=True):
        url = urljoin(URL_ALICANTE, a["href"])
        m = re.search(r"/contenidos/contratos-menores-del-ayuntamiento-(\d{4})-trimestres/?$", url)
        if m and desde <= int(m.group(1)) <= hasta:
            anuales.setdefault(m.group(1), url)
        m = re.search(r"/documentos/contratos-menores-(\d{4})/?$", url)
        if m and desde <= int(m.group(1)) <= hasta:
            documentos.append((m.group(1), url, _espacios(a.get_text()) or f"Contratos menores {m.group(1)}", URL_ALICANTE))
    for anio, url in sorted(anuales.items()):
        pagina = BeautifulSoup(pedir(url), "html.parser")
        for a in pagina.find_all("a", href=True):
            texto = _espacios(a.get_text())
            destino = urljoin(url, a["href"])
            if "/documentos/" in destino and re.search(r"contratos menores", texto, re.I) and anio in texto:
                documentos.append((anio, destino, texto, url))
    recursos, vistos = [], set()
    for anio, url, titulo, origen in documentos:
        if url in vistos:
            continue
        vistos.add(url)
        doc = BeautifulSoup(pedir(url), "html.parser")
        pdfs = [urljoin(url, a["href"]) for a in doc.find_all("a", href=True)
                if re.search(r"/sites/default/files/.+\.pdf$", urljoin(url, a["href"]), re.I)]
        if not pdfs:
            raise ErrorPortal(f"el documento {url} no enlaza ningún PDF")
        for pdf in dict.fromkeys(pdfs):
            recursos.append(Recurso(pdf, anio, _trimestre(titulo), titulo, url))
    return recursos, []


def descubrir_las_gabias(pedir, desde, hasta):
    """Página de contratos menores: bloques «AÑO AAAA» con un enlace por trimestre. Devuelve (recursos, otros):
    los PDF del periodo y, aparte, lo que no es PDF."""
    pagina = BeautifulSoup(pedir(URL_LAS_GABIAS), "html.parser")
    recursos, otros, anio = [], [], None
    for nodo in pagina.find_all(["h1", "h2", "h3", "h4", "h5", "h6", "a"]):
        if nodo.name != "a":
            m = re.fullmatch(r"A[ÑN]O\s+(\d{4})", _espacios(nodo.get_text()).upper())
            if m:
                anio = m.group(1)
            continue
        url = urljoin(URL_LAS_GABIAS, nodo.get("href", ""))
        formato = _formato(url)
        if anio is None or "/wp-content/uploads/" not in url or formato not in ("pdf", "xlsx", "xls", "ods", "csv"):
            continue
        if not desde <= int(anio) <= hasta:
            continue
        titulo = _espacios(nodo.get_text())
        r = Recurso(url, anio, _trimestre(titulo), titulo, URL_LAS_GABIAS, formato)
        (recursos if formato == "pdf" else otros).append(r)
    return recursos, otros


DESCUBRIR = {"ayto_alicante": descubrir_alicante, "las_gabias": descubrir_las_gabias}


def asignar_rutas(clave, recursos):
    """raw/<fuente>/<nombre publicado>; en Las Gabias, con la carpeta de subida (AAAA/MM) delante, porque el
    mismo nombre se repite entre años. Dos URL distintas con la misma ruta: la segunda lleva un contador."""
    usadas = {}
    for r in recursos:
        partes = urlparse(r.url).path.split("/")
        nombre = partes[-1]
        if clave == "las_gabias" and "uploads" in partes:
            resto = partes[partes.index("uploads") + 1:]
            if resto[:1] == ["sites"]:      # /uploads/sites/<id del sitio>/AAAA/MM/<nombre>
                resto = resto[2:]
            nombre = "_".join(p for p in resto if p)
        rel = f"{clave}/{nombre}"
        if usadas.get(rel, r.url) != r.url:
            base, ext = os.path.splitext(rel)
            n = 2
            while f"{base}_{n}{ext}" in usadas:
                n += 1
            rel = f"{base}_{n}{ext}"
        usadas[rel] = r.url
        r.rel = rel


# ----------------------------------------------------------------------------
# Lectura de los PDF (todo como texto)
# ----------------------------------------------------------------------------

def validar_pdf(ruta, tipo=None):
    """None si `ruta` es un PDF que se puede abrir; si no, el motivo (una página HTML de error, un corte)."""
    with open(ruta, "rb") as f:
        cabeza = f.read(1024)
    if not cabeza.lstrip().startswith(b"%PDF"):
        return "no es un PDF (" + ("HTML" if b"<html" in cabeza.lower() else repr(cabeza[:20])) + ")"
    import pdfplumber
    try:
        with pdfplumber.open(ruta) as pdf:
            if not pdf.pages:
                return "PDF sin páginas"
    except Exception as e:
        return f"PDF que no se puede abrir ({type(e).__name__})"
    return None


# Alicante: fichas con etiquetas (pdfplumber.extract_text, una línea por renglón)
ETIQUETAS_ALICANTE = [
    ("registro", re.compile(r"^Nº Registro:\s*(?P<a>.*?)\s*Fecha adjudicación:\s*(?P<b>.*)$")),
    ("organo", re.compile(r"^Órgano gestor:\s*(?P<a>.*?)\s*Nº\s*(?P<mezcla>\S*?)Expediente:\s*(?P<b>.*)$")),
    ("objeto", re.compile(r"^Objeto del contrato:\s*(?P<a>.*)$")),
    ("tipo", re.compile(r"^Tipo de contrato:\s*(?P<a>.*)$")),
    ("adjudicatario", re.compile(r"^Nombre o denominación social del adjudicatario:\s*(?P<a>.*)$")),
    ("nif", re.compile(r"^C\.I\.F\. / N\.I\.F\. :\s*(?P<a>.*?)\s*Nacionalidad:\s*(?P<b>.*)$")),
    ("importe", re.compile(r"^Importe adjudicación con I\.V\.A\.:\s*(?P<a>.*)$")),
    ("plazo", re.compile(r"^Plazo de ejecución, duración o entrega(?P<a>.*)$")),
]
COLUMNAS_ALICANTE = {"registro": ("Nº Registro", "Fecha adjudicación"), "organo": ("Órgano gestor", "Nº Expediente"),
                     "objeto": ("Objeto del contrato",), "tipo": ("Tipo de contrato",),
                     "adjudicatario": ("Nombre o denominación social del adjudicatario",),
                     "nif": ("C.I.F. / N.I.F.", "Nacionalidad"), "importe": ("Importe adjudicación con I.V.A.",),
                     "plazo": ("Plazo de ejecución, duración o entrega",)}
# Lo que sigue a estas etiquetas en los renglones siguientes es parte del mismo campo
CONTINUA_ALICANTE = {"objeto": "Objeto del contrato", "adjudicatario": "Nombre o denominación social del adjudicatario",
                     "importe": "Nota del importe", "plazo": "Plazo de ejecución, duración o entrega"}
CABECERA_ALICANTE = re.compile(r"^(Excmo\. Ayuntamiento\b.*|CONTRATOS MENORES|de Alicante\b.*|Página: \d+ de \d+)$")
PERIODO_ALICANTE = re.compile(r"^(Entre el \d\d/\d\d/\d{4} y el \d\d/\d\d/\d{4}|"
                              r"Adenda a los contratos menores entre \d\d/\d\d/\d{4} y \d\d/\d\d/\d{4})$")


def _texto_paginas(ruta):
    import pdfplumber
    with pdfplumber.open(ruta) as pdf:
        for n, pagina in enumerate(pdf.pages, 1):
            yield n, pagina.extract_text() or ""


def leer_pdf_alicante(ruta, paginas=None):
    """Una fila por ficha («Nº Registro: ...» abre una nueva), aunque siga en la página siguiente; las cabeceras
    de página no cuentan. `paginas`: (número, texto) de cada página, para las pruebas. Devuelve (df, avisos)."""
    avisos, filas, actual, campo, periodo = [], [], None, None, None
    for npag, texto in (paginas if paginas is not None else _texto_paginas(ruta)):
        for renglon in texto.split("\n"):
            linea = renglon.strip()
            if not linea or CABECERA_ALICANTE.match(linea):
                continue
            if PERIODO_ALICANTE.match(linea):
                periodo = periodo or linea
                continue
            for nombre, rx in ETIQUETAS_ALICANTE:
                m = rx.match(linea)
                if m:
                    break
            else:
                nombre, m = None, None
            if nombre == "registro":
                actual = {"_pagina": str(npag), "_lineas": [linea]}
                filas.append(actual)
            elif actual is None:
                avisos.append(f"{Path(ruta).name}: texto antes de la primera ficha (página {npag}): {linea[:80]}")
                continue
            else:
                actual["_lineas"].append(linea)
            if m:
                campo = nombre
                columnas = COLUMNAS_ALICANTE[nombre]
                actual[columnas[0]] = m.group("a").strip()
                if len(columnas) > 1:
                    actual[columnas[1]] = m.group("b").strip()
                if nombre == "organo" and m.group("mezcla"):
                    actual["_etiqueta_mezclada"] = "sí"
            elif campo in CONTINUA_ALICANTE:
                columna = CONTINUA_ALICANTE[campo]
                actual[columna] = (actual.get(columna, "") + "\n" + linea).strip("\n")
            else:
                actual["_sin_etiqueta"] = (actual.get("_sin_etiqueta", "") + "\n" + linea).strip("\n")
    for i, fila in enumerate(filas, 1):
        fila["_orden"] = str(i)
        fila["_texto"] = "\n".join(fila.pop("_lineas"))
        fila["_titulo_tabla"] = periodo
    mezcladas = sum(1 for f in filas if f.get("_etiqueta_mezclada"))
    if mezcladas:
        avisos.append(f"{Path(ruta).name}: {mezcladas} fichas con el órgano gestor montado en la etiqueta "
                      "«Nº Expediente» (texto entero en _texto)")
    sueltas = sum(1 for f in filas if f.get("_sin_etiqueta"))
    if sueltas:
        avisos.append(f"{Path(ruta).name}: {sueltas} fichas con renglones sin etiqueta (en _sin_etiqueta y _texto)")
    if not filas:
        raise ValueError(f"{Path(ruta).name}: ninguna ficha «Nº Registro»")
    return pd.DataFrame(filas, dtype=object), avisos


# Los nombres de la cabecera de Las Gabias. Una celda estrecha parte la palabra en dos renglones
# («Expedient» / «e», «Duració» / «n»): si sin espacios es uno de estos, vale este
CABECERA_LAS_GABIAS = ("Adjudicatario", "CIF", "Objeto", "Expediente", "Duración", "Importe", "Base imponible", "IVA",
                       "Importe total con IVA", "Fecha de adjudicación")


def _nombre_columna(texto):
    nombre = _espacios(texto)
    junto = re.sub(r"\s+", "", nombre).lower()
    for canonico in CABECERA_LAS_GABIAS:
        if junto == re.sub(r"\s+", "", canonico).lower():
            return canonico
    return nombre


def _nombres_cabecera(fila0, fila1):
    """Nombres de columna de las dos filas de cabecera de Las Gabias: una celda combinada de arriba
    («Importe») se repite sobre las de debajo («Importe - Base imponible»)."""
    nombres, arriba = [], ""
    for a, b in zip(fila0, fila1):
        a, b = _nombre_columna(a), _nombre_columna(b)
        if a:
            arriba = a
        elif not b:
            arriba = ""
        if b and arriba and arriba != b and not a:
            nombres.append(f"{arriba} - {b}")
        elif a and b and a != b:
            nombres.append(f"{a} - {b}")
        else:
            nombres.append(a or b)
    return nombres


def _tablas_paginas(ruta):
    import pdfplumber
    with pdfplumber.open(ruta) as pdf:
        for n, pagina in enumerate(pdf.pages, 1):
            yield n, pagina.extract_tables(), pagina.extract_text() or ""


def _columna_ficha(clave):
    """La clave de una ficha de 2020 como nombre de columna. Las que son una columna de la tabla de 2021-2023
    escrita en mayúsculas (OBJETO, DURACIÓN, EXPEDIENTE) van a esa columna: DuckDB no distingue mayúsculas en los
    nombres y, con las dos en el Parquet, renombraría una («OBJETO_1»)."""
    nombre = _espacios(clave)
    for canonico in CABECERA_LAS_GABIAS:
        if _sin_acentos(nombre).lower() == _sin_acentos(canonico).lower():
            return canonico
    return nombre


RE_EXPEDIENTE_FICHA = re.compile(r"^\s*EXPEDIENTE:\s*(.+?)\s*$", re.M)


def _ficha(tabla, npag, texto):
    """Una tabla de dos columnas «clave | valor» (TIPOLOGÍA DEL CONTRATO, OBJETO, ... IDENTIDAD DEL ADJUDICATARIO)
    de los PDF de 2020: una fila con una columna por clave; el expediente va en el texto de la página."""
    fila = {}
    for celdas in tabla:
        clave = _columna_ficha(celdas[0])
        if clave:
            fila[clave] = celdas[1] if celdas[1] is not None else ""
    m = RE_EXPEDIENTE_FICHA.search(texto or "")
    if m:
        fila[_columna_ficha("EXPEDIENTE")] = m.group(1)
    fila["_pagina"] = str(npag)
    return fila


def leer_pdf_las_gabias(ruta, tablas=None):
    """Una fila por fila de las tablas de 9 columnas (pdfplumber.extract_tables); la cabecera (dos filas, la de
    arriba con «Adjudicatario») se repite en cada página y, si falta, vale la última vista. Los PDF de 2020 son
    otra cosa: una ficha por página, una tabla de dos columnas que empieza por «TIPOLOGÍA DEL CONTRATO» (una fila
    por ficha). Las tablas de otro ancho (la firma, 3 columnas) no se leen. `tablas`: (número, tablas[, texto]) de
    cada página, para las pruebas."""
    avisos, filas, cabecera, otras = [], [], None, collections.Counter()
    for item in (tablas if tablas is not None else _tablas_paginas(ruta)):
        npag, lista = item[0], item[1]
        texto_pagina = item[2] if len(item) > 2 else ""
        for tabla in lista or []:
            if not tabla:
                continue
            if len(tabla[0]) == 2 and _sin_acentos(_espacios(tabla[0][0])).upper().startswith("TIPOLOGIA DEL CONTRATO"):
                filas.append(_ficha(tabla, npag, texto_pagina))
                continue
            if len(tabla[0]) != 9:
                texto = " ".join(_espacios(c) for f in tabla for c in f if c)
                if not re.search(r"autenticidad|firmante|sello de tiempo", texto, re.I):
                    otras[len(tabla[0])] += 1
                continue
            inicio = 0
            if _espacios(tabla[0][0]).lower() == "adjudicatario":
                segunda = tabla[1] if len(tabla) > 1 else [""] * 9
                if any(_espacios(c) for c in segunda[:5]):   # una sola fila de cabecera
                    cabecera, inicio = [_nombre_columna(c) for c in tabla[0]], 1
                else:
                    cabecera, inicio = _nombres_cabecera(tabla[0], segunda), 2
            if cabecera is None:
                avisos.append(f"{Path(ruta).name}: tabla sin cabecera en la página {npag}; no se lee")
                continue
            for celdas in tabla[inicio:]:
                if not any(_espacios(c) for c in celdas):
                    continue
                fila = {k: (v if v is not None else "") for k, v in zip(cabecera, celdas)}
                fila["_pagina"] = str(npag)
                if not any(_espacios(c) for c in celdas[:5]):
                    fila["_continua_fila_anterior"] = "sí"
                filas.append(fila)
    for i, fila in enumerate(filas, 1):
        fila["_orden"] = str(i)
    if otras:
        avisos.append(f"{Path(ruta).name}: tablas de otro ancho que no se leen: " +
                      ", ".join(f"{n} de {k} columnas" for k, n in sorted(otras.items())))
    if not filas:
        raise ValueError(f"{Path(ruta).name}: ninguna fila en tablas de 9 columnas ni ficha «TIPOLOGÍA DEL CONTRATO»")
    return pd.DataFrame(filas, dtype=object), avisos


LECTORES = {"ayto_alicante": leer_pdf_alicante, "las_gabias": leer_pdf_las_gabias}


# ----------------------------------------------------------------------------
# Manifiesto, resumen y Parquet
# ----------------------------------------------------------------------------

class Manifiesto:
    """raw/_manifiesto.json: de dónde sale cada PDF, cuándo se descargó su versión actual (fecha_descarga),
    cuándo se comprobó por última vez (comprobado), si el portal lo sigue enlazando y su periodo."""

    def __init__(self, raw):
        self.raw = Path(raw)
        self.ruta = self.raw / "_manifiesto.json"
        try:
            self.datos = json.loads(self.ruta.read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            self.datos = {}

    def get(self, rel):
        return self.datos.get(rel, {})

    def de_fuente(self, clave):
        return {rel: e for rel, e in self.datos.items() if rel.startswith(clave + "/")}

    def registrar(self, rel, url, estado, **extra):
        entrada = self.datos.setdefault(rel, {})
        entrada.update(extra)
        entrada["url"] = url
        entrada["publicado"] = True
        entrada.pop("retirado_desde", None)
        entrada.pop("detalle", None)
        if estado == "sin_cambios" and entrada.get("fecha_descarga"):
            entrada["comprobado"] = iso(ahora())
        else:
            entrada["fecha_descarga"] = entrada["comprobado"] = fecha_version(self.raw / rel)
        self.guardar()

    def retirar(self, rel, detalle):
        entrada = self.datos.setdefault(rel, {})
        entrada["publicado"] = False
        entrada.setdefault("retirado_desde", iso(ahora()))
        entrada["comprobado"] = iso(ahora())
        entrada["detalle"] = detalle
        self.guardar()

    def guardar(self):
        self.raw.mkdir(parents=True, exist_ok=True)
        tmp = self.ruta.with_name(f".{self.ruta.name}.tmp")
        tmp.write_text(json.dumps(self.datos, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.ruta)


class Resumen:
    def __init__(self):
        self.inicio = ahora()
        self.descargados, self.retirados, self.no_leidos = [], [], []
        self.sin_cambios = collections.Counter()
        self.avisos, self.fallidos, self.parquets = [], [], []

    def texto(self):
        lineas = ["=" * 70, (f"⚠️ {TITULO}: COMPLETADO CON ERRORES ({len(self.fallidos)})" if self.fallidos
                             else f"✅ {TITULO}: COMPLETADO"), "=" * 70,
                  f"Inicio: {iso(self.inicio)}  Fin: {iso(ahora())}"]

        def bloque(titulo, elementos):
            if elementos:
                lineas.append(f"\n{titulo} ({len(elementos)}):")
                lineas.extend(f"   - {e}" for e in elementos)

        bloque("DESCARGADOS (versión nueva)", self.descargados)
        bloque("SIN CAMBIOS O YA DESCARGADOS (--comprobar-todo vuelve a pedir los años cerrados)",
               [f"{k}: {n} PDF" for k, n in self.sin_cambios.items()])
        bloque("RETIRADOS POR EL PORTAL (se conservan con _en_ultima_descarga=False)", self.retirados)
        bloque("NO SE LEEN (no son PDF; en raw/<fuente>/_inventario.json)", self.no_leidos)
        bloque("PARQUET", [f"{n}: {f:,} filas x {c} columnas ({r:,} ya no publicadas)" for n, f, c, r in self.parquets])
        bloque("AVISOS", self.avisos)
        bloque("ERRORES - vuelve a ejecutar el script para reintentarlos", self.fallidos)
        return "\n".join(lineas)

    def cerrar(self, raw):
        texto = self.texto()
        print("\n" + texto)
        Path(raw).mkdir(parents=True, exist_ok=True)
        with open(Path(raw) / "descarga_log.txt", "a", encoding="utf-8") as f:
            f.write(texto + "\n\n")
        return 1 if self.fallidos else 0


def ordenar_columnas(df):
    """Columnas del PDF (en su orden) y después las añadidas por el script."""
    propias = [c for c in ORDEN_METADATOS if c in df.columns]
    return df[[c for c in df.columns if c not in ORDEN_METADATOS] + propias]


def escribir_parquet(df, destino):
    return comun.salida.escribir_parquet(df, destino, ordenar_columnas=ordenar_columnas)


def procesar_fuente(clave, raw, manifiesto, resumen, desde=None, hasta=None, comprobar_todo=False, pedir=None):
    """Lee el inventario del portal, baja los PDF que faltan o pueden haber cambiado y marca como retirados los
    que el portal ya no enlaza (solo si la lista se ha leído y trae algún PDF del periodo)."""
    config = FUENTES[clave]
    desde = desde or config["anios"][0]
    hasta = hasta or config["anios"][1]
    pausa = config["pausa"]
    pedir = pedir or pedir_texto
    contador = {"n": 0}

    def pedir_con_pausa(url):
        if contador["n"]:
            time.sleep(pausa)
        contador["n"] += 1
        return pedir(url)

    print(f"\n📦 {config['nombre']} ({clave}), {desde}-{hasta}")
    try:
        recursos, otros = DESCUBRIR[clave](pedir_con_pausa, desde, hasta)
    except ErrorPortal as e:
        resumen.fallidos.append(f"{clave}: no se pudo leer la lista de PDF ({e}); no se descarga ni se retira nada")
        return
    asignar_rutas(clave, recursos)
    guardar_json(raw / clave / "_inventario.json", [dict(asdict(r), leido=True) for r in recursos] +
                 [dict(asdict(r), leido=False) for r in otros])
    if otros:
        resumen.no_leidos.append(f"{clave}: {len(otros)} ficheros ({', '.join(sorted({r.formato for r in otros}))}), "
                                 f"años {', '.join(sorted({r.anio for r in otros}))}")
    if not recursos:
        resumen.fallidos.append(f"{clave}: el portal no enlaza ningún PDF de {desde}-{hasta}; no se retira nada")
        return
    anio_actual = ahora().year
    for r in recursos:
        destino = raw / r.rel
        entrada = manifiesto.get(r.rel)
        cerrado = r.anio.isdigit() and int(r.anio) < anio_actual - 1
        if (destino.exists() and cerrado and not comprobar_todo and entrada.get("url") == r.url
                and entrada.get("publicado", True)):
            resumen.sin_cambios[clave] += 1
            continue
        if contador["n"]:
            time.sleep(pausa)
        contador["n"] += 1
        estado, detalle = descargar(r.url, destino, tipo="pdf", validar_contenido=validar_pdf)
        if estado in ESTADOS_OK:
            manifiesto.registrar(r.rel, r.url, estado, fuente=clave, metadatos=r.metadatos())
            if estado == "sin_cambios":
                resumen.sin_cambios[clave] += 1
            else:
                resumen.descargados.append(f"{r.rel} ({estado})")
            print(f"  ✅ {r.rel}: {estado}")
        else:
            resumen.fallidos.append(f"{clave} {r.rel}: {estado} ({detalle}; {r.url}); se conserva la copia anterior")
            print(f"  ❌ {r.rel}: {estado} {detalle}")
    publicados = {r.rel for r in recursos}
    for rel, entrada in manifiesto.de_fuente(clave).items():
        anio = str((entrada.get("metadatos") or {}).get("_anio") or "")
        if rel in publicados or not entrada.get("publicado", True) or not (anio.isdigit() and desde <= int(anio) <= hasta):
            continue
        manifiesto.retirar(rel, "el portal ya no lo enlaza")
        resumen.retirados.append(f"{rel}: el portal ya no lo enlaza; se conservan sus filas")


def generar_parquet(clave, salida, raw, manifiesto, resumen):
    """<fuente>_menores_pdf.parquet con todas las versiones de todos sus PDF."""
    config = FUENTES[clave]
    ficheros = []
    for rel, entrada in sorted(manifiesto.de_fuente(clave).items()):
        ruta = raw / rel
        if not ruta.exists():
            continue
        metadatos = dict(entrada.get("metadatos") or {})
        metadatos.update({"_fuente": entrada.get("url"), "_municipio": config["nombre"],
                          "_codigo_ine": config["codigo_ine"], "_archivo_origen": rel})
        ficheros.append((ruta, rel, metadatos))
    destino = salida / f"{clave}_menores_pdf.parquet"
    if not ficheros and not destino.exists():
        return None
    acumular = functools.partial(comun.salida.acumular_fichero, metadatos_origen=IGNORAR_AL_COMPARAR,
                                 leer_tabla=LECTORES[clave])
    return comun.salida.construir_parquet(destino, ficheros, raw, manifiesto, resumen,
                                          metadatos_origen=METADATOS_FICHERO, acumular_fichero=acumular,
                                          escribir_parquet=escribir_parquet)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Descarga y lee los contratos menores que algunos ayuntamientos "
                                                 "publicaron solo en PDF")
    parser.add_argument("--salida", type=Path, default=SALIDA, help=f"carpeta de salida (por defecto {SALIDA})")
    parser.add_argument("--fuente", action="extend", nargs="+", choices=list(FUENTES), metavar="FUENTE",
                        help=f"una o varias de: {', '.join(FUENTES)} (por defecto, todas)")
    parser.add_argument("--desde", type=int, help="primer año (por defecto, el de cada fuente)")
    parser.add_argument("--hasta", type=int, help="último año (por defecto, el de cada fuente)")
    parser.add_argument("--solo-procesar", action="store_true",
                        help="no descargar: solo generar los Parquet con lo que hay en raw/")
    parser.add_argument("--comprobar-todo", action="store_true",
                        help="volver a pedir también los PDF de años cerrados ya descargados")
    args = parser.parse_args(argv)

    salida = Path(args.salida)
    raw = salida / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    claves = list(dict.fromkeys(args.fuente)) if args.fuente else list(FUENTES)
    print("=" * 70 + f"\n{TITULO}\n" + "=" * 70)
    print(f"Fuentes: {', '.join(claves)}\nDestino: {salida.resolve()}")
    manifiesto = Manifiesto(raw)
    resumen = Resumen()
    if not args.solo_procesar:
        for clave in claves:
            procesar_fuente(clave, raw, manifiesto, resumen, args.desde, args.hasta, args.comprobar_todo)
    print("\n🧱 Generando Parquet...")
    for clave in claves:
        generar_parquet(clave, salida, raw, manifiesto, resumen)
    return resumen.cerrar(raw)


if __name__ == "__main__":
    sys.exit(main())
