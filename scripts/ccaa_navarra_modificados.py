#!/usr/bin/env python3
"""
=============================================================================
NAVARRA: CONTRATOS MODIFICADOS DEL PORTAL DE CONTRATACIÓN (SICP)
=============================================================================
El Portal de Contratación de Navarra (PCN) publica cada modificación de un
contrato de las entidades sometidas a la Ley Foral de Contratos Públicos
(LF 6/2006 y LF 2/2018, art. 114): fecha, motivo (artículo de la ley),
justificación, importe de la modificación si lo tiene, nuevo plazo y la
adjudicataria. No está en ningún conjunto abierto ni en la PLACSP (el feed
1044 trae las licitaciones de la plataforma navarra, sin modificaciones); en
TED solo pueden estar las de contratos sujetos a publicidad europea. Este script baja el buscador de contratos modificados y la ficha de cada
contrato, y saca dos tablas: una fila por contrato y una por modificación.

Ejecutar:  python scripts/ccaa_navarra_modificados.py [--salida DIR] [--desde AÑO]
           [--hasta AÑO] [--solo-procesar] [--comprobar-todo]

Salida (por defecto <repo>/navarra_modificados/):
    raw/listados/<año>/pNN.html           cada página del buscador (fecha de
                                          modificación en ese año), tal cual salvo
                                          los campos ocultos de ASP.NET (__VIEWSTATE…),
                                          que cambian en cada petición
    raw/fichas/<cod>_<ticket>.html        la ficha de cada contrato modificado (igual)
    raw/.../_historico/                   versiones anteriores (nunca se borran)
    raw/_inventario.json                  cada contrato: años en que sale, fecha de
                                          modificación del listado, primera y última
                                          vez que se vio; cada año: su total, páginas y
                                          los contratos del último listado completo
    raw/descarga_log.txt                  resumen de cada ejecución (se añade al final)
    navarra_contratos_modificados.parquet una fila por contrato (ficha)
    navarra_modificaciones.parquet        una fila por modificación
    _historico/                           versiones anteriores de los Parquet

Columnas (todas texto, salvo _en_ultima_descarga):
- contratos: cod_entidad, ticket (los dos de la URL de la ficha), entidad,
  organo_contratacion, denominacion, anuncio_cod (el anuncio de licitación:
  mtoAnunciosModalidad.aspx?Cod=), modalidad, procedimiento, cpv y
  cpv_descripcion (separados por «; »), lotes y adjudicatarios (JSON: lote,
  descripción, importe, CPV; empresa, NIF tal como sale, importe, fechas y, en acuerdos marco y
  concursos, figura: «seleccionada» o «ganadora»),
  importe_total (euros sin IVA, con punto decimal) e importe_total_texto (tal
  cual), estado (cancelado, suspendido o desierto, si la ficha lo dice),
  n_modificaciones, importe_modificaciones (suma de las que traen importe; vacío
  si ninguna), otros (JSON con las etiquetas que el script no conoce),
  _fecha_modificacion_listado (la más reciente de los listados), _anios_listado,
  _url, _archivo_origen, _fecha_descarga y _en_ultima_descarga.
- modificaciones: cod_entidad, ticket, entidad, denominacion, n_modificacion,
  empresa, _persona_fisica, importe_modificacion (punto decimal) e
  importe_modificacion_texto, fecha_modificacion, fecha_inicio_ejecucion,
  fecha_fin_ejecucion (las tres en ISO), nuevo_plazo, motivo, norma (p. ej.
  «2/2018») y articulo (p. ej. «114.3.c)») leídos del motivo, justificacion,
  codigo_nuts, lugar_ejecucion, otros, _url, _archivo_origen y
  _en_ultima_descarga.

Personas físicas: la ficha da el NIF con asteriscos (****1234*) y el nombre. Un
nombre sin forma jurídica ni palabra de entidad (S.L., S.A., UTE, cooperativa,
fundación, ayuntamiento…) se toma por persona física (ante la duda, persona):
su nombre y su NIF no salen (empresa vacía, _persona_fisica = «sí»).

Qué se descarga:
- Buscador (POST de ASP.NET, como un navegador: los campos ocultos de la página
  y su cookie de sesión): una búsqueda por año de la fecha de modificación,
  página a página (20 por página, botón «siguiente»). Se para ese año (y el
  script acaba con código 1) si no encuentra el total, si el contador de
  páginas no avanza, si una página repite los contratos de la anterior o trae
  más de 20, o si al acabar no cuadran contratos y total.
- Los años cerrados ya listados enteros no se vuelven a pedir (salvo con
  --comprobar-todo); el año en curso y el anterior, siempre.
- La ficha de cada contrato: las que faltan y las de los contratos cuya fecha
  de modificación del listado es posterior a la de la última descarga de la
  ficha (una modificación nueva); con --comprobar-todo, todas. Todo pasa por
  comun.historico.guardar_version.
- Un contrato que deja de salir en el último listado de todos sus años sigue en
  las tablas con _en_ultima_descarga=False.
- Pausa de 7 s entre peticiones (hacienda.navarra.es no tiene robots.txt: 404).

FUENTE (verificado en vivo el 2026-12-21)
-------
Buscador: https://hacienda.navarra.es/sicpportal/ctaBuscadorcontratosmodificados.aspx
(enlazado desde portalcontratacion.navarra.es, «Quiero ver los anuncios de
contratos» → «Contratos modificados»). Campos: Convocante, Adjudicatario,
Fecha de adjudicación, Denominación y Fecha de modificación (dd/mm/aaaa). Sin
ningún criterio no devuelve nada; con el año de modificación, p. ej. 2025, 136
contratos en 7 páginas. Ficha: mtoDatosContratoModificado.aspx?Cod=&Ticket=.
"""
import argparse
import json
import re
import sys
import time
import unicodedata
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import comun.red  # noqa: E402
from comun.historico import guardar_version  # noqa: E402
from comun.red import CABECERAS, CODIGOS_REINTENTABLES, ERRORES_RED, INTENTOS, TIMEOUT_API, ErrorPortal  # noqa: E402
from comun.salida import escribir_parquet, fecha_version, guardar_json, iso  # noqa: E402

TITULO = "NAVARRA: CONTRATOS MODIFICADOS DEL PORTAL DE CONTRATACIÓN"
BASE = "https://hacienda.navarra.es/sicpportal/"
BUSCADOR = BASE + "ctaBuscadorcontratosmodificados.aspx"
FICHA = BASE + "mtoDatosContratoModificado.aspx"
SALIDA = Path(__file__).resolve().parents[1] / "navarra_modificados"
PAUSA = 7.0
POR_PAGINA = 20
PRIMER_ANIO = 2006                      # la LF 6/2006 entra en vigor en 2006
CAMPOS_VOLATILES = re.compile(r'(<input[^>]*name="__[A-Z]+"[^>]*value=")[^"]*(")')
RE_FICHA = re.compile(r"mtoDatosContratoModificado\.aspx\?Cod=(\d+)&(?:amp;)?Ticket=([0-9A-Za-z]+)")
RE_FECHA = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})$")
RE_NORMA = re.compile(r"ley\s+foral\s+(\d+/\d{4})\s*,?\s*art[ií]culo\s+(\d+(?:\.\d+)*(?:\.?\s?[a-z]\))?)", re.I)
FORMAS = re.compile(
    r"\b(SL|SA|SLU|SAU|SLL|SLP|SAL|SC|SCL|SCOOP|COOP|COOPERATIVA|SOCIEDAD|UTE|AIE|LTD|LTDA|LIMITED|GMBH|SARL|SAS|SRL|"
    r"SPA|BV|NV|INC|LLC|AG|ASOCIACION|FUNDACION|FEDERACION|CLUB|AYUNTAMIENTO|UNIVERSIDAD|CONSORCIO|INSTITUTO|COLEGIO|"
    r"EMPRESA|GRUPO|MANCOMUNIDAD|CONCEJO|GOBIERNO|DEPARTAMENTO|SERVICIO|ENTIDAD|CORPORACION|SOCIETE|COMPANY)\b")
COMUNIDAD_BIENES = re.compile(r"\b(CB|COMUNIDAD DE BIENES)\b")
ETIQUETAS_MODIFICACION = {
    "importe de la modificacion": "importe_modificacion_texto",
    "fecha de la modificacion": "fecha_modificacion",
    "fecha inicio de ejecucion": "fecha_inicio_ejecucion",
    "fecha fin de ejecucion": "fecha_fin_ejecucion",
    "nuevo plazo o termino de ejecucion": "nuevo_plazo",
    "motivo de la modificacion": "motivo",
    "justificacion de la modificacion": "justificacion",
    "codigo nut": "codigo_nuts",
    "lugar ejecucion": "lugar_ejecucion",
}
ETIQUETAS_CONTRATO = {
    "organo de contratacion": "organo_contratacion",
    "denominacion": "denominacion",
    "modalidad": "modalidad",
    "procedimiento": "procedimiento",
}
RE_EMPRESA = re.compile(r"empresa (adjudicataria|seleccionada|ganadora)(?: de lote)? (\d+)")   # acuerdo marco, concurso
ETIQUETAS_LOTE = {"importe": "importe", "cpv": "cpv"}
ETIQUETAS_ADJUDICATARIO = {"nif": "nif", "importe": "importe", "fecha de adjudicacion": "fecha_adjudicacion",
                           "fecha seleccion": "fecha_adjudicacion", "fecha fallo": "fecha_adjudicacion",
                           "fecha publicacion": "fecha_publicacion", "plazo ejecucion": "plazo_ejecucion"}
COLUMNAS_CONTRATOS = ["cod_entidad", "ticket", "entidad", "organo_contratacion", "denominacion", "anuncio_cod", "modalidad",
                      "procedimiento", "cpv", "cpv_descripcion", "lotes", "adjudicatarios", "importe_total",
                      "importe_total_texto", "estado", "n_modificaciones", "importe_modificaciones", "otros",
                      "_fecha_modificacion_listado", "_anios_listado", "_url", "_archivo_origen", "_fecha_descarga",
                      "_en_ultima_descarga"]
COLUMNAS_MODIFICACIONES = ["cod_entidad", "ticket", "entidad", "denominacion", "n_modificacion", "empresa", "_persona_fisica",
                           "importe_modificacion", "importe_modificacion_texto", "fecha_modificacion",
                           "fecha_inicio_ejecucion", "fecha_fin_ejecucion", "nuevo_plazo", "motivo", "norma", "articulo",
                           "justificacion", "codigo_nuts", "lugar_ejecucion", "otros", "_url", "_archivo_origen",
                           "_en_ultima_descarga"]


class Parada(Exception):
    """El listado no es lo que se espera: se deja ese año sin tocar (no se retira nada) y se sigue."""


# ─────────────────────────────────────────────────────────────
# 1. Texto: normalización, importes, fechas, personas
# ─────────────────────────────────────────────────────────────

def sin_tildes(texto):
    return "".join(c for c in unicodedata.normalize("NFD", texto) if unicodedata.category(c) != "Mn")


def clave_etiqueta(etiqueta):
    """'Fecha de la modificación:' -> 'fecha de la modificacion'."""
    return re.sub(r"\s+", " ", sin_tildes(etiqueta).lower()).strip().rstrip(":").strip()


def limpiar(texto):
    """Texto de una celda: sin espacios repetidos en cada línea ni líneas vacías (los saltos se conservan)."""
    if texto is None:
        return None
    lineas = [re.sub(r"[ \t\r\f\v\xa0]+", " ", ln).strip() for ln in str(texto).split("\n")]
    return "\n".join(ln for ln in lineas if ln) or None


def importe(texto):
    """'1.119.891,30 Euros' -> '1119891.30'; sin número legible, None."""
    if not texto:
        return None
    m = re.search(r"-?(?<![\d.,])(?:\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?(?!\d)", texto)
    if not m:
        return None
    entero, _, decimales = m.group(0).replace(".", "").partition(",")
    return f"{entero}.{(decimales + '00')[:2]}" if decimales else f"{entero}.00"


def fecha_iso(texto):
    """'04/05/2026' -> '2026-05-04'; otra cosa, tal cual (None si vacía)."""
    if not texto:
        return None
    m = RE_FECHA.match(texto.strip())
    if not m:
        return texto
    try:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1))).isoformat()
    except ValueError:
        return texto


def norma_y_articulo(motivo):
    """'Ley Foral 2/2018 Artículo 114.3.c)' -> ('2/2018', '114.3.c)')."""
    m = RE_NORMA.search(motivo or "")
    return (m.group(1), re.sub(r"\s+", "", m.group(2))) if m else (None, None)


def nombre_normalizado(nombre):
    s = sin_tildes(nombre or "").upper().replace("·", " ")
    s = re.sub(r"(?<=\b[A-Z])\.\s?(?=[A-Z]\b)", "", s)    # S.L. / S. L. -> SL
    s = re.sub(r"[.,;:()\"'/-]", " ", s)
    s = re.sub(r"\b([A-Z]) (?=[A-Z]\b)", r"\1", s)          # S L U -> SLU
    return re.sub(r"\s+", " ", s).strip()


def es_persona_fisica(nombre):
    """Sin forma jurídica ni palabra de entidad, o comunidad de bienes: persona (ante la duda, persona)."""
    n = nombre_normalizado(nombre)
    if not n:
        return False
    return not FORMAS.search(n) or bool(COMUNIDAD_BIENES.search(n))


def sin_volatiles(html):
    """La página sin los valores de los campos ocultos de ASP.NET, que cambian en cada petición."""
    return CAMPOS_VOLATILES.sub(r"\1\2", html)


# ─────────────────────────────────────────────────────────────
# 2. Lectura de las páginas
# ─────────────────────────────────────────────────────────────

def _entero(sopa, ident):
    nodo = sopa.find(id=ident)
    texto = nodo.get_text(strip=True).replace(".", "") if nodo else ""
    return int(texto) if texto.isdigit() else None


def leer_listado(html):
    """Una página del buscador -> {'total', 'pagina', 'paginas', 'filas': [{cod_entidad, ticket, titulo, convocante,
    fecha_modificacion}]}. Sin resultados, total 0. El total y el contador de páginas, None si no están."""
    sopa = BeautifulSoup(html, "html.parser")
    filas = []
    for a in sopa.find_all("a", href=RE_FICHA):
        cod, ticket = RE_FICHA.search(a["href"]).groups()
        celdas = [td.get_text(" ", strip=True) for td in a.find_parent("td").find_next_siblings("td")]
        filas.append({"cod_entidad": cod, "ticket": ticket, "titulo": limpiar(a.get_text(" ")),
                      "convocante": limpiar(celdas[0]) if celdas else None,
                      "fecha_modificacion": fecha_iso(celdas[1]) if len(celdas) > 1 else None})
    total = _entero(sopa, "lblContador")
    if total is None and re.search(r"No se han encontrado", sopa.get_text(" ")):
        total = 0
    return {"total": total, "pagina": _entero(sopa, "lblPaginaActual"), "paginas": _entero(sopa, "lblCuentaPaginas"),
            "filas": filas}


def campos_formulario(html):
    """Los campos que el navegador enviaría con el formulario: ocultos y de texto, con su valor."""
    sopa = BeautifulSoup(html, "html.parser")
    campos = {}
    for entrada in sopa.find_all("input"):
        if entrada.get("name") and (entrada.get("type") or "text").lower() in ("hidden", "text"):
            campos[entrada["name"]] = entrada.get("value", "")
    return campos


def _celdas_fila(tr):
    return [(" ".join(td.get("class") or []), td) for td in tr.find_all("td", recursive=False)]


def _texto(td):
    return limpiar(td.get_text("\n")) if td is not None else None


def leer_modificaciones(tabla):
    """La tabla tblCambios -> lista de modificaciones (dict con las columnas de ETIQUETAS_MODIFICACION)."""
    mods = []
    if tabla is None:
        return mods
    for tr in tabla.find_all("tr", recursive=False) or tabla.find_all("tr"):
        celdas = _celdas_fila(tr)
        cab = [td for cls, td in celdas if "listaresultadoscabecera" in cls]
        if cab:
            m = re.search(r"(\d+)", cab[0].get_text())
            mods.append({"n_modificacion": m.group(1) if m else str(len(mods) + 1), "empresa": None, "otros": {}})
            continue
        if not mods:
            continue
        simple = next((_texto(td) for cls, td in celdas if cls.split() and cls.split()[0] == "casillasimple"), None)
        doble = next((_texto(td) for cls, td in celdas if cls.startswith("casilladoble")), None)
        mod = mods[-1]
        dato_propio = doble and clave_etiqueta(doble.split(":", 1)[0]) in ETIQUETAS_MODIFICACION and ":" in doble
        if simple and simple.endswith(":") and not dato_propio:      # con dato propio, «EMPRESA, S.L:» es la empresa
            pares = [(simple, doble)]
        else:
            if simple and mod["empresa"] is None:
                mod["empresa"] = simple.rstrip(": ")
            pares = [doble.split(":", 1)] if doble and ":" in doble else ([("texto", doble)] if doble else [])
        for etiqueta, valor in pares:
            clave = ETIQUETAS_MODIFICACION.get(clave_etiqueta(etiqueta))
            valor = limpiar(valor)
            if clave:
                mod[clave] = valor
            elif valor:
                mod["otros"][limpiar(etiqueta).rstrip(":")] = valor
    return mods


def leer_ficha(html):
    """La ficha de un contrato modificado -> dict del contrato con 'lotes', 'adjudicatarios' y 'modificaciones'."""
    sopa = BeautifulSoup(html, "html.parser")
    c = {"entidad": None, "cod_entidad": None, "anuncio_cod": None, "cpv": [], "cpv_descripcion": [], "lotes": [],
         "adjudicatarios": [], "otros": {}, "estado": None}
    nodo = sopa.find(id="resultadosencontradosbold")
    if nodo is not None:
        c["entidad"] = limpiar(nodo.get_text(" "))
        enlace = nodo.find("a", href=re.compile(r"mtoFichaEntidad\.aspx\?Cod=(\d+)"))
        if enlace:
            c["cod_entidad"] = re.search(r"Cod=(\d+)", enlace["href"]).group(1)
    estados = [limpiar(sopa.find(id=i).get_text(" ")) for i in ("lblCancelado", "divADJSuspendida", "lblOculto")
               if sopa.find(id=i) is not None]
    c["estado"] = "; ".join(e for e in estados if e) or None
    cambios = sopa.find(id="tblCambios")
    dentro = {id(td) for td in cambios.find_all("td")} if cambios is not None else set()
    seccion, actual = None, None
    for td in sopa.find_all("td"):
        if id(td) in dentro:
            continue
        clases = " ".join(td.get("class") or [])
        if "listaresultadoscabecera" in clases:
            seccion, actual = clave_etiqueta(td.get_text()), None
            continue
        if not clases.startswith("casillasimple") or clases.startswith("casillasimple30"):
            continue
        valor_td = td.find_next_sibling("td")
        etiqueta, valor = _texto(td), _texto(valor_td)
        if not etiqueta:
            continue
        if seccion == "codigos cpv" and re.fullmatch(r"\d{8}(-\d)?", etiqueta):
            c["cpv"].append(etiqueta)
            c["cpv_descripcion"].append(valor or "")
            continue
        clave = clave_etiqueta(etiqueta)
        m_lote = re.fullmatch(r"lote (\d+)", clave)
        m_adj = RE_EMPRESA.fullmatch(clave)
        if m_lote:
            actual = {"lote": m_lote.group(1), "descripcion": valor}
            c["lotes"].append(actual)
        elif m_adj:
            actual = {"orden": m_adj.group(2), "empresa": valor}
            if m_adj.group(1) != "adjudicataria":
                actual["figura"] = m_adj.group(1)
            c["adjudicatarios"].append(actual)
        elif actual is not None and "lote" in actual and clave in ETIQUETAS_LOTE:
            actual[ETIQUETAS_LOTE[clave]] = valor
        elif actual is not None and "orden" in actual and clave in ETIQUETAS_ADJUDICATARIO:
            actual[ETIQUETAS_ADJUDICATARIO[clave]] = valor
        elif clave in ETIQUETAS_CONTRATO:
            c[ETIQUETAS_CONTRATO[clave]] = valor
            if clave == "denominacion" and valor_td is not None:
                enlace = valor_td.find("a", href=re.compile(r"mtoAnunciosModalidad\.aspx\?Cod="))
                if enlace:
                    c["anuncio_cod"] = re.search(r"Cod=([0-9A-Za-z]+)", enlace["href"]).group(1)
        elif valor:
            c["otros"][limpiar(etiqueta).rstrip(":")] = valor
    total = sopa.find(id="lblImporte")
    c["importe_total_texto"] = limpiar(total.get_text(" ")) if total is not None else None
    c["modificaciones"] = leer_modificaciones(cambios)
    return c


# ─────────────────────────────────────────────────────────────
# 3. Red: una sesión como un navegador (cookie y formulario)
# ─────────────────────────────────────────────────────────────

class Sesion:
    """requests.Session con la cookie del portal, PAUSA entre peticiones y los reintentos de comun.red."""

    def __init__(self, pausa=PAUSA):
        self.http = requests.Session()
        self.http.headers.update(CABECERAS)
        self.pausa = pausa
        self.peticiones = 0
        self._ultima = None

    def pedir(self, url, datos=None, params=None):
        detalle = ""
        for intento in range(1, INTENTOS + 1):
            if self._ultima is not None:
                time.sleep(self.pausa)
            self._ultima = True
            self.peticiones += 1
            respuesta = None
            try:
                if datos is None:
                    respuesta = self.http.get(url, params=params, timeout=TIMEOUT_API)
                else:
                    respuesta = self.http.post(url, data=datos, timeout=TIMEOUT_API)
                codigo = respuesta.status_code
                if codigo not in CODIGOS_REINTENTABLES:
                    if codigo >= 400:
                        raise ErrorPortal(f"HTTP {codigo} en {url}", codigo)
                    if not respuesta.encoding or respuesta.encoding.lower() in ("iso-8859-1", "latin-1"):
                        respuesta.encoding = "iso-8859-1"
                    return respuesta.text
                detalle = f"HTTP {codigo}"
            except ERRORES_RED as e:
                detalle = f"{type(e).__name__}: {e}"
            if intento < INTENTOS:
                time.sleep(comun.red._espera(intento, respuesta))
        raise ErrorPortal(f"{url}: {INTENTOS} intentos sin respuesta ({detalle})")


def listar_anio(sesion, anio, hoy, carpeta=None):
    """Todas las páginas del buscador con la fecha de modificación en `anio` -> (total, páginas, filas).
    Lanza Parada si el listado no cuadra; guarda cada página (sin los campos volátiles) en `carpeta`."""
    inicio = sesion.pedir(BUSCADOR)
    datos = campos_formulario(inicio)
    datos.update({"txtFecha1Modificacion": f"01/01/{anio}",
                  "txtFecha2Modificacion": min(date(anio, 12, 31), hoy).strftime("%d/%m/%Y"),
                  "btnEnviar": "Buscar"})
    html = sesion.pedir(BUSCADOR, datos)
    filas, vistos, n = [], set(), 1
    while True:
        pagina = leer_listado(html)
        if carpeta is not None:
            guardar_version(Path(carpeta) / f"p{n:02d}.html", sin_volatiles(html).encode("utf-8"))
        if pagina["total"] is None:
            raise Parada(f"{anio}: la página {n} no dice cuántos contratos hay")
        if pagina["total"] == 0:
            return 0, 0, []
        if len(pagina["filas"]) > POR_PAGINA:
            raise Parada(f"{anio}: la página {n} trae {len(pagina['filas'])} contratos (más de {POR_PAGINA})")
        claves = [(f["cod_entidad"], f["ticket"]) for f in pagina["filas"]]
        if n > 1 and (pagina["pagina"] != n or set(claves) <= vistos):
            raise Parada(f"{anio}: la página {n} no avanza (contador {pagina['pagina']}, contratos repetidos)")
        filas.extend(pagina["filas"])
        vistos.update(claves)
        paginas = pagina["paginas"] or 1
        if n >= paginas:
            break
        datos = campos_formulario(html)
        datos.update({"btnSiguiente.x": "8", "btnSiguiente.y": "8"})
        datos.pop("btnEnviar", None)
        html = sesion.pedir(BUSCADOR, datos)
        n += 1
    if len(vistos) != pagina["total"]:
        raise Parada(f"{anio}: {len(vistos)} contratos distintos en {n} páginas y el portal dice {pagina['total']}")
    return pagina["total"], n, filas


# ─────────────────────────────────────────────────────────────
# 4. Descarga
# ─────────────────────────────────────────────────────────────

def ruta_ficha(raw, cod, ticket):
    return Path(raw) / "fichas" / f"{cod}_{ticket}.html"


def leer_inventario(raw):
    ruta = Path(raw) / "_inventario.json"
    if ruta.exists():
        return json.loads(ruta.read_text(encoding="utf-8"))
    return {"contratos": {}, "anios": {}}


def descargar(raw, desde, hasta, comprobar_todo, sesion, hoy, resumen):
    raw = Path(raw)
    inv = leer_inventario(raw)
    ahora = iso(datetime.now(timezone.utc))
    for anio in range(desde, hasta + 1):
        previo = inv["anios"].get(str(anio))
        if previo and previo.get("completo") and anio < hoy.year - 1 and not comprobar_todo:
            continue
        try:
            total, paginas, filas = listar_anio(sesion, anio, hoy, raw / "listados" / str(anio))
        except (Parada, ErrorPortal) as e:
            resumen["fallidos"].append(str(e))
            print(f"  ⚠️  {e}")
            continue
        inv["anios"][str(anio)] = {"total": total, "paginas": paginas, "completo": True, "fecha": ahora,
                                   "contratos": sorted({f"{f['cod_entidad']}_{f['ticket']}" for f in filas})}
        print(f"  {anio}: {total} contratos en {paginas} páginas")
        for f in filas:
            clave = f"{f['cod_entidad']}_{f['ticket']}"
            ficha = inv["contratos"].setdefault(clave, {"primera_vez": ahora, "anios": [], "fecha_modificacion": None})
            ficha.update(ultima_vez=ahora, titulo=f["titulo"], convocante=f["convocante"])
            ficha["anios"] = sorted(set(ficha["anios"]) | {anio})
            fm = f["fecha_modificacion"]
            if fm and (ficha["fecha_modificacion"] or "") < fm:
                ficha["fecha_modificacion"] = fm
    for clave, ficha in sorted(inv["contratos"].items()):
        cod, ticket = clave.split("_", 1)
        ruta = ruta_ficha(raw, cod, ticket)
        nueva = (ficha.get("fecha_modificacion") or "") > (ficha.get("fecha_modificacion_ficha") or "")
        if ruta.exists() and not nueva and not comprobar_todo:
            continue
        try:
            html = sesion.pedir(FICHA, params={"Cod": cod, "Ticket": ticket})
        except ErrorPortal as e:
            resumen["fallidos"].append(f"ficha {clave}: {e}")
            continue
        if "tblCambios" not in html and "Datos del contrato" not in html:
            resumen["fallidos"].append(f"ficha {clave}: la página no es una ficha de contrato modificado")
            continue
        estado = guardar_version(ruta, sin_volatiles(html).encode("utf-8"))
        resumen[estado] = resumen.get(estado, 0) + 1
        ficha["fecha_modificacion_ficha"] = ficha.get("fecha_modificacion")
    guardar_json(raw / "_inventario.json", inv)
    return inv


# ─────────────────────────────────────────────────────────────
# 5. Tablas
# ─────────────────────────────────────────────────────────────

def _json(valor):
    return json.dumps(valor, ensure_ascii=False, sort_keys=True) if valor else None


def _persona(registro, campo_nombre="empresa", campos_nif=("nif",)):
    """Quita nombre y NIF de una persona física (ante la duda, persona) y lo marca."""
    if es_persona_fisica(registro.get(campo_nombre)):
        registro[campo_nombre] = None
        for campo in campos_nif:
            registro.pop(campo, None)
        registro["_persona_fisica"] = "sí"
    return registro


def construir_tablas(raw, inv):
    """Las dos tablas desde todas las fichas en raw/fichas (también las de contratos que ya no salen)."""
    raw = Path(raw)
    en_ultimo = set()
    for datos in inv.get("anios", {}).values():
        en_ultimo.update(datos.get("contratos", []))
    contratos, modificaciones = [], []
    for ruta in sorted((raw / "fichas").glob("*.html")):
        clave = ruta.stem
        cod, ticket = clave.split("_", 1)
        c = leer_ficha(ruta.read_text(encoding="utf-8"))
        meta = inv.get("contratos", {}).get(clave, {})
        url = f"{FICHA}?Cod={cod}&Ticket={ticket}"
        comunes = {"_url": url, "_archivo_origen": str(ruta.relative_to(raw)), "_en_ultima_descarga": clave in en_ultimo}
        mods = c.pop("modificaciones")
        suma, alguno = 0.0, False
        for m in mods:
            m["importe_modificacion"] = importe(m.get("importe_modificacion_texto"))
            if m["importe_modificacion"] is not None:
                suma, alguno = suma + float(m["importe_modificacion"]), True
            for campo in ("fecha_modificacion", "fecha_inicio_ejecucion", "fecha_fin_ejecucion"):
                m[campo] = fecha_iso(m.get(campo))
            m["norma"], m["articulo"] = norma_y_articulo(m.get("motivo"))
            m["otros"] = _json(m.get("otros"))
            _persona(m, "empresa", ())
            m.update(cod_entidad=cod, ticket=ticket, entidad=c["entidad"], denominacion=c.get("denominacion"), **comunes)
            modificaciones.append(m)
        adjudicatarios = [_persona(dict(a)) for a in c["adjudicatarios"]]
        contratos.append({
            **{k: c.get(k) for k in ("entidad", "organo_contratacion", "denominacion", "anuncio_cod", "modalidad",
                                     "procedimiento", "estado", "importe_total_texto")},
            "cod_entidad": cod, "ticket": ticket,
            "cpv": "; ".join(c["cpv"]) or None, "cpv_descripcion": "; ".join(c["cpv_descripcion"]) or None,
            "lotes": _json(c["lotes"]), "adjudicatarios": _json(adjudicatarios),
            "importe_total": importe(c.get("importe_total_texto")), "otros": _json(c["otros"]),
            "n_modificaciones": str(len(mods)), "importe_modificaciones": f"{suma:.2f}" if alguno else None,
            "_fecha_modificacion_listado": meta.get("fecha_modificacion"),
            "_anios_listado": ", ".join(str(a) for a in meta.get("anios", [])) or None,
            "_fecha_descarga": fecha_version(ruta), **comunes,
        })
    tc = pd.DataFrame(contratos, columns=COLUMNAS_CONTRATOS)
    tm = pd.DataFrame(modificaciones, columns=COLUMNAS_MODIFICACIONES)
    return tc, tm


def _ordenar(columnas):
    return lambda df: df[columnas]


def generar_parquet(salida, raw, resumen):
    inv = leer_inventario(raw)
    tc, tm = construir_tablas(raw, inv)
    for nombre, df, columnas in (("navarra_contratos_modificados.parquet", tc, COLUMNAS_CONTRATOS),
                                 ("navarra_modificaciones.parquet", tm, COLUMNAS_MODIFICACIONES)):
        estado = escribir_parquet(df, Path(salida) / nombre, ordenar_columnas=_ordenar(columnas))
        print(f"  {nombre}: {len(df)} filas ({estado})")
        resumen["tablas"][nombre] = len(df)
    return tc, tm


def main(argv=None):
    parser = argparse.ArgumentParser(description="Contratos modificados del Portal de Contratación de Navarra")
    parser.add_argument("--salida", type=Path, default=SALIDA, help=f"carpeta de salida (por defecto {SALIDA})")
    parser.add_argument("--desde", type=int, default=PRIMER_ANIO, help=f"primer año de modificación ({PRIMER_ANIO})")
    parser.add_argument("--hasta", type=int, help="último año de modificación (por defecto, el actual)")
    parser.add_argument("--solo-procesar", action="store_true", help="no descargar: solo los Parquet con lo que hay en raw/")
    parser.add_argument("--comprobar-todo", action="store_true",
                        help="volver a listar los años cerrados y a pedir todas las fichas")
    args = parser.parse_args(argv)
    hoy = date.today()
    hasta = args.hasta or hoy.year
    salida = Path(args.salida)
    raw = salida / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    print("=" * 70 + f"\n{TITULO}\n" + "=" * 70 + f"\nAños: {args.desde}-{hasta}\nDestino: {salida.resolve()}")
    resumen = {"fallidos": [], "tablas": {}}
    sesion = Sesion()
    if not args.solo_procesar:
        descargar(raw, args.desde, hasta, args.comprobar_todo, sesion, hoy, resumen)
    generar_parquet(salida, raw, resumen)
    linea = {"fecha": iso(datetime.now(timezone.utc)), "peticiones": sesion.peticiones,
             **{k: v for k, v in resumen.items() if k not in ("fallidos",)}, "fallidos": resumen["fallidos"]}
    with open(raw / "descarga_log.txt", "a", encoding="utf-8") as f:
        f.write(json.dumps(linea, ensure_ascii=False, sort_keys=True) + "\n")
    for fallo in resumen["fallidos"]:
        print(f"  ❌ {fallo}")
    return 1 if resumen["fallidos"] else 0


if __name__ == "__main__":
    sys.exit(main())
