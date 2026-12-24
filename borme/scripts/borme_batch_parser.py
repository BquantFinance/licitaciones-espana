#!/usr/bin/env python3
"""
BORME Batch Parser v2 - Parquet
================================
Procesa todos los BORME-A-*.pdf (2009-2026) y genera:
  1. borme_empresas.parquet - una fila por empresa x acto (matching con licitaciones)
  2. borme_cargos.parquet   - una fila por cargo (red de personas)

Uso:
  python borme_batch_parser.py --input D:/Licitaciones/borme_pdfs --workers 8
  python borme_batch_parser.py --input D:/Licitaciones/borme_pdfs --workers 16 --resume
  python borme_batch_parser.py --input D:/Licitaciones/borme_pdfs --reprocesar
  python borme_batch_parser.py --input D:/Licitaciones/borme_pdfs \\
      --semilla borme/data/borme_empresas_pub.parquet --semilla borme/data/borme_cargos_pub.parquet

Sin perder lo ya parseado (sesgo del superviviente, comun/historico.py; detalle
en la sección BATCH RUNNER):
  - Cada ejecución parsea solo los PDF nuevos o cambiados y acumula el resultado
    sobre las tablas anteriores (acumular). Las filas de los PDF que ya no están
    en disco se conservan; si un PDF da otro resultado al volver a parsearlo
    (--reprocesar, tras cambiar el parser), las filas anteriores se conservan con
    _en_ultima_descarga=False. Columnas de control: _primera_descarga,
    _ultima_descarga y _en_ultima_descarga (y _origen en las de la semilla).
  - Las tablas se escriben con guardar_registros: la anterior pasa a _historico/.
  - --semilla <parquet publicado>: añade los actos del release que no salen del
    parse, marcados con _origen='release v2026.02'.

Basado en datos de la Agencia Estatal Boletin Oficial del Estado (https://www.boe.es)
"""

import os
import re
import sys
import json
import shutil
import logging
import argparse
import pdfplumber
from pathlib import Path
from typing import List, Dict, Tuple
from datetime import datetime, timezone
from concurrent.futures import ProcessPoolExecutor, as_completed

try:
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
except ImportError:
    print("pip install pandas pyarrow")
    raise

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from comun.historico import (  # noqa: E402
    ANADIDA, COLUMNAS_META, HISTORICO, ORIGEN_SEMILLA, PRESENTE_CLAVE, acumular, guardar_registros,
    imprimir_informe_semilla, informe_semilla, leer_registros, sembrar, versiones,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[logging.StreamHandler()]
)
log = logging.getLogger(__name__)

# =====================================================================
# CONSTANTES
# =====================================================================

PROVINCIAS = {
    "ALBACETE","ALICANTE","ALICANTE/ALACANT","ALMERIA","ALMERÍA",
    "ARABA/ÁLAVA","ASTURIAS","AVILA","ÁVILA","BADAJOZ",
    "BARCELONA","BIZKAIA","BURGOS","CACERES","CÁCERES",
    "CADIZ","CÁDIZ","CANTABRIA","CASTELLON","CASTELLÓN","CASTELLÓN/CASTELLÓ",
    "CIUDAD REAL","CORDOBA","CÓRDOBA","A CORUÑA","CUENCA",
    "GIPUZKOA","GIRONA","GRANADA","GUADALAJARA","HUELVA",
    "HUESCA","ILLES BALEARS","JAEN","JAÉN","LEON","LEÓN",
    "LLEIDA","LUGO","MADRID","MALAGA","MÁLAGA","MELILLA",
    "MURCIA","NAVARRA","OURENSE","PALENCIA","LAS PALMAS",
    "PONTEVEDRA","LA RIOJA","SALAMANCA","SEGOVIA","SEVILLA",
    "SORIA","TARRAGONA","SANTA CRUZ DE TENERIFE","TERUEL",
    "TOLEDO","VALENCIA","VALENCIA/VALÈNCIA","VALLADOLID",
    "ZAMORA","ZARAGOZA","CEUTA",
}

COD_PROVINCIA = {
    "01":"ARABA/ÁLAVA","02":"ALBACETE","03":"ALICANTE","04":"ALMERÍA",
    "05":"ÁVILA","06":"BADAJOZ","07":"ILLES BALEARS","08":"BARCELONA",
    "09":"BURGOS","10":"CÁCERES","11":"CÁDIZ","12":"CASTELLÓN",
    "13":"CIUDAD REAL","14":"CÓRDOBA","15":"A CORUÑA","16":"CUENCA",
    "17":"GIRONA","18":"GRANADA","19":"GUADALAJARA","20":"GIPUZKOA",
    "21":"HUELVA","22":"HUESCA","23":"JAÉN","24":"LEÓN","25":"LLEIDA",
    "26":"LA RIOJA","27":"LUGO","28":"MADRID","29":"MÁLAGA","30":"MURCIA",
    "31":"NAVARRA","32":"OURENSE","33":"ASTURIAS","34":"PALENCIA",
    "35":"LAS PALMAS","36":"PONTEVEDRA","37":"SALAMANCA",
    "38":"SANTA CRUZ DE TENERIFE","39":"CANTABRIA","40":"SEGOVIA",
    "41":"SEVILLA","42":"SORIA","43":"TARRAGONA","44":"TERUEL",
    "45":"TOLEDO","46":"VALENCIA","47":"VALLADOLID","48":"BIZKAIA",
    "49":"ZAMORA","50":"ZARAGOZA","51":"CEUTA","52":"MELILLA",
    "99":"REGISTROS MERCANTILES CENTRALES",
}

ACTOS = [
    # Constitución y extinción
    "Constitución","Disolución","Extinción",
    # Cargos
    "Ceses/Dimisiones","Nombramientos","Revocaciones","Reelecciones",
    "Cancelaciones de oficio de nombramientos",
    "Nombramiento de administradores",
    # Modificaciones
    "Modificaciones estatutarias",
    "Cambio de domicilio social","Cambio de objeto social",
    "Cambio de denominación social",
    "Ampliación del objeto social","Ampliacion del objeto social",
    "Ampliación de capital","Reducción de capital",
    # Operaciones societarias
    "Fusión por absorción","Fusión","Escisión","Transformación de sociedad",
    "Transformación",
    # Concursal
    "Situación concursal",
    "Auto de declaración de concurso",
    "Auto de apertura de la fase de liquidación",
    "Auto de conclusión del concurso",
    "Revocación de administradores concursales",
    "Crédito incobrable",
    # Hoja registral
    "Cierre provisional hoja registral",
    "Reapertura hoja registral",
    # Unipersonalidad
    "Declaración de unipersonalidad",
    "Pérdida del carácter de unipersonalidad",
    "Pérdida del caracter de unipersonalidad",
    # Otros
    "Otros conceptos","Fe de erratas","Depósito de cuentas anuales",
    "Empresario Individual","Sociedad unipersonal",
]

# =====================================================================
# REGEX
# =====================================================================

# Inicio de anuncio "57315 - EMPRESA SL.". La numeración se reinicia cada año,
# así que el primer BORME del año trae anuncios de 1-3 cifras (ver _entry_starts)
ENTRY_START_RE = re.compile(r'^(\d{1,7})\s*-\s*', re.MULTILINE)

# Generic body start detector (approach B):
# Company names are ALL CAPS. Body starts at first mixed-case word after ". "
# that is NOT a legal form word (Sociedad, Limitada, etc.)
_BODY_START_RE = re.compile(r'(?<=\.)\s+(?=[A-ZÁÉÍÓÚÑ][a-záéíóúñ]{2,})')
_FE_ERRATAS_RE = re.compile(r'\.\s+Fe de erratas')  # special case: "Fe" too short

_LEGAL_FORMS = frozenset({
    'Sociedad', 'Limitada', 'Anónima', 'Anonima', 'Cooperativa', 'Profesional',
    'Laboral', 'Deportiva', 'Unipersonal', 'Civil', 'Comanditaria', 'Colectiva',
    'Comandita', 'Agrupación', 'Agrupacion', 'Europea', 'Responsabilidad',
    'Sucursal', 'Nueva', 'Empresa',
})

# ACTOS still used for detecting which actos are present in body text
_ACTO_KW_RE = re.compile(
    r'(?:' + '|'.join(re.escape(a) for a in ACTOS) + r'|Datos registrales)[.:]')
# Acto pegado al nombre sin el punto que lo separa: tras el sufijo del registro en las
# provincias con varios ("HIERROS LOIS SL(R.M. A CORUÑA) Ceses/Dimisiones.") o tras la
# última palabra del nombre ("... CANALES Y PUERTOS Ceses/Dimisiones."). Los nombres van
# en mayúsculas y los actos no, así que el nombre de un acto seguido de "." o ":" y un
# espacio (o el final) es el principio del cuerpo.
_ACTO_PEGADO_RE = re.compile(
    r'(?:(?<=\))\s*|(?<=[A-ZÁÉÍÓÚÑÜ0-9])\s+)(?=(?:'
    + '|'.join(re.escape(a) for a in sorted(ACTOS, key=len, reverse=True))
    + r'|Datos registrales)[.:](?:\s|$))')

# Cargo generico: captura CUALQUIER abreviatura seguida de : y NOMBRES EN MAYUSCULAS
CARGO_RE = re.compile(
    r'(?<=\.\s)'
    r'([A-Z][A-Za-záéíóúñ.\s/\-\d=]{0,25}?)'
    r':\s*'
    r'([A-ZÁÉÍÓÚÑ][A-ZÁÉÍÓÚÑ\d\s;,.\-]+?)'
    r'(?:\.\s|$)'
)

# Excluir falsos positivos del regex de cargos
CARGO_EXCLUDE = frozenset({
    # Field labels
    'Objeto social', 'Domicilio', 'Capital', 'Datos registrales',
    'ACTIVIDAD PRINCIPAL', 'Comienzo de operaciones',
    'Artículo de los estatutos', 'ARTICULO',
    # Acto/section names that match cargo pattern but aren't cargos
    'Otros conceptos', 'Sociedades absorbidas', 'Resoluciones',
    'Denominación y forma adoptada',
})
CARGO_EXCLUDE_RE = re.compile(
    r'^(?:ART(?:ICULO|S)?[\s.\d,]+|CNAE\s|ACTIVIDAD)', re.IGNORECASE)

# Secciones de cargos -> tipo_acto
SECTION_MAP = {
    'Nombramientos': 'nombramiento',
    'Ceses/Dimisiones': 'cese',
    'Revocaciones': 'revocacion',
    'Reelecciones': 'reeleccion',
    'Cancelaciones de oficio de nombramientos': 'cancelacion',
}

# Datos registrales de cada asiento: tomo (T), libro (L), folio (F), sección (S), hoja (H),
# inscripción o anotación (I/A) y su fecha. Variantes reales:
#   "T 856, L 683, F 96, S 8, H CC 11959, I/A 2 (29.01.15)"       con libro
#   "T 16030 , F 160, S 8, H M 271304, I/A 6 ( 2.02.15)"          sin libro
#   "S 8 , H GC 63782, I/A 1 (13.01.25)"                          sin tomo ni folio (registro
#                                                                 electrónico: desde 2024 en
#                                                                 unas provincias, 2025 en todas)
#   "H NA004126, I/A00037", "H SE106228", "H 605"                 hoja sin espacio o sin letras
#   "I/A 1 B", "I/A N 2", "I/A C", "I/AN.Mar B", "I/A I2N4"       inscripción con letras
#   "H M 82294,BIS , I/ 46 .(26.04.10)", "H 3,S-3 , I/ 80 .( 2.11.17)"  hoja con sufijo, "I/" sin A
#   "H BI 12710,b , I/ 3 .(22.01.10)", "H M 380921,1 , I/ 5 .(28.01.09)" sufijo en minúsculas o cifras
#   "H H 6286,H , I/ NOTA .B.", "H OR 57,NE , I/ 2 .N.", "I/ 1 ..."  un carácter entre puntos y sin fecha,
#   "H BI 3350,A , I/ 10 .M.) 2 11 18."                           o con la fecha detrás, separada por espacios
#   "I/A 3 Folio electrónico , Irus 1000114479877 ( 15/04/2025)"  folio electrónico, fecha con barras
#   "T 4561 , F , S , H AS 62018", "T , F , S 8, H M 593951", ", H M 491540"  campos vacíos (mayo-junio de 2024)
DATOS_REG_RE = re.compile(
    r'Datos registrales\s*[.:]\s*,?\s*'
    r'(?:T\s*(?P<tomo>\d+)?\s*,\s*)?'
    r'(?:L\s*(?P<libro>\d+)?\s*,\s*)?'
    r'(?:F\s*(?P<folio>\d+)?\s*,\s*)?'
    r'(?:S\s*(?P<seccion>\d+)?\s*,\s*)?'
    r'H\s*(?P<hoja>[A-Z]{0,3}\s*\d+(?:\s*,\s*[^\s,()]{1,12})?)\s*,\s*'
    r'I\s*/\s*A?\s*(?P<inscripcion>[^(]{0,60}?)\s*'
    r'(?:\.?\s*\(\s*\(?\s*(?P<fecha>\d{1,2}[./]\d{1,2}[./]\d{2,4})\s*\)'
    r'|\.\s*[A-Za-z0-9ªº.]?\s*\.(?:\s*\)\s*(?P<fecha_esp>\d{1,2}\s+\d{1,2}\s+\d{2,4})(?!\d))?)')
# En el folio electrónico la inscripción sigue de "Folio electrónico , Irus <código>": solo la inscripción
_FOLIO_ELECTRONICO_RE = re.compile(r'\s*,?\s*Folio electr.*$')
# Columnas que salen de DATOS_REG_RE (grupo -> columna)
DATOS_REG_COLUMNAS = {"tomo": "tomo", "libro": "libro", "folio": "folio", "seccion": "seccion",
                      "hoja": "hoja_registral", "inscripcion": "inscripcion", "fecha": "fecha_inscripcion"}
# El domicilio termina en "(MUNICIPIO)." si no le sigue "Capital:"
DOMICILIO_RE = re.compile(
    r'Domicilio[.:]\s*(.+?)(?:[.]\s*Capital[.:]|(?<=\))\.(?=\s|$)|$)', re.DOTALL)
CAPITAL_RE = re.compile(r'Capital[.:]\s*([\d.,]+)\s*Euros')
# Ampliación/reducción: "Capital: <importe ampliado> Euros. Resultante Suscrito: <capital> Euros"
RESULTANTE_RE = re.compile(r'Resultante Suscrito[.:]\s*([\d.,]+)\s*Euros')
OBJETO_RE = re.compile(r'Objeto social[.:]\s*(.+?)(?:[.]\s*Domicilio[.:]|$)', re.DOTALL)
COMIENZO_RE = re.compile(r'Comienzo de operaciones[.:]\s*(\d(?:[\d.]*\d)?)')

# ---------------------------------------------------------------------
# actos_detalle: el texto calificador de cada acto ("Disolución. Voluntaria.",
# "Auto de conclusión del concurso. Insuficiencia de la masa activa.") que la
# lista `actos` pierde. Un elemento por acto, en el orden y con el separador de
# `actos`: "Disolución=Voluntaria|Extinción=". Sin datos de personas:
#  - los cargos (Nombramientos, Ceses...) no llevan detalle;
#  - de los actos concursales solo se guarda el tipo de resolución, su
#    calificador y la fecha, nunca el juzgado, el juez, el administrador
#    concursal ni el texto libre de "Resoluciones:";
#  - "Otros conceptos" (texto libre) solo da las palabras clave que contiene
#    (OTROS_CONCEPTOS_CLAVE), no el texto;
#  - un calificador con dos palabras seguidas en mayúsculas (forma de los
#    nombres en el BORME) se sustituye por DETALLE_OMITIDO, salvo en los actos
#    cuyo calificador son denominaciones de sociedades (DETALLE_SOCIEDADES).
# ---------------------------------------------------------------------
DETALLE_SOCIEDADES = frozenset({
    "Fusión por absorción", "Fusión", "Escisión", "Transformación de sociedad"})
DETALLE_ACTOS = DETALLE_SOCIEDADES | frozenset({
    "Disolución", "Extinción", "Situación concursal", "Auto de declaración de concurso",
    "Auto de apertura de la fase de liquidación", "Auto de conclusión del concurso",
    "Otros conceptos"})
DETALLE_OMITIDO = "(omitido)"
DETALLE_MAX = 300
# Palabras clave de "Otros conceptos" (sin tildes, en minúsculas) -> etiqueta. Varias claves
# pueden dar la misma etiqueta (sale una vez)
OTROS_CONCEPTOS_CLAVE = (
    ("concurs", "concurso"), ("liquidacion", "liquidación"), ("fusion", "fusión"),
    ("escision", "escisión"), ("cesion global", "cesión global"), ("cierre", "cierre"),
    ("microempresa", "microempresas"),
    ("unipersonal", "unipersonalidad"), ("socio unico", "unipersonalidad"), ("socia unica", "unipersonalidad"),
)
# ---------------------------------------------------------------------
# Unipersonalidad escrita dentro de "Otros conceptos". El Registro Mercantil de
# Barcelona no usa los rótulos "Declaración de unipersonalidad" ni "Pérdida del
# carácter de unipersonalidad": lo publica en mayúsculas dentro de "Otros conceptos:"
#   "Otros conceptos: DECLARACION DE SOCIEDAD UNIPERSONAL, SIENDO SOCIO UNICO ..."
#   "Otros conceptos: DECLARACION DE UNIPERSONALIDAD. SOCIO UNICO: ..."
#   "Otros conceptos: SOCIEDAD UNIPERSONAL.SOCIO UNICO: ..."
#   "Otros conceptos: DECLARACION DE CAMBIO DE SOCIO UNICO, SIENDO EL NUEVO SOCIO ..."
#   "Otros conceptos: CAMBIO DE SOCIO UNICO. NUEVO SOCIO UNICO: ..."
#   "Otros conceptos: PERDIDA DE LA CONDICION DE SOCIEDAD UNIPERSONAL."
#   "Otros conceptos: DECLARACION DE LA PERDIDA DEL CARACTER DE UNIPERSONAL."
#   "Otros conceptos: DECLARACION DE CESE DE UNIPERSONALIDAD."  (también en Madrid)
# Medido en Postgres (14-dic-2026): 0 anuncios de Barcelona con "unipersonal" en
# `actos` de 2009 a 2026, frente a 48.145 de Madrid solo en 2025. Cuando el texto de
# "Otros conceptos" (sin tildes, en minúsculas) casa con una de estas frases, el acto
# estándar se añade a `actos` (al final y sin duplicar), con su elemento vacío en
# `actos_detalle`; "Otros conceptos" se queda en la lista con la etiqueta
# "unipersonalidad". Nunca se guarda el socio (puede ser una persona física).
# Los ceses: Barcelona los publica como "Revocaciones" (tipo_acto "revocacion"), no
# como "Ceses/Dimisiones", y no publica "Reelecciones". El parser no los convierte:
# servir lo que se publica (docs/PRINCIPIOS.md, regla 1). Quien cuente ceses por
# provincia tiene que sumar "revocacion" en Barcelona (docs/fuentes/borme.md).
# ---------------------------------------------------------------------
UNIPERSONALIDAD_OTROS = (
    (re.compile(r'perdida de la condicion de (?:sociedad )?unipersonal|perdida del caracter de unipersonal'
                r'|cese de (?:la )?unipersonal'),
     "Pérdida del carácter de unipersonalidad"),
    (re.compile(r'declaracion de (?:sociedad )?unipersonal|^sociedad unipersonal|cambio de socio unico'),
     "Declaración de unipersonalidad"),
)
# Rótulos de ACTOS que ya dicen lo mismo: si el anuncio trae uno, no se añade el acto. "Sociedad unipersonal"
# ("Sociedad unipersonal. Cambio de identidad del socio único: ...", Illes Balears y otros) es el rótulo
# estándar del cambio de socio único: con él, un "cambio de socio único" en "Otros conceptos" no suma otro acto
_MISMO_ACTO = {"Pérdida del carácter de unipersonalidad": ("Pérdida del carácter de unipersonalidad",
                                                           "Pérdida del caracter de unipersonalidad"),
               "Declaración de unipersonalidad": ("Declaración de unipersonalidad", "Sociedad unipersonal")}
# Inicio de un acto: su nombre tras un punto o dos puntos (o al principio del cuerpo)
_ACTO_INICIO_RE = re.compile(
    r'(?:(?<=[.:]\s)|^)(?:' + '|'.join(re.escape(a) for a in sorted(ACTOS, key=len, reverse=True))
    + r'|Datos registrales)[.:]')
# Fin del calificador: datos del juzgado, del juez o texto libre de la resolución
_DETALLE_CORTE_RE = re.compile(r'\s*(?:Juzgado|Juez|Resoluciones|Administrador Concursal)\s*:')
# Marca lateral "Verificable en https://www.boe.es" que pdfplumber extrae invertida
_MARCA_LATERAL_RE = re.compile(r'\s*se\.eob\.www//:sptth ne elbacifireV\s*')
# Dos palabras seguidas en mayúsculas: así escribe el BORME los nombres de personas
_NOMBRE_RE = re.compile(r'\b[A-ZÁÉÍÓÚÑÜ]{2,}[,.]?\s+[A-ZÁÉÍÓÚÑÜ]{2,}\b')
# Fin de una "Situación concursal": el juzgado, la siguiente o los datos registrales
_FIN_SITUACION_RE = re.compile(r'Juzgado\s*:|Juez\s*:|Situación concursal\.|Datos registrales')
_SITUACION_RE = re.compile(
    # El número del procedimiento puede llevar puntos ("1.022/2022")
    r'(?:Procedimiento concursal.*?\.\s*(?=FIRME|Fecha de resolución))?(?:FIRME:\s*\w+,\s*)?'
    r'(?:Fecha de resolución\s*(\d{1,2})/(\d{1,2})/(\d{4})\.?\s*)?')


def _limpiar_detalle(s: str) -> str:
    s = _MARCA_LATERAL_RE.sub(' ', s)
    s = _DETALLE_CORTE_RE.split(s, maxsplit=1)[0]
    s = re.sub(r'\s+', ' ', s).strip().rstrip('.').strip().replace('|', '/')
    return s[:DETALLE_MAX]


def _seguro(acto: str, s: str) -> str:
    """El calificador, o DETALLE_OMITIDO si puede llevar el nombre de una persona.
    En DETALLE_SOCIEDADES ("Sociedades absorbidas: X SL. Y SL") se corta antes de
    una segunda etiqueta con dos puntos (p.ej. un cargo "Apoderado: ...")."""
    if acto in DETALLE_SOCIEDADES:
        cabeza, dos_puntos, resto = s.partition(':')
        if ':' in resto:
            resto = resto[:max(resto.rfind('. ', 0, resto.index(':')), 0)]
        return (cabeza + dos_puntos + resto).strip().rstrip('.').strip()
    if s and _NOMBRE_RE.search(s):
        return DETALLE_OMITIDO
    return s


def _detalle_situacion(texto: str) -> str:
    """"Situación concursal": tipo de resolución, su calificador y su fecha
    ("Auto de declaración de concurso. Voluntario (2026-05-04)")."""
    m = _SITUACION_RE.match(texto)
    resto = texto[m.end():]
    fecha = f" ({m.group(3)}-{int(m.group(2)):02d}-{int(m.group(1)):02d})" if m.group(1) else ""
    partes = [p.strip() for p in resto.split('. ') if p.strip()][:2]
    tipo = _seguro("Situación concursal", ". ".join(partes))
    return (tipo + fecha).strip()


def _actos_detalle(body: str, actos: list) -> str:
    """actos_detalle de un anuncio: "acto=calificador" por cada acto de `actos`
    (mismo orden), separados por "|". Ver DETALLE_ACTOS."""
    # El cuerpo sin saltos ni la marca lateral, y cortado en los inicios de acto
    texto = _MARCA_LATERAL_RE.sub(' ', body)
    inicios = list(_ACTO_INICIO_RE.finditer(texto))
    segmentos = {}
    for j, m in enumerate(inicios):
        nombre = m.group(0)[:-1]
        if nombre not in DETALLE_ACTOS:
            continue
        fin = inicios[j + 1].start() if j + 1 < len(inicios) else len(texto)
        bruto = texto[m.end():fin]
        if nombre == "Situación concursal":
            # El tipo de resolución puede ser otro acto de ACTOS (Auto de declaración
            # de concurso...) o no ("Sentencia de aprobación del convenio"): se toma
            # hasta el juzgado
            fin = _FIN_SITUACION_RE.search(texto, m.end())
            valor = _detalle_situacion(_limpiar_detalle(texto[m.end():fin.start() if fin else len(texto)]) + ". ")
        elif nombre == "Otros conceptos":
            plano = _plano_otros(bruto)
            valor = ",".join(dict.fromkeys(etiqueta for clave, etiqueta in OTROS_CONCEPTOS_CLAVE if clave in plano))
        else:
            valor = _seguro(nombre, _limpiar_detalle(bruto))
        if valor:
            segmentos.setdefault(nombre, []).append(valor)
    return "|".join(f"{a}=" + "; ".join(segmentos.get(a, [])).replace('|', '/') for a in actos)


def _plano_otros(bruto: str) -> str:
    """Texto de un "Otros conceptos" sin tildes, en minúsculas y con los espacios
    normalizados, hasta los datos del juzgado (_DETALLE_CORTE_RE)."""
    texto = _DETALLE_CORTE_RE.split(_MARCA_LATERAL_RE.sub(' ', bruto), maxsplit=1)[0]
    return re.sub(r'\s+', ' ', _quitar_tildes(texto)).strip().lower()


def _actos_de_otros_conceptos(body: str, actos: list) -> list:
    """Actos estándar de unipersonalidad escritos dentro de "Otros conceptos"
    (UNIPERSONALIDAD_OTROS) que no están ya en `actos`, en el orden de la tabla."""
    texto = _MARCA_LATERAL_RE.sub(' ', body)
    inicios = list(_ACTO_INICIO_RE.finditer(texto))
    planos = [_plano_otros(texto[m.end():inicios[j + 1].start() if j + 1 < len(inicios) else len(texto)])
              for j, m in enumerate(inicios) if m.group(0)[:-1] == "Otros conceptos"]
    nuevos = []
    for patron, acto in UNIPERSONALIDAD_OTROS:
        if any(patron.search(p) for p in planos) and not any(
                a in actos for a in _MISMO_ACTO.get(acto, (acto,))):
            nuevos.append(acto)
    return nuevos


def _quitar_tildes(s: str) -> str:
    return s.translate(str.maketrans("áéíóúÁÉÍÓÚüÜ", "aeiouAEIOUuU"))


def _datos_registrales(body: str) -> dict:
    """{columna: valor} de los datos registrales del asiento (DATOS_REG_COLUMNAS), solo
    los que trae; {} si no los trae o no se leen. La marca lateral "Verificable en
    https://www.boe.es" puede caer en medio: se quita antes."""
    m = DATOS_REG_RE.search(_MARCA_LATERAL_RE.sub(' ', body))
    if not m:
        return {}
    datos = {}
    for grupo, columna in DATOS_REG_COLUMNAS.items():
        valor = m.group(grupo)
        if grupo == "fecha" and valor is None and m.group("fecha_esp"):
            valor = re.sub(r'\s+', '.', m.group("fecha_esp"))   # "2 11 18" -> "2.11.18"
        if valor is not None:
            valor = re.sub(r'\s+', ' ', valor).strip()
            if grupo == "inscripcion":
                valor = _FOLIO_ELECTRONICO_RE.sub('', valor).rstrip(').').strip()
            elif grupo == "fecha":
                valor = valor.replace('/', '.')
            if valor:
                datos[columna] = valor
    return datos if "hoja_registral" in datos else {}


_SKIP_LINES = frozenset([
    "SECCIÓN PRIMERA","Empresarios","Actos inscritos",
    "SECCIÓN SEGUNDA","Anuncios y avisos legales",
    "Otros actos publicados en el Registro Mercantil",
])

# =====================================================================
# FUNCIONES AUXILIARES
# =====================================================================

def _clean(raw: str) -> str:
    lines = []
    for line in raw.split("\n"):
        s = line.strip()
        if s.startswith("BOLETÍN OFICIAL DEL REGISTRO"): continue
        if s.startswith("Núm.") and "Pág." in s: continue
        if re.match(r'^[\d-]+[A-Z]-EMROB$', s): continue
        if s == ":evc": continue
        if s.startswith("http://www.boe.es"): continue
        if "D.L.: M-5188" in s: continue
        if s in _SKIP_LINES: continue
        lines.append(line)
    return "\n".join(lines)


# Tras "NNNN - " un anuncio trae el nombre en mayúsculas; una línea del cuerpo como los
# códigos CNAE del objeto social ("6820 - Alquiler de bienes...") sigue con una palabra en
# minúsculas (ver _entry_starts)
_TRAS_NUMERO_MINUSCULAS_RE = re.compile(r'[A-ZÁÉÍÓÚÑ][a-záéíóúñ]')


def _entry_starts(text: str) -> list:
    """Inicios de anuncio. Un número de 1-3 cifras (primer BORME del año) solo se
    acepta con formato "N - " y si es el primero o continúa la numeración, para
    no cortar en líneas que empiezan por p.ej. "12 - 2º B" dentro de un domicilio.
    Uno de 4 o más cifras que no continúa la numeración (anterior + 1) es una línea
    del cuerpo, y no abre anuncio, si sigue con una palabra en minúsculas, si la
    numeración continúa más adelante, o si va hacia atrás y no le sigue su propio
    número + 1: los códigos CNAE del objeto social a principio de línea ("6820 -
    Alquiler de bienes inmobiliarios...") abrían un anuncio falso con ese texto por
    nombre, dejaban sin el resto (datos registrales, cargos) al anuncio de verdad y,
    en el primer BORME del año, hacían descartar los anuncios siguientes de 1-3
    cifras. Si no, es un hueco en la numeración y el número abre anuncio, como antes."""
    candidatos = list(ENTRY_START_RE.finditer(text))
    minusculas = [bool(_TRAS_NUMERO_MINUSCULAS_RE.match(text, m.end())) for m in candidatos]
    # número -> posiciones de los candidatos con ese número que pueden ser anuncios
    posiciones = {}
    for i, m in enumerate(candidatos):
        if not minusculas[i]:
            posiciones.setdefault(int(m.group(1)), []).append(i)

    def despues(numero, i):
        return any(j > i for j in posiciones.get(numero, ()))

    starts = []
    for i, m in enumerate(candidatos):
        num = m.group(1)
        if len(num) < 4:
            if (num.startswith("0") or not m.group(0).startswith(num + " ")
                    or (starts and int(num) != int(starts[-1].group(1)) + 1)):
                continue
        elif starts and int(num) != int(starts[-1].group(1)) + 1:
            sigue = int(starts[-1].group(1)) + 1
            if (minusculas[i] or despues(sigue, i)
                    or (int(num) < sigue and not despues(int(num) + 1, i))):
                continue
        starts.append(m)
    return starts


def _normalize_empresa(name: str) -> str:
    n = name.upper().strip()
    for suffix in [
        " SOCIEDAD ANONIMA DEPORTIVA", " SOCIEDAD ANONIMA",
        " SOCIEDAD LIMITADA PROFESIONAL", " SOCIEDAD LIMITADA LABORAL",
        " SOCIEDAD LIMITADA NUEVA EMPRESA", " SOCIEDAD LIMITADA",
        " SOCIEDAD COOPERATIVA ANDALUZA", " SOCIEDAD COOPERATIVA",
        " SOCIEDAD CIVIL PROFESIONAL", " SOCIEDAD CIVIL",
        " AGRUPACION DE INTERES ECONOMICO",
        " SAU", " SLU", " SAD", " SLL", " SLP", " SLNE",
        " SA SME", " SA", " SL", " SC", " SCA", " SCCL", " SCOOP",
        " SE", " SRL", " AIE",
    ]:
        if n.endswith(suffix):
            n = n[:-len(suffix)].strip()
            break
    n = re.sub(r'[.,;]+$', '', n).strip()
    return n


def _extract_cargo_and_tipo(raw_cargo: str, body: str, match_start: int) -> Tuple[str, str]:
    c = raw_cargo.strip()
    # 1) El match incluye prefijo de seccion?
    for prefix, tipo in SECTION_MAP.items():
        if c.startswith(prefix + '. ') or c.startswith(prefix + '.'):
            cargo = c[len(prefix):].strip().lstrip('. ').strip()
            return cargo, tipo
    # 2) Buscar seccion mas cercana antes del match
    pre = body[:match_start]
    positions = {}
    for kw, tipo in SECTION_MAP.items():
        pos = pre.rfind(kw)
        if pos != -1:
            positions[tipo] = pos
    if positions:
        return c, max(positions, key=positions.get)
    return c, "nombramiento"


# =====================================================================
# PARSER PRINCIPAL
# =====================================================================

def parse_single_pdf(pdf_path: str) -> Tuple[List[Dict], List[Dict]]:
    path = Path(pdf_path)
    # Una versión anterior guardada en <día>/_historico/ lleva el nombre del PDF
    fname = _nombre_pdf(path)

    bm = re.match(r'BORME-([A-Z])-(\d{4})-(\d+)-(\d+)', fname)
    if not bm:
        return [], []

    tipo = bm.group(1)
    year = int(bm.group(2))
    numero = int(bm.group(3))
    cod_prov = bm.group(4)
    provincia_filename = COD_PROVINCIA.get(cod_prov, "")

    # Fecha de la ruta (.../YYYY/MM/DD/<pdf>, estructura del scraper). Se busca
    # desde el final y anclada al año del fichero: un directorio base tipo
    # "D:/2026/borme_pdfs" no debe tomarse como la fecha
    parts = path.parts
    fecha_borme = f"{year}-01-01"
    for idx in range(len(parts) - 4, -1, -1):
        if parts[idx] == str(year) and parts[idx + 1].isdigit() and parts[idx + 2].isdigit():
            fecha_borme = f"{parts[idx]}-{parts[idx+1].zfill(2)}-{parts[idx+2].zfill(2)}"
            break

    # Un PDF ilegible/truncado propaga la excepción: _process_one lo cuenta como
    # error (y --resume lo reintenta) en vez de darlo por procesado sin filas
    with pdfplumber.open(pdf_path) as pdf:
        raw = "\n".join(p.extract_text() or "" for p in pdf.pages)

    text = _clean(raw)
    splits = _entry_starts(text)
    if not splits:
        return [], []

    empresas_rows = []
    cargos_rows = []
    provincia_actual = provincia_filename

    for i, match in enumerate(splits):
        entry_num = match.group(1)
        start = match.end()
        end = splits[i + 1].start() if i + 1 < len(splits) else len(text)

        block = text[start:end].replace('\n', ' ')
        block = re.sub(r'\s{2,}', ' ', block).strip()

        # Nombre empresa (approach B: first mixed-case word = body start)
        body_pos = len(block)

        # Special case: "Fe de erratas" (too short for main regex)
        fe = _FE_ERRATAS_RE.search(block)
        if fe:
            body_pos = fe.start() + 1

        # Acto pegado al nombre sin punto (tras "(R.M. ...)" o tras la última palabra)
        pegado = _ACTO_PEGADO_RE.search(block)
        if pegado and pegado.end() < body_pos:
            body_pos = pegado.end()

        for bm in _BODY_START_RE.finditer(block):
            if bm.start() + 1 >= body_pos:
                break
            rest = block[bm.end():bm.end() + 40]
            first_word = rest.split('.')[0].split(':')[0].split(' ')[0].strip()
            # "Sociedad unipersonal." es un acto, no parte de la forma jurídica
            if first_word in _LEGAL_FORMS and not _ACTO_KW_RE.match(rest):
                continue
            body_pos = bm.start() + 1
            break

        empresa = block[:body_pos].strip().rstrip('.')
        body = ". " + block[body_pos:].strip() if body_pos < len(block) else ""

        # Provincia
        gap_start = splits[i - 1].start() if i > 0 else 0
        for line in text[gap_start:match.start()].split('\n'):
            if line.strip() in PROVINCIAS:
                provincia_actual = line.strip()

        empresa_norm = _normalize_empresa(empresa)

        # Row empresa
        row = {
            "fecha_borme": fecha_borme,
            "num_borme": numero,
            "num_entrada": entry_num,
            "empresa": empresa,
            "empresa_norm": empresa_norm,
            "provincia": provincia_actual,
            "cod_provincia": cod_prov,
            "tipo_borme": tipo,
            "pdf_filename": fname,
        }

        # Actos
        actos = []
        if "Constitución." in body or "Constitución:" in body:
            actos.append("Constitución")
            m = COMIENZO_RE.search(body)
            if m:
                row["fecha_constitucion"] = m.group(1)
            m = OBJETO_RE.search(body)
            if m:
                row["objeto_social"] = m.group(1).strip()[:500]

        m = DOMICILIO_RE.search(body)
        if m:
            row["domicilio"] = m.group(1).strip()[:300]
        elif "Cambio de domicilio social." in body:
            actos.append("Cambio de domicilio")
            dm = re.search(
                r'Cambio de domicilio social[.:]\s*(.+?)'
                r'(?:[.]\s*Datos registrales|(?<=\))\.(?=\s|$)|$)', body)
            if dm:
                row["domicilio"] = dm.group(1).strip()[:300]

        # Capital social tras el acto: en ampliaciones "Capital:" es el importe
        # ampliado y el capital resultante es el último "Resultante Suscrito:"
        # (en reducciones solo aparece este)
        resultantes = RESULTANTE_RE.findall(body)
        m = CAPITAL_RE.search(body)
        capital_txt = resultantes[-1] if resultantes else (m.group(1) if m else None)
        if capital_txt:
            try:
                row["capital_euros"] = float(capital_txt.replace(".", "").replace(",", "."))
            except ValueError:
                pass

        for acto in ACTOS:
            if (acto + "." in body or acto + ":" in body) and acto != "Constitución" and acto not in actos:
                actos.append(acto)

        # Unipersonalidad escrita en "Otros conceptos" (Barcelona): UNIPERSONALIDAD_OTROS
        actos.extend(_actos_de_otros_conceptos(body, actos))

        row["actos"] = "|".join(actos)
        # Calificador de cada acto (Disolución=Voluntaria...): ver _actos_detalle
        row["actos_detalle"] = _actos_detalle(body, actos)

        # tomo, libro, folio, sección, hoja, inscripción y su fecha (los que traiga)
        row.update(_datos_registrales(body))

        empresas_rows.append(row)

        # Cargos (regex generico)
        for cm in CARGO_RE.finditer(body):
            raw_cargo = cm.group(1).strip()
            personas_raw = cm.group(2).strip()

            if raw_cargo in CARGO_EXCLUDE:
                continue
            if CARGO_EXCLUDE_RE.match(raw_cargo):
                continue

            words = [w for w in personas_raw.replace(';', ' ').replace('.', ' ').split()
                     if len(w) > 1]
            if len(words) < 2:
                continue

            cargo, tipo_acto = _extract_cargo_and_tipo(raw_cargo, body, cm.start())
            if not cargo or cargo in CARGO_EXCLUDE or CARGO_EXCLUDE_RE.match(cargo):
                continue

            personas = [p.strip() for p in personas_raw.split(";") if p.strip()]
            for persona in personas:
                cargos_rows.append({
                    "fecha_borme": fecha_borme,
                    "num_entrada": entry_num,
                    "empresa": empresa,
                    "empresa_norm": empresa_norm,
                    "provincia": provincia_actual,
                    "hoja_registral": row.get("hoja_registral", ""),
                    "tipo_acto": tipo_acto,
                    "cargo": cargo,
                    "persona": persona,
                    "pdf_filename": fname,
                })

    return empresas_rows, cargos_rows


# =====================================================================
# BATCH RUNNER
# =====================================================================
#
# Sesgo del superviviente (comun/historico.py). Los PDF del BORME no cambian,
# pero las tablas solo pueden salir de los PDF que hay en disco: un parse
# completo que las reescribiera perdería todo lo que salió de los que faltan
# (otra máquina sin el archivo completo, una carpeta borrada, una descarga
# parcial). Por eso:
# - Parse incremental: solo se parsean las versiones de PDF que no constan en el
#   registro de borme_parse_progress.json ("versiones": ruta relativa -> tamaño
#   y fecha de modificación; "filas": empresas y cargos que dio), es decir, las
#   nuevas o cambiadas. Solo cuenta como parseado lo que tiene filas en las
#   tablas: si se borran o se sustituyen por una copia anterior, lo que falta se
#   vuelve a parsear. --reprocesar vuelve a parsear todas las que hay en disco
#   con el código actual (p.ej. tras corregir el parser).
# - Las tablas se acumulan sobre la salida anterior con acumular(). Ámbito: los
#   PDF parseados en esta ejecución con alguna fila; un parse vacío o fallido no
#   retira nada. Las filas de los PDF que no se han vuelto a parsear (p.ej.
#   porque ya no están en disco) se quedan como estaban; las de un PDF que al
#   volver a parsearlo da otro resultado se conservan con _en_ultima_descarga=False.
# - Las versiones anteriores de un PDF (<día>/_historico/, borme_scraper.py
#   --comprobar) se parsean de la más antigua a la actual, cada una como una
#   descarga distinta: lo vigente es lo de la última.
# - Las tablas se escriben con guardar_registros (la anterior pasa a _historico/).
# - --semilla: filas publicadas (release v2026.02) de los actos que no salen del
#   parse, por CLAVE_SEMILLA (ver _sembrar).

EMPRESAS_PARQUET = "borme_empresas.parquet"
CARGOS_PARQUET = "borme_cargos.parquet"
PROGRESO = "borme_parse_progress.json"
PARTES = "borme_parse_parts"
BATCH_SIZE = 5000
# Anuncios repetidos dentro de un mismo parse que se descartan, con las claves de
# siempre (así una sola ejecución da la salida de antes más las columnas de control)
DEDUP_EMPRESAS = ["fecha_borme", "num_entrada", "empresa_norm"]
DEDUP_CARGOS = ["fecha_borme", "num_entrada", "cargo", "persona", "tipo_acto"]
# Clave estable de la semilla: el acto del BORME (número de anuncio dentro del PDF
# de cada boletín y provincia), en las dos tablas. No depende de cómo se extraen el
# nombre de la empresa ni los cargos, que cambian entre versiones del parser. En
# borme_empresas_pub.parquet (v2026.02) nunca es nula y es única salvo 663 anuncios
# que el parser parte en dos filas con el mismo número (p.ej. "CAJA DE AHORROS DE
# SALAMANCA Y SORIA," y "AGREDA" en BORME-A-2009-11-42.pdf; el código actual los
# parte igual): esas filas se añaden o se descartan juntas.
CLAVE_SEMILLA = ["pdf_filename", "num_entrada"]
# Columnas temporales: versión de PDF de la que sale cada fila de las partes y
# posición de cada fila en la semilla
COLUMNA_VERSION = "_version_pdf"
COLUMNA_POSICION = "_posicion_semilla"
# Sello de las copias de _historico/ (guardar_version; archivar() añade _N si dos
# coinciden): BORME-A-2024-3-28__20260928T101010Z.pdf
_SELLO_RE = re.compile(r"__\d{8}T\d{6}Z(?:_\d+)?$")


def _ahora() -> str:
    """Fecha de esta ejecución para acumular() (UTC, ISO 8601)."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _nombre_pdf(path: Path) -> str:
    """Nombre del PDF; el de una copia de _historico/, sin el sello."""
    if path.parent.name == HISTORICO:
        return _SELLO_RE.sub("", path.stem) + path.suffix
    return path.name


def find_borme_a_pdfs(base_dir: Path) -> List[Path]:
    """PDFs BORME-A actuales (sin las versiones anteriores de _historico/)."""
    return sorted(p for p in base_dir.rglob("BORME-A-*.pdf") if p.parent.name != HISTORICO)


def _versiones_pdf(base_dir: Path) -> Dict[Path, List[Path]]:
    """{PDF: sus versiones de la más antigua a la actual} con versiones(): las
    copias de <día>/_historico/ y la actual (si sigue en disco)."""
    destinos = set()
    for p in base_dir.rglob("BORME-A-*.pdf"):
        destinos.add(p.parent.parent / _nombre_pdf(p) if p.parent.name == HISTORICO else p)
    return {d: versiones(d) for d in sorted(destinos)}


def _relativa(path: Path, base_dir: Path) -> str:
    try:
        return path.relative_to(base_dir).as_posix()
    except ValueError:
        return path.as_posix()


def _firma(path: Path) -> list:
    """Tamaño y fecha de modificación de una versión: guardar_version solo
    reescribe un PDF si cambia y al pasarlo a _historico/ conserva su fecha."""
    st = path.stat()
    return [st.st_size, st.st_mtime_ns]


def _leer_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as e:
        log.warning(f"   {path} ilegible ({e}): se ignora (lo que registraba se vuelve a parsear)")
        return {}


def _escribir_json(path: Path, datos: dict):
    tmp = path.with_name(f".{path.name}.nuevo")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(datos, f)
    os.replace(tmp, path)


def _pdfs_en_salida(ruta: Path) -> set:
    """Nombres de PDF con alguna fila en una tabla de salida."""
    if not ruta.exists():
        return set()
    return set(pc.unique(pq.read_table(ruta, columns=["pdf_filename"]).column(0)).to_pylist())


def _registro_en_salida(registro: dict, filas: dict, base_dir: Path, tablas: List[Path]) -> dict:
    """Versiones del registro cuyas filas siguen en las tablas: su PDF tiene
    filas en cada tabla en la que dio alguna ("filas"; sin ese dato, en la de
    empresas). Si las tablas se han borrado o sustituido por una copia anterior,
    las demás se vuelven a parsear (y si su PDF ya no está en disco, se avisa:
    esas filas solo se pueden recuperar de una copia o con --semilla)."""
    if not registro:
        return registro
    presentes = [_pdfs_en_salida(t) for t in tablas]
    validas = {rel: firma for rel, firma in registro.items()
               if all(not n or _nombre_pdf(Path(rel)) in p for n, p in zip(filas.get(rel, [1, 0]), presentes))}
    if len(validas) < len(registro):
        faltan = [rel for rel in registro if rel not in validas]
        en_disco = sum((base_dir / rel).exists() for rel in faltan)
        log.warning(f"   {len(faltan):,} PDFs registrados como parseados no tienen filas en la salida: "
                    f"{en_disco:,} se vuelven a parsear y {len(faltan) - en_disco:,} ya no están en disco")
    return validas


def _pendientes(pdfs: Dict[Path, List[Path]], base_dir: Path, registro: dict,
                reprocesar: bool) -> Tuple[Dict[Path, List[Path]], dict]:
    """Versiones que hay que acumular en esta ejecución: {PDF: [versiones]} desde
    la primera que no consta en el registro hasta la actual (si falta una antigua,
    las posteriores se vuelven a acumular detrás de ella para que la vigente siga
    siendo la última; con reprocesar, todas), y {versión: (firma, PDF)} de las
    copias de _historico/ que ya se parsearon cuando eran la actual."""
    pendientes, movidas = {}, {}
    for destino, lista in pdfs.items():
        inicio = 0 if reprocesar else len(lista)
        if not reprocesar:
            for i, v in enumerate(lista):
                rel, firma = _relativa(v, base_dir), _firma(v)
                if registro.get(rel) == firma:
                    continue
                # guardar_version pasa la copia anterior a _historico/ sin cambiar su
                # fecha: si coincide con la registrada del PDF, ya se parseó como él
                if v.parent.name == HISTORICO and registro.get(_relativa(destino, base_dir)) == firma:
                    movidas[rel] = (firma, _relativa(destino, base_dir))
                    continue
                inicio = i
                break
        if inicio < len(lista):
            pendientes[destino] = lista[inicio:]
    return pendientes, movidas


def _process_one(pdf_path_str: str) -> Tuple[List[Dict], List[Dict], str, bool]:
    try:
        e_rows, c_rows = parse_single_pdf(pdf_path_str)
        return e_rows, c_rows, pdf_path_str, True
    except Exception as e:
        log.warning(f"   Error procesando {pdf_path_str}: {e}")
        return [], [], pdf_path_str, False


def _preparar(filas: pd.DataFrame, versiones_ronda: set, subset: List[str], nombre: str) -> pd.DataFrame:
    """Filas nuevas de las versiones de una ronda, con los tipos de siempre y sin
    los anuncios repetidos dentro de este parse (como hasta ahora)."""
    df = filas[filas[COLUMNA_VERSION].isin(versiones_ronda)].drop(columns=COLUMNA_VERSION)
    if len(df) == 0:
        return df.reset_index(drop=True)
    df = df.assign(fecha_borme=pd.to_datetime(df["fecha_borme"], errors="coerce"))
    if "capital_euros" in df.columns:
        df["capital_euros"] = pd.to_numeric(df["capital_euros"], errors="coerce")
    antes = len(df)
    df = df.drop_duplicates(subset=subset, keep="first").reset_index(drop=True)
    log.info(f"   {nombre}: {antes:,} -> {len(df):,} (dedup)")
    return df


def _con_meta(df: pd.DataFrame) -> pd.DataFrame:
    """Salida de una versión anterior del parser, sin columnas de control: sus
    filas son las del último parse (vigentes), de fecha desconocida."""
    if all(c in df.columns for c in COLUMNAS_META):
        return df
    df = df.copy()
    for c in ("_primera_descarga", "_ultima_descarga"):
        if c not in df.columns:
            df[c] = pd.Series([None] * len(df), index=df.index, dtype=object)
    if "_en_ultima_descarga" not in df.columns:
        df["_en_ultima_descarga"] = True
    return df


def _acumular_pdfs(anterior, nuevos: pd.DataFrame, fecha: str, pdfs: set):
    """acumular() con ámbito = los PDF `pdfs` (parseados en esta ronda con alguna
    fila). Solo se compara con las filas anteriores de esos PDF: las que el parse
    nuevo ya no da quedan con _en_ultima_descarga=False (también los cargos de un
    PDF que ahora da empresas pero ningún cargo) y las de los demás PDF no se
    tocan. Así una ejecución incremental no recorre las tablas enteras."""
    if anterior is None or len(anterior) == 0:
        return acumular(None, nuevos, fecha) if len(nuevos) else anterior
    anterior = _con_meta(anterior)
    dentro = anterior["pdf_filename"].isin(pdfs).to_numpy()
    acumuladas = acumular(anterior[dentro], nuevos, fecha, permitir_vacio=True)
    return pd.concat(_filas_fuera(anterior, dentro) + [acumuladas], ignore_index=True, sort=False)


# Más tramos que estos y _filas_fuera copia las filas (concat de muchos trozos es lento)
MAX_TRAMOS = 10_000


def _filas_fuera(anterior: pd.DataFrame, dentro: np.ndarray) -> list:
    """anterior[~dentro] en tramos de filas seguidas (iloc, sin copiarlas: con copy-on-write
    son vistas) para concat: la tabla de cargos con la semilla tiene 17,8 M de filas y
    copiarla entera para añadir las de unos PDF duplicaba su memoria. Sin ninguna fila
    fuera, el trozo vacío de siempre (pesa en los tipos de concat)."""
    fuera = np.flatnonzero(~dentro)
    if len(fuera) == 0:
        return [anterior.iloc[:0]]
    cortes = np.flatnonzero(np.diff(fuera) != 1) + 1
    if len(cortes) >= MAX_TRAMOS:
        return [anterior[~dentro]]
    inicios = np.concatenate([[fuera[0]], fuera[cortes]])
    finales = np.concatenate([fuera[cortes - 1], [fuera[-1]]]) + 1
    return [anterior.iloc[a:b] for a, b in zip(inicios, finales)]


def _tabla_semilla(ruta: Path) -> str:
    """'empresas' o 'cargos' según las columnas del parquet publicado."""
    columnas = set(pq.read_schema(ruta).names)
    faltan = [c for c in CLAVE_SEMILLA if c not in columnas]
    if faltan:
        raise ValueError(f"{ruta}: la semilla no tiene las columnas de la clave {faltan}")
    return "cargos" if {"cargo", "tipo_acto"} <= columnas else "empresas"


def _leer_filas(ruta: Path, posiciones: np.ndarray, columnas=None) -> pd.DataFrame:
    """Filas `posiciones` (ordenadas, sin repetir; al menos una) de un parquet, leído por
    grupos de filas (solo `columnas`, si se dan). Un grupo del que se quieren todas las
    filas no se copia (take) y la tabla de Arrow se libera columna a columna al pasarla a
    pandas (self_destruct): con la semilla de cargos se leen 17 M de filas."""
    archivo = pq.ParquetFile(ruta)
    partes, inicio = [], 0
    for i in range(archivo.metadata.num_row_groups):
        n = archivo.metadata.row_group(i).num_rows
        sel = posiciones[(posiciones >= inicio) & (posiciones < inicio + n)] - inicio
        if len(sel):
            grupo = archivo.read_row_group(i, columns=columnas)
            partes.append(grupo if len(sel) == n else grupo.take(pa.array(sel)))
            del grupo
        inicio += n
    tabla = pa.concat_tables(partes)
    del partes
    return tabla.to_pandas(self_destruct=True)


def _es_texto(serie: pd.Series) -> bool:
    """Si la columna solo tiene texto (o nulos)."""
    if isinstance(serie.dtype, pd.StringDtype):
        return True
    return serie.dtype == object and pd.api.types.infer_dtype(serie, skipna=True) in ("string", "empty")


def _es_texto_arrow(tipo) -> bool:
    """Si una columna del parquet es de texto (pd.read_parquet la da como texto o nulos)."""
    return pa.types.is_string(tipo) or pa.types.is_large_string(tipo)


class _SinComparacionDeTexto(Exception):
    """La clave no se puede comparar como texto con Arrow (_motivos_por_clave)."""


def _motivos_por_clave(base: pd.DataFrame, ruta: Path):
    """Motivo de cada fila de la semilla `ruta` como seleccionar_semilla() sin columnas de
    contenido y con toda la semilla en el ámbito: ANADIDA, salvo las filas con la clave
    completa (sin nulos) que está en `base` (PRESENTE_CLAVE). seleccionar_semilla pasa cada
    valor de la clave a str (un objeto de Python por valor: 17,1 M de claves en la semilla
    de cargos y, en un semanal, otros 17,8 M de la salida); con columnas de texto, str(v)
    es v y basta comparar los valores tal cual. Las claves de la semilla se leen y se
    buscan por grupos de filas. None si alguna columna de la clave no es de texto
    (entonces se usa sembrar)."""
    archivo = pq.ParquetFile(ruta)
    if not all(_es_texto(base[c]) and _es_texto_arrow(archivo.schema_arrow.field(c).type) for c in CLAVE_SEMILLA):
        return None
    try:
        return _motivos_por_clave_texto(base, archivo)
    except (_SinComparacionDeTexto, pa.ArrowException, UnicodeError):
        return None   # p.ej. texto que Arrow no admite (surrogates sueltos): sembrar()


def _motivos_por_clave_texto(base: pd.DataFrame, archivo) -> np.ndarray:
    # Código de la clave de cada fila de la base: la combinación de los valores de sus
    # columnas (el nulo es el 0 de cada una, que un valor de la semilla nunca tiene)
    codigo_base = np.zeros(len(base), dtype=np.int64)
    valores_base, combinaciones = [], 1
    for c in CLAVE_SEMILLA:
        codigos, unicos = pd.factorize(base[c])
        combinaciones *= len(unicos) + 1
        if combinaciones >= 2 ** 62:
            raise _SinComparacionDeTexto(c)
        codigo_base = codigo_base * (len(unicos) + 1) + (codigos + 1)
        valores_base.append(pa.array(np.asarray(unicos, dtype=object), type=pa.large_string()))
        del codigos, unicos
    presentes = np.unique(codigo_base)
    del codigo_base
    # La semilla, por grupos de filas: el código de la misma combinación si todos sus
    # valores están en la base (index_in de Arrow, sin un objeto de Python por valor)
    motivo = np.full(archivo.metadata.num_rows, ANADIDA, dtype=object)
    inicio = 0
    for i in range(archivo.metadata.num_row_groups):
        grupo = archivo.read_row_group(i, columns=CLAVE_SEMILLA)
        codigo = np.zeros(grupo.num_rows, dtype=np.int64)
        completa = np.ones(grupo.num_rows, dtype=bool)
        for c, valores in zip(CLAVE_SEMILLA, valores_base):
            indice = pc.index_in(pc.cast(grupo.column(c), pa.large_string()), value_set=valores)
            indice = indice.fill_null(-1).to_numpy().astype(np.int64)
            completa &= indice >= 0
            codigo = codigo * (len(valores) + 1) + (indice + 1)
        if len(presentes):
            posicion = np.minimum(np.searchsorted(presentes, codigo), len(presentes) - 1)
            motivo[inicio:inicio + grupo.num_rows][completa & (presentes[posicion] == codigo)] = PRESENTE_CLAVE
        inicio += grupo.num_rows
    return motivo


def _sembrar(salida, ruta: Path, origen: str = ORIGEN_SEMILLA):
    """Añade las filas de la semilla `ruta` (un parquet publicado de empresas o
    de cargos) cuyo acto (CLAVE_SEMILLA) no está en `salida` con
    comun.historico.sembrar: _origen=origen y _en_ultima_descarga=False. Nunca
    modifica ni duplica una fila de la salida, y sembrar dos veces no añade nada
    (la salida ya incluye lo sembrado antes).

    Ámbito: toda la semilla. En otras fuentes solo se siembra lo que se ha vuelto
    a descargar porque fuera de ello no se sabe si la administración lo sigue
    publicando; el BORME nunca se retira, así que un acto del release que no está
    es un PDF que falta en disco (o que el parser actual no lee igual), y es
    justo lo que hay que conservar.

    Primero se decide con la clave sola qué filas se añaden (_motivos_por_clave, lo
    mismo que sembrar() con contenido=[]; sembrar() si la clave no es de texto) y
    luego se leen del parquet solo esas filas: las tablas publicadas tienen 9,2M y
    17M filas. Las de cargos traen persona_hash en vez de persona
    (borme_anonymize.py lo conserva) y las de empresas no traen objeto_social."""
    columnas = pq.read_schema(ruta).names
    base = (salida[CLAVE_SEMILLA] if salida is not None and len(salida)
            else pd.DataFrame({c: pd.Series(dtype=object) for c in CLAVE_SEMILLA}))
    motivo = _motivos_por_clave(base, ruta)
    if motivo is None:
        claves = pd.read_parquet(ruta, columns=CLAVE_SEMILLA + [c for c in ("_origen",) if c in columnas])
        claves[COLUMNA_POSICION] = np.arange(len(claves))
        resultado, informe = sembrar(base, claves, CLAVE_SEMILLA, origen=origen, contenido=[])
        marcas = resultado.iloc[len(base):]
        posiciones = marcas[COLUMNA_POSICION].to_numpy(dtype="int64")
        origenes = marcas["_origen"].to_numpy()
        del claves, resultado, marcas
    else:
        # Lo mismo que sembrar() con contenido=[]: los ejemplos del informe se leen del
        # parquet y cada fila añadida lleva su _origen propio o `origen`
        informe = informe_semilla(motivo, origen,
                                  lambda filas: _leer_filas(ruta, np.asarray(filas), CLAVE_SEMILLA)[CLAVE_SEMILLA])
        posiciones = np.flatnonzero(motivo == ANADIDA)
        del motivo
        if "_origen" in columnas and len(posiciones):
            origenes = _leer_filas(ruta, posiciones, ["_origen"])["_origen"].astype(object).to_numpy(copy=True)
            origenes[pd.isna(origenes)] = origen
        else:
            origenes = np.full(len(posiciones), origen, dtype=object)
    del base
    if not len(posiciones):
        return salida, informe
    nuevas = _leer_filas(ruta, posiciones)
    if salida is not None and len(salida) and "_origen" not in salida.columns:
        salida = salida.assign(_origen=pd.Series([None] * len(salida), index=salida.index, dtype=object))
    if salida is not None and len(salida) and salida["_origen"].dtype == object:
        # Unida a una columna object, la columna sale object con cualquier tipo: así no se
        # pasa por texto de Arrow y no se crea un objeto de Python por fila (17 M en cargos)
        nuevas["_origen"] = pd.Series(origenes, index=nuevas.index, dtype=object)
    else:
        nuevas["_origen"] = origenes
    nuevas["_en_ultima_descarga"] = False
    if salida is None or len(salida) == 0:
        return nuevas, informe
    orden = list(salida.columns) + [c for c in nuevas.columns if c not in salida.columns]
    out = pd.concat([salida, nuevas], ignore_index=True, sort=False)
    del nuevas
    if list(out.columns) != orden:   # concat ya da este orden: reordenar copiaría columnas
        out = out[orden]
    out["_en_ultima_descarga"] = out["_en_ultima_descarga"].astype(bool)
    return out, informe


def run_batch(base_dir: Path, output_dir: Path, workers: int = 8,
              resume: bool = False, reprocesar: bool = False, semillas=()):
    base_dir, output_dir = Path(base_dir), Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    empresas_parquet = output_dir / EMPRESAS_PARQUET
    cargos_parquet = output_dir / CARGOS_PARQUET
    progress_file = output_dir / PROGRESO
    # Filas de cada batch, guardadas antes de su lote: así --resume no pierde lo
    # procesado en una ejecución interrumpida
    parts_dir = output_dir / PARTES

    log.info(f"Buscando BORME-A PDFs en {base_dir}...")
    pdfs = _versiones_pdf(base_dir)
    n_actuales = sum(d.exists() for d in pdfs)
    n_copias = sum(len(v) for v in pdfs.values()) - n_actuales
    log.info(f"   Encontrados: {n_actuales:,} PDFs"
             + (f" y {n_copias:,} versiones anteriores en {HISTORICO}/" if n_copias else ""))

    progreso = _leer_json(progress_file)
    registro = dict(progreso.get("versiones") or {})
    filas_registro = dict(progreso.get("filas") or {})
    validas = {} if reprocesar else _registro_en_salida(
        registro, filas_registro, base_dir, [empresas_parquet, cargos_parquet])
    pendientes, movidas = _pendientes(pdfs, base_dir, validas, reprocesar)
    # Versiones que se acumulan en esta ejecución: ruta relativa -> (ronda, ruta,
    # firma). La ronda es su posición entre las pendientes de su PDF: la ronda 0
    # se acumula antes que la 1 (versiones de _historico/), etc.
    plan = {_relativa(v, base_dir): (ronda, v, _firma(v))
            for lista in pendientes.values() for ronda, v in enumerate(lista)}

    # Versiones ya parseadas: las de los lotes de una ejecución interrumpida
    # (--resume) y luego las de esta
    parseadas = {}
    if parts_dir.exists():
        if resume:
            for lote in sorted(parts_dir.glob("lote_*.json")):
                for rel, info in (_leer_json(lote).get("versiones") or {}).items():
                    if rel in plan and info.get("firma") == plan[rel][2]:
                        parseadas[rel] = info
        else:
            shutil.rmtree(parts_dir)  # sin --resume: descartar parciales antiguos

    tareas = sorted((ronda, v) for rel, (ronda, v, _) in plan.items() if rel not in parseadas)
    log.info(f"   Pendientes: {len(tareas):,}"
             + (f" (y {len(parseadas):,} ya parseados antes de una interrupción)" if parseadas else ""))
    if not tareas and not parseadas and not semillas:
        log.info("Nada que procesar.")
        return

    parts_dir.mkdir(parents=True, exist_ok=True)
    t0 = datetime.now()
    fecha = _ahora()
    errores = []
    n_empresas = n_cargos = 0
    total = len(tareas)

    for batch_start in range(0, total, BATCH_SIZE):
        batch = tareas[batch_start:batch_start + BATCH_SIZE]
        resultados = {}

        with ProcessPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(_process_one, str(p)): p for _, p in batch}
            for processed, future in enumerate(as_completed(futures), batch_start + 1):
                e_rows, c_rows, _, ok = future.result()
                if ok:
                    resultados[futures[future]] = (e_rows, c_rows)
                else:
                    errores.append(_relativa(futures[future], base_dir))

                if processed % 500 == 0:
                    elapsed = (datetime.now() - t0).total_seconds()
                    rate = processed / elapsed if elapsed > 0 else 0
                    eta = (total - processed) / rate if rate > 0 else 0
                    log.info(
                        f"   {processed:,}/{total:,} "
                        f"({processed / total * 100:.1f}%) "
                        f"| {rate:.0f} PDFs/s "
                        f"| ETA: {eta / 60:.0f}min"
                    )

        # Filas del batch en el orden de los PDF (el de siempre con un worker) y,
        # después, su lote: un lote sin su JSON no cuenta como parseado. El tag no
        # puede coincidir con el de un lote que se está reutilizando (--resume)
        tag = f"{t0:%Y%m%d%H%M%S%f}_{batch_start:07d}"
        while any(parts_dir.glob(f"*_{tag}.*")):
            tag += "b"
        filas = {"empresas": ([], []), "cargos": ([], [])}
        lote = {}
        for _, p in batch:
            if p not in resultados:
                continue
            rel = _relativa(p, base_dir)
            for nombre, rows in zip(filas, resultados[p]):
                filas[nombre][0].extend(rows)
                filas[nombre][1].extend([rel] * len(rows))
            lote[rel] = {"firma": plan[rel][2], "pdf": _nombre_pdf(p), "empresas": len(resultados[p][0]),
                         "cargos": len(resultados[p][1]), "tag": tag}
        for nombre, (rows, vers) in filas.items():
            if rows:
                df = pd.DataFrame(rows)
                df[COLUMNA_VERSION] = vers
                df.to_parquet(parts_dir / f"{nombre}_{tag}.parquet", index=False, engine="pyarrow")
        _escribir_json(parts_dir / f"lote_{tag}.json", {"versiones": lote})
        parseadas.update(lote)
        n_empresas += len(filas["empresas"][0])
        n_cargos += len(filas["cargos"][0])
        log.info(f"   Batch guardado ({batch_start + len(batch):,} procesados "
                 f"| empresas: {n_empresas:,} | cargos: {n_cargos:,})")
    # Las filas del último batch ya están en sus partes: que no sigan en memoria durante la
    # consolidación (en la primera descarga, 1 M de filas en diccionarios de Python, que
    # también guardan los futures con su resultado)
    resultados = filas = futures = future = None

    # Por PDF, las versiones parseadas en orden hasta la primera que ha fallado:
    # las posteriores esperan a la siguiente ejecución (acumularlas antes dejaría
    # vigente una versión antigua)
    acumuladas = {}
    for lista in pendientes.values():
        for ronda, v in enumerate(lista):
            rel = _relativa(v, base_dir)
            if rel not in parseadas:
                break
            acumuladas[rel] = (ronda, parseadas[rel])

    log.info("Construyendo DataFrames...")
    orden = {rel: i for i, rel in enumerate(sorted(acumuladas, key=lambda r: (acumuladas[r][0], plan[r][1])))}

    def filas_partes(prefijo):
        """Filas de las partes de las versiones que se acumulan, en el orden de los PDF."""
        por_tag = {}
        for rel, (_, info) in acumuladas.items():
            por_tag.setdefault(info["tag"], set()).add(rel)
        frames = []
        for tag, rels in sorted(por_tag.items()):
            ruta = parts_dir / f"{prefijo}_{tag}.parquet"
            if ruta.exists():
                df = pd.read_parquet(ruta)
                df = df[df[COLUMNA_VERSION].isin(rels)]
                if len(df):
                    frames.append(df)
        if not frames:
            return pd.DataFrame({COLUMNA_VERSION: pd.Series(dtype=object)})
        df = pd.concat(frames, ignore_index=True)
        posicion = df[COLUMNA_VERSION].map(orden).to_numpy()
        return df.iloc[np.argsort(posicion, kind="stable")].reset_index(drop=True)

    # Las dos tablas no dependen una de otra: se acumula, se siembra y se escribe una entera
    # y después la otra, para no tenerlas en memoria a la vez (con la semilla del release
    # son 9,6 M y 17,8 M de filas, 7 GiB en pandas). Las semillas se
    # comprueban antes de tocar nada, como cuando se sembraba después de acumular las dos.
    rondas = sorted({r for r, _ in acumuladas.values()})
    semillas = [(Path(ruta), _tabla_semilla(Path(ruta))) for ruta in semillas]
    resumen = {}
    for nombre, ruta_tabla, subset, etiqueta in (("empresas", empresas_parquet, DEDUP_EMPRESAS, "Empresas"),
                                                 ("cargos", cargos_parquet, DEDUP_CARGOS, "Cargos")):
        df = leer_registros(ruta_tabla)
        cambio = False
        partes = filas_partes(nombre)
        for ronda in rondas:
            rels = {rel for rel, (r, _) in acumuladas.items() if r == ronda}
            # Ámbito: PDF de la ronda con alguna fila (un parse vacío no retira nada)
            ambito = {info["pdf"] for rel, (r, info) in acumuladas.items() if r == ronda and info["empresas"]}
            nuevos = _preparar(partes, rels, subset, etiqueta)
            if len(nuevos) or ambito:
                df = _acumular_pdfs(df, nuevos, fecha, ambito)
                cambio = True
            del nuevos
        del partes

        for ruta, tabla in semillas:
            if tabla != nombre:
                continue
            df, informe = _sembrar(df, ruta)
            cambio |= informe["anadidas"] > 0
            informe["ruta"] = f"{ruta} ({tabla})"
            imprimir_informe_semilla(informe)

        if cambio and df is not None and len(df) > 0:
            estado = guardar_registros(df, ruta_tabla)
            log.info(f"   {ruta_tabla} ({ruta_tabla.stat().st_size / 1e6:.1f} MB): {estado}")
        resumen[nombre] = _resumen_tabla(nombre, df)
        del df

    # Registro de lo acumulado, después de escribir las tablas: si se corta antes,
    # la siguiente ejecución lo vuelve a parsear y acumular (no se duplica nada)
    for rel, (firma, rel_pdf) in movidas.items():
        registro[rel] = firma
        if rel_pdf in filas_registro:
            filas_registro[rel] = filas_registro[rel_pdf]
    for rel, (_, info) in acumuladas.items():
        registro[rel] = info["firma"]
        filas_registro[rel] = [info["empresas"], info.get("cargos", 0)]
    _escribir_json(progress_file, {"done": sorted(registro), "errors": sorted(errores),
                                   "versiones": registro, "filas": filas_registro})
    # Las tablas ya contienen todas las filas: los parciales sobran
    shutil.rmtree(parts_dir, ignore_errors=True)

    # Resumen
    elapsed = (datetime.now() - t0).total_seconds()
    log.info(f"\n{'=' * 60}")
    log.info(f"COMPLETADO en {elapsed / 60:.1f} minutos")
    log.info(f"   PDFs procesados: {total:,}")
    log.info(f"   Errores: {len(errores):,}")
    for nombre in ("empresas", "cargos"):
        for linea in resumen[nombre][0]:
            log.info(linea)
    for nombre in ("empresas", "cargos"):
        lineas, error = resumen[nombre][1:]
        for linea in lineas:
            log.info(linea)
        if error is not None:
            raise error
    log.info(f"{'=' * 60}")


def _resumen_tabla(nombre: str, df):
    """Líneas del resumen final de una tabla, calculadas antes de liberarla (run_batch
    trata las tablas de una en una): (filas, detalle, error). Si una cifra del detalle
    falla, el error se lanza al llegar a ella en el resumen, como cuando se calculaba allí."""
    filas, detalle = [], []
    if df is None or len(df) == 0:
        return filas, detalle, None
    filas.append(f"   {nombre.capitalize()} (filas): {len(df):,}")
    if "_en_ultima_descarga" in df.columns:
        filas.append(f"      del último parse de su PDF: {int(df['_en_ultima_descarga'].sum()):,}")
    if "_origen" in df.columns:
        filas.append(f"      de la semilla: {int(df['_origen'].notna().sum()):,}")
    try:
        if nombre == "empresas":
            detalle.append(f"   Empresas unicas: {df['empresa_norm'].nunique():,}")
            detalle.append(f"   Provincias: {df['provincia'].nunique()}")
            detalle.append(f"   Rango fechas: {df['fecha_borme'].min()} -> {df['fecha_borme'].max()}")
            constituciones = int(df["actos"].str.contains("Constitución", na=False).sum())
            detalle.append(f"   Constituciones: {constituciones:,}")
            if "capital_euros" in df.columns:
                with_capital = df["capital_euros"].notna().sum()
                detalle.append(f"   Con capital: {with_capital:,}")
        else:
            detalle.append(f"   Cargos unicos (tipos): {df['cargo'].nunique()}")
            if "persona" in df.columns:
                detalle.append(f"   Personas unicas: {df['persona'].nunique():,}")
            for tipo, n in df['tipo_acto'].value_counts().items():
                detalle.append(f"      {tipo}: {n:,}")
    except Exception as e:
        return filas, detalle, e
    return filas, detalle, None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="BORME Batch Parser v2")
    parser.add_argument("--input", required=True, help="Carpeta raiz de borme_pdfs")
    parser.add_argument("--output", default=None, help="Carpeta de salida (default: input)")
    parser.add_argument("--workers", type=int, default=8, help="Procesos paralelos")
    parser.add_argument("--resume", action="store_true",
                        help="Aprovechar lo ya parseado por una ejecución interrumpida (borme_parse_parts/)")
    parser.add_argument("--reprocesar", action="store_true",
                        help=("Volver a parsear todos los PDF en disco con el código actual (p.ej. tras "
                              "corregir el parser). Lo que cambie queda como versión anterior "
                              "(_en_ultima_descarga=False); lo de los PDF que no están en disco se conserva. "
                              "Si se interrumpe, repetirlo con --reprocesar --resume"))
    parser.add_argument("--semilla", type=Path, action="append", default=[],
                        help=("Parquet publicado (borme_empresas_pub.parquet o borme_cargos_pub.parquet del "
                              "release v2026.02): añade los actos (pdf_filename, num_entrada) que no salen "
                              "del parse, con _origen. Se puede repetir"))
    args = parser.parse_args()

    base = Path(args.input)
    out = Path(args.output) if args.output else base
    run_batch(base, out, workers=args.workers, resume=args.resume,
              reprocesar=args.reprocesar, semillas=args.semilla)
