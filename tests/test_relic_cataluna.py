"""Tests offline de relic/relic_cataluna.py.

La API del portal de datos abiertos de la Generalitat (Socrata, conjunto
t3wj-j4pu, /resource/) se simula con un ``requests.get`` falso que sirve el
recuento y las páginas ($order/$limit/$offset) con los nombres de campo y los
tipos reales (fechas floating_timestamp, booleanos JSON, los nulos sin clave).
Las filas se escriben como las daba la exportación CSV que murió con un 410
(coma, UTF-8, las 17 columnas en catalán, fechas dd/mm/aaaa) y se traducen a la
API: el CSV que escribe el script tiene que ser idéntico. Los nombres y los
números registrales son inventados.
"""

import csv
import gzip
import importlib.util
import io
import json
from pathlib import Path

import pandas as pd
import pytest
import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "relic" / "relic_cataluna.py"


def _cargar():
    spec = importlib.util.spec_from_file_location("relic_cataluna", SCRIPT)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


M = _cargar()
CAB = list(M.COLUMNAS)
VACIO = [""] * 8


def fila(nombre, registro, prohib=False, ambito="", causa="", inicio="", fin="", clasif=""):
    if prohib:
        return [nombre, registro, "01/10/2026", "true", ambito, "15/09/2026", inicio, causa, fin, "false", *VACIO[:7]]
    return [nombre, registro, "01/10/2026", "false", "", "", "", "", "", "true" if clasif else "false",
            "false" if clasif else "", "Obres" if clasif else "", clasif, "1" if clasif else "", "3" if clasif else "",
            "01/01/2025" if clasif else "", "OB" if clasif else ""]


EMPRESA_A = fila("CONSTRUCCIONS EXEMPLE, SL", "NB0000001", True, "Tot el sector públic", "71.1.b", "01/10/2026",
                 "01/10/2028")
EMPRESA_B = fila("OBRES INVENTADES S A", "NB0000002", clasif="C")
COOP = fila("FAIZAN INVENTADA S COOP", "", True, "Ajuntament de X", "71.1.e", "02/02/2026", "02/02/2027")
PERSONA = fila("JOAN NOMINVENTAT COGNOMPRIMER", "NG0000003", True, "Tot el sector públic", "71.1.a", "03/03/2026",
               "03/03/2029")
PERSONA_2 = fila("Maria Inventada Segona", "NT0000004", clasif="C")
COMUNIDAD = fila("PERE INVENTAT I GERMANS CB", "NL0000005")


TIPOS = {c: t for c, t in M.CAMPOS.values()}


def api(f):
    """Una fila del CSV de la exportación como la sirve la API: fechas ISO con hora, booleanos JSON, nulos sin clave."""
    out = {}
    for campo, (col, tipo) in M.CAMPOS.items():
        v = f[CAB.index(col)]
        if v == "":
            continue
        if tipo == "fecha":
            d, m, a = v.split("/")
            v = f"{a}-{m}-{d}T00:00:00.000"
        elif tipo == "booleano":
            v = {"true": True, "false": False}[v]
        out[campo] = v
    return out


def filas_api(filas):
    return [api(f) for f in filas]


class Respuesta:
    def __init__(self, codigo=200, cuerpo=None):
        self.status_code = codigo
        self._cuerpo = cuerpo
        self.headers = {}

    def json(self):
        return self._cuerpo


@pytest.fixture
def portal(monkeypatch):
    estado = {"filas": filas_api([EMPRESA_A, EMPRESA_B, COOP, PERSONA, PERSONA_2, COMUNIDAD]), "codigo": 200,
              "recuento": None, "pedidas": [], "esperas": []}

    def get(url, params=None, headers=None, timeout=None, stream=False):
        estado["pedidas"].append(dict(params or {}))
        assert url == M.URL
        assert "User-Agent" in headers and "@" not in headers["User-Agent"]
        if estado["codigo"] != 200:
            return Respuesta(estado["codigo"])
        if params == {"$select": "count(*)"}:
            n = len(estado["filas"]) if estado["recuento"] is None else estado["recuento"]
            return Respuesta(200, [{"count": str(n)}])
        assert params["$order"] == ":id"
        o, n = params["$offset"], params["$limit"]
        return Respuesta(200, estado["filas"][o:o + n])
    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr("time.sleep", lambda s: estado["esperas"].append(s))
    monkeypatch.setattr(M, "PAGINA", 2)   # 6 filas: 3 páginas llenas y una vacía
    return estado


def peticiones_api(n_paginas):
    return [{"$select": "count(*)"}] + [{"$order": ":id", "$limit": 2, "$offset": 2 * i} for i in range(n_paginas)]


def todo_el_texto(salida):
    """Todo lo que el script deja en disco, descomprimido, como texto (para buscar nombres de personas)."""
    trozos = []
    for p in salida.rglob("*"):
        if not p.is_file():
            continue
        if p.suffix == ".parquet":
            trozos.append(pd.read_parquet(p).to_csv())
        elif p.name.endswith(".gz"):
            trozos.append(gzip.decompress(p.read_bytes()).decode("utf-8"))
        else:
            trozos.append(p.read_bytes().decode("utf-8", "replace"))
    return "\n".join(trozos)


@pytest.mark.parametrize("nombre, esperado", [
    ("CONSTRUCCIONS EXEMPLE, SL", True), ("OBRES INVENTADES S A", True), ("XYZ, S.L.U.", True),
    ("ALFA BETA S. L.", True), ("FAIZAN INVENTADA S COOP", True), ("Fundació Privada Inventada", True),
    ("ASSOCIACIÓ CULTURAL INVENTADA", True), ("THE INVENTED GROUP LLC", True), ("ARRELS INVENTATS SCCLP", True),
    ("MANCOMUNIDAD DE SERVICIOS INVENTADA", True), ("CLUB ESPORTIU INVENTAT", True),
    ("JOAN NOMINVENTAT COGNOMPRIMER", False), ("Maria Inventada Segona", False), ("PERE INVENTAT I GERMANS CB", False),
    ("PERE INVENTAT I GERMANS, C.B.", False), ("COMUNITAT DE BÉNS INVENTADA", False), ("ECOGLOBAL INVENTADA", False),
    ("", False)])
def test_es_persona_juridica(nombre, esperado):
    assert M.es_persona_juridica(nombre) is esperado


def test_descarga_sin_personas_fisicas(portal, tmp_path):
    assert M.main(["--salida", str(tmp_path)]) == 0
    assert portal["pedidas"] == peticiones_api(4)
    assert len(portal["esperas"]) == 4 and min(portal["esperas"]) >= 1   # robots.txt: Crawl-delay: 1
    raw = pd.read_csv(tmp_path / "raw" / "relic_pj.csv.gz", dtype=str, keep_default_na=False)
    assert list(raw.columns) == CAB
    assert set(raw["Nom empresa"]) == {"CONSTRUCCIONS EXEMPLE, SL", "OBRES INVENTADES S A", "FAIZAN INVENTADA S COOP"}
    texto = todo_el_texto(tmp_path)
    for persona in ("NOMINVENTAT", "Inventada Segona", "GERMANS", "NG0000003", "NT0000004", "NL0000005"):
        assert persona not in texto
    man = json.loads((tmp_path / "raw" / "_manifiesto.json").read_text())
    assert (man["filas_leidas"], man["filas_conservadas"], man["filas_quitadas_persona_fisica"]) == (6, 3, 3)
    assert (man["filas_api"], man["peticiones"]) == (6, 5)
    assert len(man["sha256"]) == 64 and man["url"] == M.URL
    assert not (tmp_path / ".descargas").exists()   # el original, que trae las personas, no se guarda
    pro = pd.read_parquet(tmp_path / "prohibiciones.parquet")
    assert sorted(pro["Nom empresa"]) == ["CONSTRUCCIONS EXEMPLE, SL", "FAIZAN INVENTADA S COOP"]
    assert pro["_en_ultima_descarga"].all()
    assert set(pro["Causa prohibició"]) == {"71.1.b", "71.1.e"}
    ins = pd.read_parquet(tmp_path / "inscripciones.parquet")
    assert len(ins) == 3 and ins["Nom empresa"].map(type).eq(str).all()


def test_mismo_formato_que_la_exportacion_csv(portal, tmp_path):
    """La capa cruda sale byte a byte como la escribía el script con el CSV de la exportación: si cambiara una fecha o
    un booleano, todas las filas parecerían versiones nuevas en el histórico."""
    assert M.main(["--salida", str(tmp_path)]) == 0
    with gzip.open(tmp_path / "raw" / "relic_pj.csv.gz", "rt", encoding="utf-8", newline="") as fh:
        texto = fh.read()
    esperado = io.StringIO()
    w = csv.writer(esperado, lineterminator="\n")
    w.writerow(CAB)
    w.writerows([EMPRESA_A, EMPRESA_B, COOP])   # en el orden de la API ($order=:id)
    assert texto == esperado.getvalue()
    assert "01/10/2026,true,Tot el sector públic,15/09/2026,01/10/2026,71.1.b,01/10/2028,false" in texto
    assert "OBRES INVENTADES S A,NB0000002,01/10/2026,false,,,,,,true,false,Obres,C,1,3,01/01/2025,OB\n" in texto


@pytest.mark.parametrize("campo, valor, motivo", [
    ("nom_empresa_nou", "X", "campos desconocidos de la API: nom_empresa_nou"),
    ("data_fi_pr", "01/10/2028", "fecha con formato desconocido en data_fi_pr"),
    ("prohibicio", "S", "booleano desconocido en prohibicio"),
    ("ambit_pr", {"url": "x"}, "valor compuesto en ambit_pr")])
def test_formato_desconocido_no_toca_nada(portal, tmp_path, campo, valor, motivo):
    assert M.main(["--salida", str(tmp_path)]) == 0
    antes = {p.name: p.read_bytes() for p in (tmp_path / "raw" / "relic_pj.csv.gz", tmp_path / "inscripciones.parquet")}
    portal["filas"][0] = {**portal["filas"][0], campo: valor}
    assert M.main(["--salida", str(tmp_path)]) == 1
    assert (tmp_path / "raw" / "relic_pj.csv.gz").read_bytes() == antes["relic_pj.csv.gz"]
    assert (tmp_path / "inscripciones.parquet").read_bytes() == antes["inscripciones.parquet"]
    assert motivo in (tmp_path / "raw" / "descarga_log.txt").read_text()
    assert not (tmp_path / ".descargas").exists()


def test_prohibicion_retirada_se_conserva(portal, tmp_path):
    assert M.main(["--salida", str(tmp_path)]) == 0
    # la semana siguiente la prohibición de la cooperativa ha caducado: el portal ya no la sirve
    portal["filas"] = filas_api([EMPRESA_A, EMPRESA_B, PERSONA])
    assert M.main(["--salida", str(tmp_path)]) == 0
    pro = pd.read_parquet(tmp_path / "prohibiciones.parquet")
    vigente = dict(zip(pro["Nom empresa"], pro["_en_ultima_descarga"]))
    assert vigente == {"CONSTRUCCIONS EXEMPLE, SL": True, "FAIZAN INVENTADA S COOP": False}
    assert len(list((tmp_path / "raw" / "_historico").glob("relic_pj.csv__*.gz"))) == 1
    # una tercera ejecución sin cambios no crea versiones nuevas de la capa cruda
    assert M.main(["--salida", str(tmp_path)]) == 0
    assert len(list((tmp_path / "raw" / "_historico").glob("relic_pj.csv__*.gz"))) == 1


def test_menos_filas_que_el_recuento_no_toca_nada(portal, tmp_path):
    assert M.main(["--salida", str(tmp_path)]) == 0
    antes = (tmp_path / "raw" / "relic_pj.csv.gz").read_bytes()
    portal["recuento"] = 7
    assert M.main(["--salida", str(tmp_path)]) == 1
    assert (tmp_path / "raw" / "relic_pj.csv.gz").read_bytes() == antes
    assert "la API anunció 7 filas y devolvió 6" in (tmp_path / "raw" / "descarga_log.txt").read_text()


def test_sin_personas_juridicas_no_toca_nada(portal, tmp_path):
    """Caso de cero resultados: una descarga que solo trae personas físicas (o vacía) no sustituye a la anterior."""
    assert M.main(["--salida", str(tmp_path)]) == 0
    antes = (tmp_path / "prohibiciones.parquet").read_bytes()
    for filas, motivo in ((filas_api([PERSONA, PERSONA_2]), "ninguna fila de persona jurídica"),
                          ([], "la API anuncia 0 filas")):
        portal["filas"] = filas
        assert M.main(["--salida", str(tmp_path)]) == 1
        assert (tmp_path / "prohibiciones.parquet").read_bytes() == antes
        assert motivo in (tmp_path / "raw" / "descarga_log.txt").read_text().rsplit("===", 1)[1]
        assert not (tmp_path / ".descargas").exists()


@pytest.mark.parametrize("codigo", [403, 404, 410, 503])
def test_error_del_portal(portal, tmp_path, codigo):
    """La API caída o retirada: error claro y nada escrito (un 5xx se reintenta antes, ver comun/red.py)."""
    portal["codigo"] = codigo
    assert M.main(["--salida", str(tmp_path)]) == 1
    log = (tmp_path / "raw" / "descarga_log.txt").read_text()
    assert f"ERROR: descarga: HTTP {codigo}" in log
    assert ("tras 5 intentos" in log) is (codigo == 503)
    assert not (tmp_path / "raw" / "relic_pj.csv.gz").exists()
    assert not (tmp_path / "inscripciones.parquet").exists()


def test_error_del_portal_no_toca_lo_anterior(portal, tmp_path):
    assert M.main(["--salida", str(tmp_path)]) == 0
    antes = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file() and p.name != "descarga_log.txt"}
    portal["codigo"] = 410
    assert M.main(["--salida", str(tmp_path)]) == 1
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file() and p.name != "descarga_log.txt"} == antes


def test_solo_parquet_rehace_igual(portal, tmp_path):
    assert M.main(["--salida", str(tmp_path)]) == 0
    a = pd.read_parquet(tmp_path / "inscripciones.parquet")
    assert M.main(["--salida", str(tmp_path), "--solo-parquet"]) == 0
    assert portal["pedidas"] == peticiones_api(4)
    b = pd.read_parquet(tmp_path / "inscripciones.parquet")
    pd.testing.assert_frame_equal(a, b)
