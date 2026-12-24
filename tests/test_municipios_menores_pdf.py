"""scripts/municipios_menores_pdf.py: contratos menores que algunos ayuntamientos publicaron solo en PDF.

Las fichas de Alicante y las tablas de Las Gabias se prueban con el texto y las tablas que da pdfplumber (copiados
de los PDF reales del 2026-12-20, con nombres y NIF inventados) y con PDF de prueba escritos aquí (texto y
cuadrícula, Helvetica), que pdfplumber lee como los del portal; las páginas del portal, con HTML que repite su
estructura. La descarga, con un portal falso: primera ejecución, segunda sin cambios y un PDF que el portal deja
de enlazar (sus filas se conservan).
"""

import importlib.util
import json
import time
from pathlib import Path

import pandas as pd
import pytest
import requests

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "municipios_menores_pdf.py"


def _cargar():
    spec = importlib.util.spec_from_file_location("municipios_menores_pdf", SCRIPT)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


M = _cargar()


# ---------------------------------------------------------------------------- PDF de prueba

def _esc(t):
    return str(t).replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _pdf(paginas_ops, ancho=600, alto=842):
    """PDF con una página por lista de operaciones de contenido (Helvetica como F1, WinAnsi)."""
    n = len(paginas_ops)
    objetos = [b"<< /Type /Catalog /Pages 2 0 R >>",
               ("<< /Type /Pages /Kids [" + " ".join(f"{4 + 2 * i} 0 R" for i in range(n)) + f"] /Count {n} >>").encode(),
               b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>"]
    for i, ops in enumerate(paginas_ops):
        contenido = "\n".join(ops).encode("cp1252")
        objetos.append((f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {ancho} {alto}] /Resources << /Font << /F1 3 0 R >> >> "
                        f"/Contents {5 + 2 * i} 0 R >>").encode())
        objetos.append(b"<< /Length %d >>\nstream\n" % len(contenido) + contenido + b"\nendstream")
    salida, offsets = b"%PDF-1.4\n", []
    for i, o in enumerate(objetos, 1):
        offsets.append(len(salida))
        salida += f"{i} 0 obj\n".encode() + o + b"\nendobj\n"
    xref = len(salida)
    salida += f"xref\n0 {len(objetos) + 1}\n0000000000 65535 f \n".encode()
    salida += b"".join(f"{o:010d} 00000 n \n".encode() for o in offsets)
    salida += f"trailer\n<< /Size {len(objetos) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return salida


def pdf_lineas(paginas):
    """Una página por lista de renglones, de arriba abajo, en Helvetica 8."""
    ops_paginas = []
    for lineas in paginas:
        ops, y = [], 800
        for linea in lineas:
            ops.append(f"BT /F1 8 Tf 30 {y} Td ({_esc(linea)}) Tj ET")
            y -= 14
        ops_paginas.append(ops)
    return _pdf(ops_paginas)


def pdf_tabla(paginas, ancho=62, alto=26):
    """Una página por lista de filas; cada fila, celdas con cuadrícula; una celda con '\\n' va en dos renglones."""
    ops_paginas = []
    for filas in paginas:
        ops, y = [], 800
        for fila in filas:
            x = 10
            for celda in fila:
                ops.append(f"{x} {y - alto} {ancho} {alto} re S")
                for k, renglon in enumerate(str(celda or "").split("\n")):
                    if renglon:
                        ops.append(f"BT /F1 6 Tf {x + 2} {y - 9 - 8 * k} Td ({_esc(renglon)}) Tj ET")
                x += ancho
            y -= alto
        ops_paginas.append(ops)
    return _pdf(ops_paginas)


# ---------------------------------------------------------------------------- Alicante

CAB_ALICANTE = ["Excmo. Ayuntamiento Fecha:12/04/2016", "CONTRATOS MENORES", "de Alicante Página: {p} de 2",
                "Entre el 01/01/2016 y el 31/03/2016"]
FICHA_1 = ["Nº Registro: 77/2016 Fecha adjudicación:11/01/2016",
           "Órgano gestor: CULTURA Nº Expediente: 22/2016",
           "Objeto del contrato:",
           "CURSO DE MANUALIDADES DENTRO DEL PROGRAMA ALICANTE CULTURA",
           "2016",
           "Tipo de contrato:Servicios",
           "Nombre o denominación social del adjudicatario:TALLERES INVENTADOS S.L",
           "C.I.F. / N.I.F. : B00000001 Nacionalidad: ESPAÑA",
           "Importe adjudicación con I.V.A.:481,12",
           "EXENTO I.V.A.",
           "Plazo de ejecución, duración o entrega1:1 días MIERCOLES"]
FICHA_2_A = ["Nº Registro: 70/2016 Fecha adjudicación:11/01/2016",
             "Órgano gestor: OFICINA TÉCNICA DE INFORMES, VALORACIONES, PROYECTOS Y PATRIMONNº IExpediente: 3/2017",
             "Objeto del contrato:",
             "CURSOS VARIOS DE COCINA,"]
FICHA_2_B = ["EN TODAS LAS AULAS DE CULTURA",
             "Tipo de contrato:Obras",
             "Nombre o denominación social del adjudicatario:",
             "C.I.F. / N.I.F. : Nacionalidad:",
             "Importe adjudicación con I.V.A.:"]


def paginas_alicante():
    c1 = [x.format(p=1) for x in CAB_ALICANTE]
    c2 = [x.format(p=2) for x in CAB_ALICANTE]
    return [(1, "\n".join(c1 + FICHA_1 + FICHA_2_A)), (2, "\n".join(c2 + FICHA_2_B))]


def test_alicante_fichas_con_cabeceras_y_una_que_sigue_en_la_pagina_siguiente():
    df, avisos = M.leer_pdf_alicante(Path("x.pdf"), paginas=paginas_alicante())
    assert len(df) == 2
    f1, f2 = df.iloc[0], df.iloc[1]
    assert f1["Nº Registro"] == "77/2016" and f1["Fecha adjudicación"] == "11/01/2016"
    assert f1["Órgano gestor"] == "CULTURA" and f1["Nº Expediente"] == "22/2016"
    assert f1["Objeto del contrato"] == "CURSO DE MANUALIDADES DENTRO DEL PROGRAMA ALICANTE CULTURA\n2016"
    assert f1["Tipo de contrato"] == "Servicios"
    assert f1["Nombre o denominación social del adjudicatario"] == "TALLERES INVENTADOS S.L"
    assert f1["C.I.F. / N.I.F."] == "B00000001" and f1["Nacionalidad"] == "ESPAÑA"
    assert f1["Importe adjudicación con I.V.A."] == "481,12" and f1["Nota del importe"] == "EXENTO I.V.A."
    assert f1["Plazo de ejecución, duración o entrega"] == "1:1 días MIERCOLES"
    assert f1["_pagina"] == "1" and f1["_orden"] == "1" and f1["_titulo_tabla"] == "Entre el 01/01/2016 y el 31/03/2016"
    assert f1["_texto"] == "\n".join(FICHA_1)
    # la segunda empieza en la página 1 y sigue en la 2: las cabeceras de la 2 no entran en el objeto
    assert f2["_pagina"] == "1" and f2["Objeto del contrato"] == "CURSOS VARIOS DE COCINA,\nEN TODAS LAS AULAS DE CULTURA"
    assert f2["Tipo de contrato"] == "Obras"
    # órgano montado en la etiqueta: se separa por «Nº ...Expediente:» y se avisa; el renglón entero queda en _texto
    assert f2["Órgano gestor"] == "OFICINA TÉCNICA DE INFORMES, VALORACIONES, PROYECTOS Y PATRIMON"
    assert f2["Nº Expediente"] == "3/2017" and f2["_etiqueta_mezclada"] == "sí"
    assert "PATRIMONNº IExpediente" in f2["_texto"] and "Excmo" not in f2["_texto"]
    # vacíos tal como se publican
    assert f2["Nombre o denominación social del adjudicatario"] == "" and f2["C.I.F. / N.I.F."] == ""
    assert f2["Importe adjudicación con I.V.A."] == ""
    assert any("montado en la etiqueta" in a for a in avisos)


def test_alicante_renglon_sin_etiqueta_no_se_pierde():
    texto = "\n".join(FICHA_2_A[:2] + ["Tipo de contrato:Servicios", "UN RENGLON SUELTO", "Importe adjudicación con I.V.A.:1,00"])
    df, avisos = M.leer_pdf_alicante(Path("x.pdf"), paginas=[(1, texto)])
    assert df.iloc[0]["_sin_etiqueta"] == "UN RENGLON SUELTO" and "UN RENGLON SUELTO" in df.iloc[0]["_texto"]
    assert any("sin etiqueta" in a for a in avisos)


def test_alicante_adenda_es_el_titulo_de_la_tabla():
    texto = "\n".join(["Adenda a los contratos menores entre 01/10/2016 y 31/12/2016"] + FICHA_1)
    df, _ = M.leer_pdf_alicante(Path("x.pdf"), paginas=[(1, texto)])
    assert df.iloc[0]["_titulo_tabla"] == "Adenda a los contratos menores entre 01/10/2016 y 31/12/2016"


def test_alicante_sin_fichas_es_un_error():
    with pytest.raises(ValueError):
        M.leer_pdf_alicante(Path("x.pdf"), paginas=[(1, "\n".join(CAB_ALICANTE))])


def test_alicante_lee_un_pdf_de_verdad(tmp_path):
    ruta = tmp_path / "a.pdf"
    p1 = [x.format(p=1) for x in CAB_ALICANTE] + FICHA_1 + FICHA_2_A
    p2 = [x.format(p=2) for x in CAB_ALICANTE] + FICHA_2_B
    ruta.write_bytes(pdf_lineas([p1, p2]))
    assert M.validar_pdf(ruta) is None
    df, _ = M.leer_pdf_alicante(ruta)
    assert len(df) == 2 and list(df["_pagina"]) == ["1", "1"]
    assert df.iloc[0]["C.I.F. / N.I.F."] == "B00000001" and df.iloc[1]["Tipo de contrato"] == "Obras"
    assert df.iloc[1]["Objeto del contrato"] == "CURSOS VARIOS DE COCINA,\nEN TODAS LAS AULAS DE CULTURA"


# ---------------------------------------------------------------------------- Las Gabias

CAB_G1 = ["Adjudicatario", "CIF", "Objeto", "Expedient\ne", "Duració\nn", "Importe", "", "", "Fecha de\nadjudicación"]
CAB_G2 = ["", "", "", "", "", "Base\nimponible", "IVA", "Importe total\ncon IVA", ""]
FIRMA = [["La autenticidad de este documento", "FIRMANTE - FECHA", "DOCUMENTO: 1"]]


def tablas_gabias():
    datos1 = [["Empresa Inventada SL", "B-00000002", "Suministro de\nmaterial", "2022/22\n22000028", "1 mes", "1.200€", "252€",
               "1.452€", "25/02/2022"],
              ["", "", "", "", "", "Contenido de\nservicios:\n764,01", "160,44€", "", ""]]
    datos2 = [["Persona Inventada", "-", "Redacción de proyecto", "2022/22\n22000035", "30 días", "2.300€", "504€", "2.783€",
               "01/03/2022"]]
    return [(1, [[CAB_G1, CAB_G2] + datos1, FIRMA]), (2, [datos2, FIRMA])]


def test_las_gabias_cabecera_de_dos_filas_continuacion_y_firma():
    df, avisos = M.leer_pdf_las_gabias(Path("g.pdf"), tablas=tablas_gabias())
    assert list(df.columns[:9]) == ["Adjudicatario", "CIF", "Objeto", "Expediente", "Duración", "Importe - Base imponible",
                                    "Importe - IVA", "Importe - Importe total con IVA", "Fecha de adjudicación"]
    assert len(df) == 3 and not avisos
    assert df.iloc[0]["Objeto"] == "Suministro de\nmaterial" and df.iloc[0]["Fecha de adjudicación"] == "25/02/2022"
    assert df.iloc[1]["_continua_fila_anterior"] == "sí" and df.iloc[1]["Importe - Base imponible"].endswith("764,01")
    assert pd.isna(df.iloc[0].get("_continua_fila_anterior")) and pd.isna(df.iloc[2].get("_continua_fila_anterior"))
    # la página 2 no repite la cabecera: vale la última
    assert df.iloc[2]["CIF"] == "-" and df.iloc[2]["_pagina"] == "2" and df.iloc[2]["_orden"] == "3"


def test_las_gabias_fichas_de_2020():
    ficha = [["TIPOLOGÍA DEL\nCONTRATO", "Obras."], ["OBJETO", "Recuperación de pavimentos de\nla plaza"], ["DURACIÓN", "1 mes."],
             ["IMPORTE DE ADJUDICACIÓN", "Total IVA incluido: 17.784,03 euros"], ["NÚMERO DE LICITADORES\nPARTICIPANTES", "2"],
             ["IDENTIDAD DEL ADJUDICATARIO", "OBRAS INVENTADAS S.L.\nCIF: B00000004"]]
    texto = "AYUNTAMIENTO DE LAS GABIAS\nEXPEDIENTE: 2020 22 20000179\nCONTRATO DE RECUPERACIÓN"
    df, _ = M.leer_pdf_las_gabias(Path("g.pdf"), tablas=[(1, [ficha, FIRMA], texto), (2, [ficha, FIRMA], "")])
    assert len(df) == 2
    f = df.iloc[0]
    assert f["TIPOLOGÍA DEL CONTRATO"] == "Obras." and f["NÚMERO DE LICITADORES PARTICIPANTES"] == "2"
    assert f["IDENTIDAD DEL ADJUDICATARIO"] == "OBRAS INVENTADAS S.L.\nCIF: B00000004"
    # OBJETO, DURACIÓN y EXPEDIENTE, a las columnas de la tabla de 2021-2023 (DuckDB no distingue mayúsculas)
    assert f["Objeto"] == "Recuperación de pavimentos de\nla plaza" and f["Duración"] == "1 mes."
    assert not {"OBJETO", "DURACIÓN", "EXPEDIENTE"} & set(df.columns)
    assert f["Expediente"] == "2020 22 20000179" and f["_pagina"] == "1" and f["_orden"] == "1"
    assert pd.isna(df.iloc[1]["Expediente"])


def test_las_gabias_tabla_de_otro_ancho_se_avisa():
    tablas = tablas_gabias() + [(3, [[["a", "b", "c", "d"]]])]
    _, avisos = M.leer_pdf_las_gabias(Path("g.pdf"), tablas=tablas)
    assert avisos == ["g.pdf: tablas de otro ancho que no se leen: 1 de 4 columnas"]


def test_las_gabias_sin_cabecera_ni_filas_es_un_error():
    with pytest.raises(ValueError):
        M.leer_pdf_las_gabias(Path("g.pdf"), tablas=[(1, [FIRMA])])


def test_las_gabias_lee_un_pdf_de_verdad(tmp_path):
    ruta = tmp_path / "g.pdf"
    t = tablas_gabias()
    ruta.write_bytes(pdf_tabla([t[0][1][0], t[1][1][0]]))
    df, _ = M.leer_pdf_las_gabias(ruta)
    assert len(df) == 3 and df.iloc[0]["Adjudicatario"] == "Empresa Inventada SL"
    assert df.iloc[0]["Expediente"] == "2022/22\n22000028" and df.iloc[2]["Fecha de adjudicación"] == "01/03/2022"
    assert df.iloc[1]["_continua_fila_anterior"] == "sí"


def test_validar_pdf(tmp_path):
    html = tmp_path / "e.pdf"
    html.write_bytes(b"<html><body>Error</body></html>")
    assert "HTML" in M.validar_pdf(html)
    roto = tmp_path / "r.pdf"
    roto.write_bytes(b"%PDF-1.4\nbasura")
    assert M.validar_pdf(roto)


# ---------------------------------------------------------------------------- portales

BASE_A = "https://www.alicante.es"
INDICE_A = f"""<html><body>
<a href="{BASE_A}/es/documentos/contratos-menores-2015">Contratos menores formalizados en 2015</a>
<a href="{BASE_A}/es/contenidos/contratos-menores-del-ayuntamiento-2016-trimestres">2016</a>
<a href="{BASE_A}/es/contenidos/contratos-menores-del-ayuntamiento-2018-trimestres">2018</a>
<a href="/es/gobierno-abierto/transparencia/conceptos/b-contratos-menores-formalizados">aquí</a>
</body></html>"""
ANIO_2016 = f"""<html><body>
<a href="{BASE_A}/es/documentos/adenda-contrato-menores-comercio-ultimo-trimestre-2016">Contratos menores formalizados en 2016 (4º Trim). Adenda Comercio</a>
<a href="{BASE_A}/es/documentos/contratos-menores-2016-primer-trimestre">Contratos menores formalizados en 2016 (1º Trim)</a>
<a href="/es/documentos/contratos-formalizados-sin-contrato-menor-2024">Contratos formalizados sin contrato menor en 2024</a>
<a href="/es/contenidos/contratos-menores-del-ayuntamiento-2017-trimestres">Contratos Menores del Ayuntamiento 2017</a>
</body></html>"""


def _doc(nombre):
    return (f'<html><body><a href="{BASE_A}/sites/default/files/css/x.css">css</a>'
            f'<a href="{BASE_A}/sites/default/files/documentos/documentos/{nombre}/{nombre}.pdf">Descargar</a></body></html>')


PAGINAS_A = {
    M.URL_ALICANTE: INDICE_A,
    f"{BASE_A}/es/contenidos/contratos-menores-del-ayuntamiento-2016-trimestres": ANIO_2016,
    f"{BASE_A}/es/documentos/contratos-menores-2015": _doc("contratos-menores-2015"),
    f"{BASE_A}/es/documentos/adenda-contrato-menores-comercio-ultimo-trimestre-2016": _doc("adenda-2016-t4"),
    f"{BASE_A}/es/documentos/contratos-menores-2016-primer-trimestre": _doc("contratos-menores-2016-trimestre1"),
}


def test_descubrir_alicante():
    pedidas = []

    def pedir(url):
        pedidas.append(url)
        return PAGINAS_A[url]

    recursos, otros = M.descubrir_alicante(pedir, 2015, 2017)
    assert otros == []
    assert [(r.anio, r.trimestre, Path(r.url).name) for r in recursos] == [
        ("2015", None, "contratos-menores-2015.pdf"), ("2016", "4", "adenda-2016-t4.pdf"),
        ("2016", "1", "contratos-menores-2016-trimestre1.pdf")]
    assert recursos[1].titulo == "Contratos menores formalizados en 2016 (4º Trim). Adenda Comercio"
    assert recursos[1].pagina.endswith("adenda-contrato-menores-comercio-ultimo-trimestre-2016")
    assert not any("2018" in u for u in pedidas)      # fuera del periodo: no se pide


def test_descubrir_alicante_documento_sin_pdf_es_un_error():
    paginas = dict(PAGINAS_A)
    paginas[f"{BASE_A}/es/documentos/contratos-menores-2015"] = "<html><body>sin enlaces</body></html>"
    with pytest.raises(M.ErrorPortal):
        M.descubrir_alicante(paginas.__getitem__, 2015, 2015)


GABIAS_HTML = """<html><body><h2>Contratos Menores</h2>
<h3>AÑO 2024</h3>
<a href="https://www.lasgabias.es/portal-transparencia/wp-content/uploads/sites/8/2024/10/3o-TRIMESTRE.xlsx">Listado del 3º trimestre de 2024 (.xlsx)</a>
<h3>AÑO 2022</h3>
<a href="https://www.lasgabias.es/portal-transparencia/wp-content/uploads/sites/8/2023/03/1TRIMESTRE.pdf">1º Trimestre 2022</a>
<a href="https://www.lasgabias.es/portal-transparencia/wp-content/uploads/sites/8/2023/04/4TRIMESTRE1.pdf">4º Trimestre 2022</a>
<a href="https://www.lasgabias.es/otra-pagina/">otra</a>
<h3>AÑO 2021</h3>
<a href="https://www.lasgabias.es/portal-transparencia/wp-content/uploads/sites/8/2023/03/1TRIMESTRE.pdf">1º Trimestre 2021</a>
</body></html>"""


def test_descubrir_las_gabias_y_rutas():
    recursos, otros = M.descubrir_las_gabias(lambda url: GABIAS_HTML, 2021, 2024)
    assert [(r.anio, r.trimestre, r.formato) for r in recursos] == [("2022", "1", "pdf"), ("2022", "4", "pdf"), ("2021", "1", "pdf")]
    assert [(r.anio, r.trimestre, r.formato) for r in otros] == [("2024", "3", "xlsx")]
    M.asignar_rutas("las_gabias", recursos)
    # la misma URL en dos años (el portal enlaza el mismo PDF) comparte ruta; nombres con la carpeta de subida delante
    assert [r.rel for r in recursos] == ["las_gabias/2023_03_1TRIMESTRE.pdf", "las_gabias/2023_04_4TRIMESTRE1.pdf",
                                        "las_gabias/2023_03_1TRIMESTRE.pdf"]
    recursos, _ = M.descubrir_las_gabias(lambda url: GABIAS_HTML, 2022, 2022)
    assert len(recursos) == 2


def test_rutas_distintas_url_mismo_nombre_llevan_contador():
    r1 = M.Recurso("https://x/a/listado.pdf", "2016", "1", "t", "p")
    r2 = M.Recurso("https://x/b/listado.pdf", "2016", "2", "t", "p")
    M.asignar_rutas("ayto_alicante", [r1, r2])
    assert (r1.rel, r2.rel) == ("ayto_alicante/listado.pdf", "ayto_alicante/listado_2.pdf")


# ---------------------------------------------------------------------------- descarga de punta a punta

class Respuesta:
    def __init__(self, cuerpo, codigo=200):
        self.content = cuerpo if isinstance(cuerpo, bytes) else cuerpo.encode("utf-8")
        self.status_code = codigo
        self.headers = {}

    @property
    def text(self):
        return self.content.decode("utf-8")

    def iter_content(self, chunk_size=8192):
        yield self.content

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def portal(monkeypatch):
    urls = dict(PAGINAS_A)
    pdf_a = pdf_lineas([[x.format(p=1) for x in CAB_ALICANTE] + FICHA_1 + FICHA_2_A,
                        [x.format(p=2) for x in CAB_ALICANTE] + FICHA_2_B])
    for nombre in ("contratos-menores-2015", "adenda-2016-t4", "contratos-menores-2016-trimestre1"):
        urls[f"{BASE_A}/sites/default/files/documentos/documentos/{nombre}/{nombre}.pdf"] = pdf_a
    pedidas = []

    def get(url, params=None, headers=None, timeout=None, stream=False):
        pedidas.append(url)
        if url not in urls:
            return Respuesta(b"<html>404</html>", 404)
        return Respuesta(urls[url])

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    return urls, pedidas


def test_punta_a_punta_alicante(tmp_path, portal):
    urls, pedidas = portal
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante"]) == 0
    df = pd.read_parquet(tmp_path / "ayto_alicante_menores_pdf.parquet")
    assert len(df) == 6 and set(df["_anio"]) == {"2015", "2016"} and df["_en_ultima_descarga"].all()
    assert set(df["_codigo_ine"]) == {"03014"} and set(df["_municipio"]) == {"Ayuntamiento de Alicante"}
    assert list(df.columns[-3:]) == ["_primera_descarga", "_ultima_descarga", "_en_ultima_descarga"]
    manifiesto = json.loads((tmp_path / "raw" / "_manifiesto.json").read_text(encoding="utf-8"))
    assert sorted(manifiesto) == ["ayto_alicante/adenda-2016-t4.pdf", "ayto_alicante/contratos-menores-2015.pdf",
                                  "ayto_alicante/contratos-menores-2016-trimestre1.pdf"]
    inventario = json.loads((tmp_path / "raw" / "ayto_alicante" / "_inventario.json").read_text(encoding="utf-8"))
    assert len(inventario) == 3 and all(e["leido"] for e in inventario)
    # segunda ejecución: años cerrados ya bajados, no se piden los PDF
    pedidas.clear()
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante"]) == 0
    assert not any(u.endswith(".pdf") for u in pedidas)
    assert len(pd.read_parquet(tmp_path / "ayto_alicante_menores_pdf.parquet")) == 6
    # el portal deja de enlazar la adenda: queda retirada y sus filas se conservan
    urls[f"{BASE_A}/es/contenidos/contratos-menores-del-ayuntamiento-2016-trimestres"] = ANIO_2016.replace(
        "adenda-contrato-menores-comercio-ultimo-trimestre-2016", "no-existe")
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante"]) == 1   # el documento ya no tiene PDF
    urls[f"{BASE_A}/es/contenidos/contratos-menores-del-ayuntamiento-2016-trimestres"] = "\n".join(
        x for x in ANIO_2016.split("\n") if "adenda" not in x)
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante"]) == 0
    manifiesto = json.loads((tmp_path / "raw" / "_manifiesto.json").read_text(encoding="utf-8"))
    assert manifiesto["ayto_alicante/adenda-2016-t4.pdf"]["publicado"] is False
    df = pd.read_parquet(tmp_path / "ayto_alicante_menores_pdf.parquet")
    assert len(df) == 6
    retiradas = df[~df["_en_ultima_descarga"]]
    assert set(retiradas["_archivo_origen"]) == {"ayto_alicante/adenda-2016-t4.pdf"} and len(retiradas) == 2


def test_portal_caido_no_retira_nada(tmp_path, portal, monkeypatch):
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante"]) == 0
    urls, _ = portal
    del urls[M.URL_ALICANTE]
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante"]) == 1
    manifiesto = json.loads((tmp_path / "raw" / "_manifiesto.json").read_text(encoding="utf-8"))
    assert all(e["publicado"] for e in manifiesto.values())
    assert pd.read_parquet(tmp_path / "ayto_alicante_menores_pdf.parquet")["_en_ultima_descarga"].all()


def test_pdf_que_es_html_no_machaca_la_copia(tmp_path, portal):
    urls, _ = portal
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante", "--desde", "2015", "--hasta", "2015"]) == 0
    ruta = tmp_path / "raw" / "ayto_alicante" / "contratos-menores-2015.pdf"
    antes = ruta.read_bytes()
    urls[f"{BASE_A}/sites/default/files/documentos/documentos/contratos-menores-2015/contratos-menores-2015.pdf"] = b"<html>mantenimiento</html>"
    assert M.main(["--salida", str(tmp_path), "--fuente", "ayto_alicante", "--desde", "2015", "--hasta", "2015",
                   "--comprobar-todo"]) == 1
    assert ruta.read_bytes() == antes


def test_ficha_nueva_al_principio_no_cambia_las_demas(tmp_path, portal):
    """Una versión nueva del PDF con una ficha más al principio corre el orden de las demás: no por eso
    son registros nuevos (el orden y la página no cuentan al comparar versiones)."""
    urls, _ = portal
    args = ["--salida", str(tmp_path), "--fuente", "ayto_alicante", "--desde", "2015", "--hasta", "2015"]
    assert M.main(args) == 0
    nueva = ["Nº Registro: 1/2016 Fecha adjudicación:02/01/2016", "Órgano gestor: FIESTAS Nº Expediente: 1/2016",
             "Objeto del contrato:", "ALQUILER DE ESCENARIO", "Tipo de contrato:Servicios",
             "Nombre o denominación social del adjudicatario:ESCENARIOS INVENTADOS SA",
             "C.I.F. / N.I.F. : A00000003 Nacionalidad: ESPAÑA", "Importe adjudicación con I.V.A.:900,00"]
    urls[f"{BASE_A}/sites/default/files/documentos/documentos/contratos-menores-2015/contratos-menores-2015.pdf"] = pdf_lineas(
        [[x.format(p=1) for x in CAB_ALICANTE] + nueva + FICHA_1 + FICHA_2_A, [x.format(p=2) for x in CAB_ALICANTE] + FICHA_2_B])
    assert M.main(args + ["--comprobar-todo"]) == 0
    df = pd.read_parquet(tmp_path / "ayto_alicante_menores_pdf.parquet")
    assert len(df) == 3 and df["_en_ultima_descarga"].all()
    # orden y página son los de la versión en que se vio el registro por primera vez
    assert sorted(df["_orden"]) == ["1", "1", "2"]
    assert df.loc[df["Nº Registro"] == "1/2016", "_orden"].tolist() == ["1"]
