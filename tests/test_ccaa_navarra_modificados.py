"""scripts/ccaa_navarra_modificados.py: contratos modificados del Portal de Contratación de Navarra (SICP).
Las páginas del buscador y las fichas repiten la estructura de las reales del 2026-12-21 (tablas datagrid y
tblCambios, etiquetas «casillasimple»/«casilladoble»), con nombres y NIF inventados. La descarga, con un portal
falso: paginación del buscador por el botón «siguiente», paradas cuando el listado no cuadra, primera ejecución,
segunda sin volver a pedir lo cerrado, contrato que deja de salir y ficha con una modificación nueva.
"""
import importlib.util
import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "ccaa_navarra_modificados.py"


def _cargar():
    spec = importlib.util.spec_from_file_location("ccaa_navarra_modificados", SCRIPT)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


M = _cargar()


# ---------------------------------------------------------------------------- páginas de prueba

def _ocultos(estado="AAA"):
    return (f'<input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="{estado}" />'
            f'<input type="hidden" name="__EVENTVALIDATION" id="__EVENTVALIDATION" value="ev{estado}" />')


def _fila_listado(cod, ticket, titulo, convocante, fecha):
    return ("<tr><td class=\"mtoUltimasAdjudicacionesfiladatagrid1\"><IMG alt='' src='images/bullet2.gif'></td>"
            "<td class=\"contratosModificadosSeparacion\">.</td><td class=\"contratosModificadosFilaGrid2\">"
            f"<a href='mtoDatosContratoModificado.aspx?Cod={cod}&Ticket={ticket}' title ='Detalles del contrato modificado'>"
            f"{titulo}</a></td><td class=\"contratosModificadosFilaGrid2b\">{convocante}</td>"
            f"<td class=\"contratosModificadosFilaGrid4\">{fecha}</td><td class=\"contratosModificadosFilaGrid0\"></td></tr>")


def pagina_listado(filas, total, pagina=None, paginas=None, estado="AAA", fechas=("01/01/2025", "31/12/2025")):
    """filas: [(cod, ticket, titulo, convocante, fecha dd/mm/aaaa)]."""
    contador = "" if total in (None, 0) else (       # sin resultados, el portal solo lo dice con texto
        '<span id="lblResultados1">Se han encontrado </span>'
        f'<span id="lblContador" style="color:#CC0000;">{total}</span><span id="lblResultados2"> contratos </span>')
    pag = "" if pagina is None else (
        f'<div class="paginacion"><span id="lblPaginaActual">{pagina}</span> de '
        f'<span id="lblCuentaPaginas">{paginas}</span>'
        '<input type="image" name="btnSiguiente" id="btnSiguiente" src="images/sig.gif" /></div>')
    sin = "<p>No se han encontrado contratos con los datos facilitados</p>" if total == 0 else ""
    return ('<html><body><form method="post" action="./ctaBuscadorcontratosmodificados.aspx" id="frmPrincipal">'
            + _ocultos(estado)
            + f'<input name="txtFecha1Modificacion" type="text" id="txtFecha1Modificacion" value="{fechas[0]}" />'
            + f'<input name="txtFecha2Modificacion" type="text" id="txtFecha2Modificacion" value="{fechas[1]}" />'
            + '<input type="submit" name="btnEnviar" value="Buscar" id="btnEnviar" />'
            + contador + sin + '<table id="tblResultados" class="datagrid">'
            + "".join(_fila_listado(*f) for f in filas) + "</table>" + pag + "</form></body></html>")


def _par(etiqueta, valor, cls_valor="casilladobleb"):
    return (f"<tr><td class=\"flecha\"><IMG alt='' src='images/bullet2.gif'></td><td class=\"casillasimple\">{etiqueta}</td>"
            f"<td class=\"{cls_valor}\">{valor}</td></tr>")


def _cabecera(texto):
    return f'<tr><td class="listaresultadoscabecera" colspan="3">{texto}</td></tr>'


def _mod(n, empresa, lineas, nut=True):
    """Una modificación como en tblCambios: la empresa en la primera fila y «Etiqueta: valor» en cada una."""
    filas = [_cabecera(f"Modificación {n}")]
    for i, linea in enumerate(lineas):
        primera = i == 0
        filas.append(f"<tr style=\"vertical-align:top;\"><td>{'<IMG>' if primera else ''}</td>"
                     f"<td class=\"casillasimple\">{empresa if primera else ''}</td>"
                     f"<td class=\"{'casilladobleb' if primera else 'casilladoble'}\">{linea}</td></tr>")
    if nut:
        filas += [_par("Código NUT:", "ES220-Navarra"), _par("Lugar ejecución:", "Navarra")]
    filas.append('<tr><td style="class:flecha;"></td><td class="casillagrande" colspan="3"><br></td></tr>')
    return "".join(filas)


def pagina_ficha(cod="1001", entidad="Departamento de Pruebas", denominacion="Limpieza de oficinas de prueba",
                 anuncio="250911102218D00443AA", adjudicatarios=(("LIMPIEZAS INVENTADAS, S.A.", "****1111*", "1.000,00 Euros"),),
                 lotes=(), mods=(), total="1.000,00", estado="AAA"):
    lotes_html = ""
    if lotes:
        lotes_html = _cabecera("Lotes") + "".join(
            _par(f"Lote {i}:", desc) + _par("Importe:", imp) + _par("CPV:", "90919200 - Servicios de limpieza de oficinas")
            for i, (desc, imp) in enumerate(lotes, 1))
    adj_html = _cabecera("Adjudicatarios") + "".join(
        _par(f"Empresa adjudicataria{' de lote' if lotes else ''} {i}:", emp) + _par("NIF:", nif) + _par("Importe: ", imp)
        + _par("Fecha de adjudicación:", "25/11/2025") + _par("Fecha publicación: ", "22/12/2025")
        for i, (emp, nif, imp) in enumerate(adjudicatarios, 1))
    return ('<html><body><form method="post" id="frmPrincipal">' + _ocultos(estado)
            + '<h1 id="textobienvenida">Datos del contrato</h1>'
            + f'<p id="resultadosencontradosbold"><a href=\'mtoFichaEntidad.aspx?Cod={cod}\'>{entidad} </a></p>'
            + '<span id="lblCancelado"></span><div id="divADJSuspendida"></div>'
            + '<div id="divResultados"><table>' + _cabecera("Datos básicos del contrato")
            + _par("Órgano de contratación: ", "la Dirección General de Pruebas")
            + _par("Denominación: ", f"<a href='mtoAnunciosModalidad.aspx?Cod={anuncio}' title='Ver Anuncio'>{denominacion}</a>")
            + _par("Modalidad: ", "Contratos") + _par("Procedimiento: ", "Abierto")
            + _par("Etiqueta nueva:", "valor que el script no conoce") + "</table></div>"
            + '<div id="divCodigos"><table>' + _cabecera("Códigos CPV") + _par("90919200", "Servicios de limpieza de oficinas")
            + "</table></div><table>" + lotes_html + adj_html
            + '<tr id="trImporte"><td class="casillasimple30"><span>Importe total: </span></td>'
            + f'<td class="casilladoble68" colspan="2"><span id="lblImporte">{total}</span> Euros IVA excluido</td></tr></table>'
            + '<div id="divDesierto" style="DISPLAY: none"><span id="lblOculto"></span></div>'
            + '<table id="tblCambios" class="tabladinamica">' + "".join(mods) + "</table></form></body></html>")


# ---------------------------------------------------------------------------- lectura

def test_leer_listado_lee_filas_total_y_contador():
    filas = [("1001", f"T{i:03d}", f"Contrato {i}", "Departamento de Pruebas", "16/12/2025") for i in range(20)]
    r = M.leer_listado(pagina_listado(filas, 23, 1, 2))
    assert (r["total"], r["pagina"], r["paginas"], len(r["filas"])) == (23, 1, 2, 20)
    assert r["filas"][0] == {"cod_entidad": "1001", "ticket": "T000", "titulo": "Contrato 0",
                             "convocante": "Departamento de Pruebas", "fecha_modificacion": "2025-12-16"}


def test_leer_listado_sin_resultados_y_sin_total():
    assert M.leer_listado(pagina_listado([], 0))["total"] == 0
    r = M.leer_listado(pagina_listado([], None))
    assert r["total"] is None and r["filas"] == []


def test_leer_ficha_contrato_lotes_adjudicatarios_y_modificaciones():
    mods = [
        _mod(1, "LIMPIEZAS INVENTADAS, S.A.", ["Nuevo plazo o término de ejecución: 1 año",
                                               "Fecha inicio de ejecución: 01/01/2026",
                                               "Fecha de la modificación: 04/05/2026",
                                               "Motivo de la modificación: Ley Foral 2/2018 Artículo 114.3.c)",
                                               "Justificación de la modificación: Limpieza extraordinaria: local nº 3"]),
        _mod(2, "SERVICIOS FICTICIOS SL", ["Importe de la modificación: 34.252,96 Euros",
                                           "Fecha de la modificación: 23/12/2025",
                                           "Motivo de la modificación: Ley foral 6/2006 Artículo 105.2 b) modificación "
                                           "por circunstancias imprevisibles: otros",
                                           "Campo raro: algo"], nut=False),
    ]
    c = M.leer_ficha(pagina_ficha(lotes=(("lote 04 Ensanche", "626.417,29 Euros"), ("lote 06 Centro", "431.706,31 Euros")),
                                  adjudicatarios=(("LIMPIEZAS INVENTADAS, S.A.", "****1111*", "523.058,44 Euros"),
                                                  ("SERVICIOS FICTICIOS SL", "****2222*", "389.614,95 Euros")),
                                  mods=mods, total="912.673,39"))
    assert c["entidad"] == "Departamento de Pruebas" and c["cod_entidad"] == "1001"
    assert c["organo_contratacion"] == "la Dirección General de Pruebas"
    assert c["denominacion"] == "Limpieza de oficinas de prueba" and c["anuncio_cod"] == "250911102218D00443AA"
    assert (c["modalidad"], c["procedimiento"]) == ("Contratos", "Abierto")
    assert c["cpv"] == ["90919200"] and c["cpv_descripcion"] == ["Servicios de limpieza de oficinas"]
    assert c["otros"] == {"Etiqueta nueva": "valor que el script no conoce"}
    assert c["lotes"][1] == {"lote": "2", "descripcion": "lote 06 Centro", "importe": "431.706,31 Euros",
                             "cpv": "90919200 - Servicios de limpieza de oficinas"}
    assert c["adjudicatarios"][1] == {"orden": "2", "empresa": "SERVICIOS FICTICIOS SL", "nif": "****2222*",
                                      "importe": "389.614,95 Euros", "fecha_adjudicacion": "25/11/2025",
                                      "fecha_publicacion": "22/12/2025"}
    assert c["importe_total_texto"] == "912.673,39" and c["estado"] is None
    m1, m2 = c["modificaciones"]
    assert m1["n_modificacion"] == "1" and m1["empresa"] == "LIMPIEZAS INVENTADAS, S.A."
    assert (m1["nuevo_plazo"], m1["fecha_inicio_ejecucion"], m1["fecha_modificacion"]) == ("1 año", "01/01/2026", "04/05/2026")
    assert m1["justificacion"] == "Limpieza extraordinaria: local nº 3"       # solo la primera «:» separa
    assert (m1["codigo_nuts"], m1["lugar_ejecucion"]) == ("ES220-Navarra", "Navarra")
    assert m2["importe_modificacion_texto"] == "34.252,96 Euros" and m2["empresa"] == "SERVICIOS FICTICIOS SL"
    assert m2["otros"] == {"Campo raro": "algo"} and "codigo_nuts" not in m2


def test_ficha_sin_modificaciones_ni_lotes():
    c = M.leer_ficha(pagina_ficha())
    assert c["modificaciones"] == [] and c["lotes"] == [] and len(c["adjudicatarios"]) == 1


@pytest.mark.parametrize("figura,fecha", [("seleccionada", "Fecha selección"), ("ganadora", "Fecha fallo")])
def test_acuerdo_marco_y_concurso_todas_las_empresas_y_ninguna_persona(tmp_path, figura, fecha):
    """«Empresa seleccionada de lote N» y «Empresa ganadora N»: cada una con sus datos, y la persona sin nombre en ninguna columna."""
    html = (pagina_ficha(adjudicatarios=(("LIMPIEZAS INVENTADAS, S.A.", "****1111*", "10,00 Euros"),
                                         ("PEREZ GARCIA, JUAN", "****3333*", "20,00 Euros")))
            .replace("Empresa adjudicataria 1", f"Empresa {figura} de lote 1").replace("Empresa adjudicataria 2", f"Empresa {figura} 2")
            .replace("Fecha de adjudicación", fecha))
    (tmp_path / "fichas").mkdir()
    (tmp_path / "fichas" / "1001_AB.html").write_text(html, encoding="utf-8")
    tc, _ = M.construir_tablas(tmp_path, {})
    adj = json.loads(tc.iloc[0]["adjudicatarios"])
    assert [(a["orden"], a["figura"], a["importe"], a["fecha_adjudicacion"]) for a in adj] == [
        ("1", figura, "10,00 Euros", "25/11/2025"), ("2", figura, "20,00 Euros", "25/11/2025")]
    assert adj[1]["_persona_fisica"] == "sí" and not tc.astype(str).apply(lambda col: col.str.contains("PEREZ|3333")).any(axis=None)


def test_empresa_escrita_con_dos_puntos_al_final():
    m = M.leer_ficha(pagina_ficha(mods=[_mod(1, "OBRAS FICTICIAS, S.L:", ["Importe de la modificación: 25,16 Euros"])]))["modificaciones"][0]
    assert (m["empresa"], m["importe_modificacion_texto"], m["otros"]) == ("OBRAS FICTICIAS, S.L", "25,16 Euros", {})


@pytest.mark.parametrize("texto,esperado", [
    ("1.119.891,30 Euros", "1119891.30"), ("0,00 Euros", "0.00"), ("626.417,29", "626417.29"), ("1.000 Euros", "1000.00"),
    ("34252,9", "34252.90"), ("sin importe", None), (None, None), ("-1.234,56", "-1234.56"),
])
def test_importe(texto, esperado):
    assert M.importe(texto) == esperado


def test_fechas_y_norma():
    assert M.fecha_iso("4/5/2026") == "2026-05-04" and M.fecha_iso("31/02/2026") == "31/02/2026"
    assert M.fecha_iso("") is None and M.fecha_iso("2026") == "2026"
    assert M.norma_y_articulo("Ley Foral 2/2018 Artículo 114.3.c)") == ("2/2018", "114.3.c)")
    assert M.norma_y_articulo("Ley foral 6/2006 Artículo 105.2 b) modificación prevista: otros") == ("6/2006", "105.2b)")
    assert M.norma_y_articulo("otra cosa") == (None, None)


@pytest.mark.parametrize("nombre,persona", [
    ("ZAINTZEN, S.A.", False), ("OMEGA SERVICIOS ESPECIALIZADOS SL", False), ("ACME S. L. U.", False),
    ("ACCIONA CONSTRUCCIÓN SA / EXCAVACIONES EJEMPLO SL", False), ("UTE TUNEL EJEMPLO", False),
    ("Ayuntamiento de Ejemplo", False), ("COOPERATIVA AGRARIA EJEMPLO", False),
    ("PEREZ GARCIA, JUAN", True), ("Juan Pérez García", True), ("HERMANOS EJEMPLO C.B.", True),
    ("GRUPO EJEMPLO, C.B.", True), (None, False),
])
def test_persona_fisica(nombre, persona):
    assert M.es_persona_fisica(nombre) is persona


def test_sin_volatiles_quita_solo_los_campos_de_aspnet():
    a, b = pagina_ficha(estado="UNO"), pagina_ficha(estado="DOS")
    assert a != b and M.sin_volatiles(a) == M.sin_volatiles(b)
    assert "Limpieza de oficinas de prueba" in M.sin_volatiles(a)


# ---------------------------------------------------------------------------- portal falso

class Portal:
    """El buscador y las fichas, con estado: listados por año (páginas de 20) y fichas por (cod, ticket)."""

    def __init__(self, anios, fichas):
        self.anios = anios            # {año: [(cod, ticket, titulo, convocante, fecha)]}
        self.fichas = fichas          # {(cod, ticket): html}
        self.peticiones = []
        self.romper = None            # "contador" | "total" | "cuenta"

    def _pagina(self, anio, n):
        filas = self.anios.get(anio, [])
        paginas = max(1, -(-len(filas) // M.POR_PAGINA))
        trozo = filas[(n - 1) * M.POR_PAGINA:n * M.POR_PAGINA]
        total = len(filas)
        if self.romper == "contador" and n > 1:
            n, trozo = 1, filas[:M.POR_PAGINA]
        if self.romper == "total":
            total = None
        if self.romper == "cuenta":
            total += 1
        fechas = (f"01/01/{anio}", f"31/12/{anio}")
        if total == 0:
            return pagina_listado([], 0, estado=f"{anio}-{n}", fechas=fechas)
        return pagina_listado(trozo, total, n if paginas > 1 else None, paginas if paginas > 1 else None,
                              estado=f"{anio}-{n}", fechas=fechas)

    def pedir(self, url, datos=None, params=None):
        self.peticiones.append((url, dict(datos or {}), dict(params or {})))
        if url == M.FICHA:
            return self.fichas[(params["Cod"], params["Ticket"])]
        if datos is None:
            return pagina_listado([], None, estado="inicio")
        if "btnEnviar" in datos:
            return self._pagina(int(datos["txtFecha1Modificacion"][-4:]), 1)
        anio, n = datos["__VIEWSTATE"].split("-")
        assert datos["btnSiguiente.x"] and datos["txtFecha1Modificacion"] == f"01/01/{anio}"
        return self._pagina(int(anio), int(n) + 1)


def _filas(anio, n, fecha=None, cod="1001"):
    return [(cod, f"{anio}T{i:03d}", f"Contrato {i}", "Departamento de Pruebas", fecha or f"15/06/{anio}") for i in range(n)]


def test_listar_anio_pagina_a_pagina():
    portal = Portal({2025: _filas(2025, 45)}, {})
    total, paginas, filas = M.listar_anio(portal, 2025, date(2026, 12, 21))
    assert (total, paginas, len(filas)) == (45, 3, 45)
    assert len({f["ticket"] for f in filas}) == 45
    assert portal.peticiones[1][1]["txtFecha2Modificacion"] == "31/12/2025"
    assert M.listar_anio(Portal({}, {}), 2010, date(2026, 12, 21)) == (0, 0, [])


def test_listar_anio_en_curso_hasta_hoy():
    portal = Portal({2026: _filas(2026, 3)}, {})
    M.listar_anio(portal, 2026, date(2026, 12, 21))
    assert portal.peticiones[1][1]["txtFecha2Modificacion"] == "21/12/2026"


@pytest.mark.parametrize("romper,mensaje", [("contador", "no avanza"), ("total", "cuántos"), ("cuenta", "dice")])
def test_listar_anio_se_para_si_no_cuadra(romper, mensaje):
    portal = Portal({2025: _filas(2025, 45)}, {})
    portal.romper = romper
    with pytest.raises(M.Parada, match=mensaje):
        M.listar_anio(portal, 2025, date(2026, 12, 21))


def test_listar_anio_se_para_con_mas_de_20_en_una_pagina():
    portal = Portal({}, {})
    portal.pedir = lambda url, datos=None, params=None: pagina_listado(_filas(2025, 21), 21)
    with pytest.raises(M.Parada, match="más de 20"):
        M.listar_anio(portal, 2025, date(2026, 12, 21))


def _mods_de(n_mods, importe="1.000,00 Euros"):
    return [_mod(i, "SERVICIOS FICTICIOS SL", [f"Importe de la modificación: {importe}",
                                               f"Fecha de la modificación: 0{i}/03/2025",
                                               "Motivo de la modificación: Ley Foral 2/2018 Artículo 114.3.a)"])
            for i in range(1, n_mods + 1)]


def test_punta_a_punta(tmp_path, monkeypatch):
    hoy = date.today()
    viejo, actual = hoy.year - 5, hoy.year
    anios = {viejo: _filas(viejo, 22), actual: _filas(actual, 2)}
    fichas = {(c, t): pagina_ficha(mods=_mods_de(2)) for filas in anios.values() for c, t, *_ in filas}
    persona = (anios[actual][1][0], anios[actual][1][1])
    fichas[persona] = pagina_ficha(adjudicatarios=(("PEREZ GARCIA, JUAN", "****3333*", "900,00 Euros"),),
                                   mods=[_mod(1, "PEREZ GARCIA, JUAN", ["Fecha de la modificación: 01/02/2026"])])
    portal = Portal(anios, fichas)
    monkeypatch.setattr(M, "Sesion", lambda *a, **k: portal)
    salida = tmp_path / "salida"
    args = ["--salida", str(salida), "--desde", str(viejo), "--hasta", str(actual)]

    assert M.main(args) == 0
    tc = pd.read_parquet(salida / "navarra_contratos_modificados.parquet")
    tm = pd.read_parquet(salida / "navarra_modificaciones.parquet")
    assert len(tc) == 24 and len(tm) == 2 * 23 + 1
    assert list(tc.columns) == M.COLUMNAS_CONTRATOS and list(tm.columns) == M.COLUMNAS_MODIFICACIONES
    assert tc["_en_ultima_descarga"].all() and set(tc["n_modificaciones"]) == {"2", "1"}
    fila = tc[tc["ticket"] == anios[viejo][0][1]].iloc[0]
    assert fila["importe_modificaciones"] == "2000.00" and fila["importe_total"] == "1000.00"
    assert fila["_anios_listado"] == str(viejo) and fila["_fecha_modificacion_listado"] == f"{viejo}-06-15"
    assert json.loads(fila["adjudicatarios"])[0]["nif"] == "****1111*"
    m = tm[(tm["ticket"] == anios[viejo][0][1]) & (tm["n_modificacion"] == "2")].iloc[0]
    assert (m["importe_modificacion"], m["fecha_modificacion"], m["norma"], m["articulo"]) == (
        "1000.00", "2025-03-02", "2/2018", "114.3.a)")
    pf = tm[tm["ticket"] == persona[1]].iloc[0]
    assert pd.isna(pf["empresa"]) and pf["_persona_fisica"] == "sí"
    adj = json.loads(tc[tc["ticket"] == persona[1]].iloc[0]["adjudicatarios"])[0]
    assert pd.isna(tc[tc["ticket"] == persona[1]].iloc[0]["importe_modificaciones"])   # ninguna trae importe
    assert adj["empresa"] is None and "nif" not in adj and adj["_persona_fisica"] == "sí"
    inv = json.loads((salida / "raw" / "_inventario.json").read_text(encoding="utf-8"))
    assert inv["anios"][str(viejo)]["paginas"] == 2 and inv["anios"][str(viejo)]["completo"]
    primeras = len(portal.peticiones)

    # Segunda ejecución: el año cerrado no se lista, el actual y el anterior sí; ninguna ficha nueva
    portal.peticiones.clear()
    assert M.main(args) == 0
    listados = {int(p[1]["txtFecha1Modificacion"][-4:]) for p in portal.peticiones if "btnEnviar" in p[1]}
    assert listados == {actual - 1, actual}
    assert not [p for p in portal.peticiones if p[0] == M.FICHA] and len(portal.peticiones) < primeras
    assert len(list((salida / "raw" / "fichas" / "_historico").glob("*"))) == 0

    # Tercera: un contrato del año en curso sale con una modificación posterior y otro deja de salir
    nuevo = anios[actual][0]
    anios[actual] = [(nuevo[0], nuevo[1], nuevo[2], nuevo[3], f"31/12/{actual}")]
    fichas[(nuevo[0], nuevo[1])] = pagina_ficha(mods=_mods_de(3))
    portal.peticiones.clear()
    assert M.main(args) == 0
    pedidas = [p[2]["Ticket"] for p in portal.peticiones if p[0] == M.FICHA]
    assert pedidas == [nuevo[1]]
    tc = pd.read_parquet(salida / "navarra_contratos_modificados.parquet")
    assert len(tc) == 24
    assert not tc[tc["ticket"] == persona[1]].iloc[0]["_en_ultima_descarga"]
    assert tc[tc["ticket"] == nuevo[1]].iloc[0]["n_modificaciones"] == "3"
    assert len(list((salida / "raw" / "fichas" / "_historico").glob("*"))) == 1


def test_un_anio_que_no_cuadra_no_toca_lo_anterior(tmp_path, monkeypatch):
    actual = date.today().year
    anios = {actual: _filas(actual, 3)}
    portal = Portal(anios, {(c, t): pagina_ficha() for c, t, *_ in anios[actual]})
    monkeypatch.setattr(M, "Sesion", lambda *a, **k: portal)
    args = ["--salida", str(tmp_path), "--desde", str(actual), "--hasta", str(actual)]
    assert M.main(args) == 0
    portal.romper = "cuenta"
    assert M.main(args) == 1
    tc = pd.read_parquet(tmp_path / "navarra_contratos_modificados.parquet")
    assert len(tc) == 3 and tc["_en_ultima_descarga"].all()
    assert "dice 4" in (tmp_path / "raw" / "descarga_log.txt").read_text(encoding="utf-8").splitlines()[-1]


def test_solo_procesar_no_pide_nada(tmp_path, monkeypatch):
    portal = Portal({}, {})
    monkeypatch.setattr(M, "Sesion", lambda *a, **k: portal)
    assert M.main(["--salida", str(tmp_path), "--solo-procesar"]) == 0
    assert portal.peticiones == []
    assert len(pd.read_parquet(tmp_path / "navarra_modificaciones.parquet")) == 0


class _Resp:
    def __init__(self, codigo, texto="<html>ok</html>", encoding=None):
        self.status_code, self.text, self.encoding, self.headers = codigo, texto, encoding, {}


def test_sesion_pausa_reintenta_y_para_en_4xx(monkeypatch):
    esperas = []
    monkeypatch.setattr(M.time, "sleep", esperas.append)
    s = M.Sesion(pausa=7.0)
    respuestas = [_Resp(503), _Resp(200, "<html>bien</html>")]
    monkeypatch.setattr(s.http, "get", lambda url, params=None, timeout=None: respuestas.pop(0))
    assert s.pedir(M.FICHA, params={"Cod": "1", "Ticket": "T"}) == "<html>bien</html>"
    assert s.peticiones == 2 and 7.0 in esperas
    enviados = []
    monkeypatch.setattr(s.http, "post", lambda url, data=None, timeout=None: enviados.append(data) or _Resp(404))
    with pytest.raises(M.ErrorPortal) as e:
        s.pedir(M.BUSCADOR, {"btnEnviar": "Buscar"})
    assert e.value.codigo == 404 and enviados == [{"btnEnviar": "Buscar"}]
    assert esperas.count(7.0) == 2              # una pausa antes de cada petición salvo la primera
