"""Tests offline de scripts/municipios_menores.py.

Los portales (datos abiertos de Gijón y Vigo, páginas de Valladolid,
Fuenlabrada, Leganés y Santa Cruz de Tenerife, y los CKAN de Málaga, Córdoba y
Vigo) se simulan con un ``requests.get`` falso. Páginas y ficheros son recortes
de las muestras reales descargadas el 2026-09-27 (mismas cabeceras, primeras
filas, misma estructura de la página); los Excel y ODS se generan en el test.
"""

import importlib.util
import io
import json
import runpy
import sys
import time
import zipfile
from datetime import datetime, timedelta
from pathlib import Path

import openpyxl
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "municipios_menores.py"
SLEEP_REAL = time.sleep


def _cargar():
    spec = importlib.util.spec_from_file_location("municipios_menores", SCRIPT)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


M = _cargar()
ANIO = datetime.now().year          # el script decide qué refrescar con el año real


# ---------------------------------------------------------------------------
# Ficheros (recortes de las muestras reales)
# ---------------------------------------------------------------------------

def _gijon(*registros):
    """JSON con la forma del de Gijón: espacio inicial, contratos.contrato y ' : '."""
    return (' {"contratos":{"contrato":[' + ",".join(registros) + "]}}").encode("utf-8")


def _registro_gijon(codigo, ejercicio, presupuesto, valor, precio, cif):
    return ('{"codigo_contrato" : "%s","lote" : "","numero_expediente" : "29843J/%s",'
            '"objeto_del_contrato" : "Obsequios protocolarios intercambio jias-caea","ejercicio" : %s,'
            '"poder_adjudicador" : "Divertia Gijón SA","organo_de_contrataciÓn" : "Gerencia de Divertia Gijón",'
            '"fase_del_contrato" : "ADJUDICADO","duraciÓn_del_contrato" : " ",'
            '"presupuesto_base_de_licitaciÓn" : "%s","valor_estimado_sin_iva" : %s,"precio_de_adjudicaciÓn" : %s,'
            '"importe_del_iva" : "10,41","procedimiento_de_adjudicaciÓn" : "Contrato menor",'
            '"fecha_adjudicacion" : "09/07/18","tipo_de_contrato" : "Suministro","cif_adjudicatario" : "%s",'
            '"identidad_del_adjudicatario" : "SUAREZ*CUERVO,JORDAN","concurrencia" : 1}'
            % (codigo, ejercicio, ejercicio, presupuesto, valor, precio, cif))


# Primer registro real; el valor estimado 14750.50 del tercero es inventado (el
# JSON real no trae decimales con punto) para ver que no pasa por float
REG_A = _registro_gijon("09.GERENTEDIVERTIAMEN2018002081", 2018, "49,59", 0, 60, "**35**63**")
REG_B = _registro_gijon("02.DIRECCIONFMCEUPMEN2024003484", 2024, "169,4", 140, '"169,4"', "0***882***")
REG_C = _registro_gijon("11.URBANISMOMEN2026000001", 2026, "17847,5", "14750.50", '"15427,5"', "A28242808")

VIGO_2019 = ('unidade,asunto,tipo,adxudicatario,importe,num_licitadores,fin_contrato,data\n'
             '"Área de Recursos Humanos e Formación",ACCION FORMATIVA S.E.I.S. RESCATE ACUÁTICO SUPERFICIAL,'
             'SERVIZOS,"2. Seguridad y Rescate Formación, S.L",4513.0,2,2019/12/31,2019/04/04\n'
             'ESTATÍSTICA,"CONTRATO MENOR DE SUBMINISTRO\nPAPELETAS ELECCIONES LOCALESD",SUBMINISTROS,JADFEL,'
             '13157.3,1,2019/05/26,2019/04/30\n'
             '"ÁREA DE CULTURA","CONTRATACIÓN DA INSERCIÓN PUBLICITARIA DA PROGRAMACIÓN VIGOCULTURA NOS NÚMEROS '
             'DE OUTUBRO E NOVEMBRO DA REVISTA ""A MOVIDA""",SERVIZOS,A MOVIDA CULTURAL S.L.L.,1452.0,1,'
             '2019/12/31,2019/07/17\n').encode("utf-8")


def _vigo(anio):
    return ('unidade,asunto,tipo,adxudicatario,importe,num_licitadores,fin_contrato,data,expediente\n'
            'DESENVOLVEMENTO LOCAL E EMPREGO,Oe vigo capacita x: subministro manuais didácticos,Subministro,'
            f'"DISFERP, S.C.",841.3,2,{anio}/08/20,{anio}/02/03,21362/77\n').encode("utf-8")


def _xlsx(hojas):
    libro = openpyxl.Workbook()
    libro.remove(libro.active)
    for nombre, filas in hojas.items():
        hoja = libro.create_sheet(nombre)
        for fila in filas:
            hoja.append(fila)
    datos = io.BytesIO()
    libro.save(datos)
    return datos.getvalue()


CABECERA_SICALWIN = ["Nº Operación", "Fase", "Fecha", "Referencia", "Aplicación", "Importe", "Nombre Ter.",
                     "Texto Libre", "Oper.", "Localidad", "Provincia", "Tipo Contrato", "Procedim. Contrato",
                     "Criterio Contrato", "PROCEDIMIENTO", "TRIMESTRE", "CAPITULO", "CAPITULO EN TEXTO", "AREA",
                     "AREA EN TEXTO", "PROGRAMA", "PROGRAMA EN TEXTO", "ARTICULO", "CONCEPTO"]


def _valladolid(anio):
    """XLSX de SICALWIN: lista de códigos, operaciones y una tabla dinámica."""
    return _xlsx({
        "Hoja1": [["01", "01. Alcaldía"], ["02", "02. Urbanismo y vivienda"]],
        "OPERACIONES SICALWIN": [
            CABECERA_SICALWIN,
            [220250001196, "AD", datetime(anio, 2, 11), 22025001011, f"{anio} 11 1361 16200", 2178,
             "PETZL ESPAÑA.S.L.", "MATRÍCULA PARA 2 BOMBEROS CURSO FORMACIÓN VAX003", 220, "BARCELONA", "BARCELONA",
             "Servicios - De servicios", "AdDirec - Adjudicación Directa", "SinC - Sin Criterio",
             "Contratación menor", "Primero", "1", "1. Gastos de personal", "11",
             "11. Salud pública y seguridad ciudadana", "1361", "1361. Prevención y extinción de incencios",
             16, 16200],
            [220250005020, "ADO", datetime(anio, 3, 21), 22025001224, f"{anio} 08 1341 22699", 726.5,
             "AC CAMERFIRMA,S.A", "CE-SELLO.ELECTRONICO NIVEL MEDIO (PSC) SW - 3 AÑOS", 240, "MADRID", "MADRID",
             "Servicios - De servicios", "AdDirec - Adjudicación Directa", "SinC - Sin Criterio",
             "Contratación menor", "Primero", "2", "2. Gastos corrientes en bienes y servicios", "08",
             "08. Tráfico y movilidad", "1341", "1341. Movilidad", 22, 22699]],
        "MENOR-AREA": [["TRIMESTRE", "(Todas)"], [], ["Suma de Importe", "Etiquetas de columna"],
                       ["TERCEROS", "01. Alcaldía", "Total general"], ["1A INGENIEROS,  S.L.P.", 0, 1573]],
    })


def _fuenlabrada_xlsx():
    """XLSX de Fuenlabrada: una hoja por organismo con una fila de título, filas
    de subtotal y una hoja que solo dice que no hay contratos."""
    return _xlsx({
        "Menores_ayto_2trim_2026": [
            ["CONTRATOS MENORES. AYUNTAMIENTO DE FUENLABRADA\nSEGUNDO TRIMESTRE DE 2026"],
            ["Num. Expe.", "Organismo", "Denominación", "Fecha Aprobación", "Duración", "Nº Licitadores", "CIF",
             "Adjudicatario", "Importe"],
            ["2026/MSV/000911", "CONCEJALIA DE CULTURA", "Actuación grupo La Pedrá tributo a Extremoduro en el "
             "recinto ferial el 14 de septiembre", "24/06/2026", "1 DIA", 1, "B83154740",
             "A VALLEKAS EDICIONES MUSICALES S. L    ", 11495],
            [None, None, None, None, None, None, None, "Total A VALLEKAS EDICIONES MUSICALES S. L    ", 11495]],
        "OTAF 4ºTR 2018": [["NINGÚN  CONTRATO EN EL ÚLTIMO TRIMESTRE DE 2018"]],
    })


_NS_ODS = ('xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" '
           'xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" '
           'xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"')


def _ods(tablas_xml):
    contenido = (f'<?xml version="1.0" encoding="UTF-8"?><office:document-content {_NS_ODS}><office:body>'
                 f'<office:spreadsheet>{tablas_xml}</office:spreadsheet></office:body></office:document-content>')
    datos = io.BytesIO()
    with zipfile.ZipFile(datos, "w") as archivo:
        archivo.writestr("mimetype", "application/vnd.oasis.opendocument.spreadsheet")
        archivo.writestr("content.xml", contenido)
    return datos.getvalue()


def _texto_ods(texto):
    return f'<table:table-cell office:value-type="string"><text:p>{texto}</text:p></table:table-cell>'


# AYTO-1T-2019.ods de Fuenlabrada: columna A vacía, fila de título, una celda con
# dos párrafos, <text:s> (espacios), fecha, números, celdas repetidas y combinadas
# y el millón de filas vacías del final
FUENLABRADA_ODS = _ods(
    '<table:table table:name="Sumario">'
    '<table:table-row><table:table-cell/>' + _texto_ods("AYUNTAMIENTO DE FUENLABRADA") +
    '<table:table-cell table:number-columns-repeated="1000"/></table:table-row>'
    '<table:table-row><table:table-cell/>'
    + "".join(_texto_ods(t) for t in ["Num. Expe.", "Título", "Fecha Aprobación", "Plazo Ejec.", "Importe",
                                      "Num. Licitadores", "CIF", "Adjudicatario"]) + '</table:table-row>'
    '<table:table-row><table:table-cell/>' + _texto_ods("2019/000001") +
    '<table:table-cell office:value-type="string"><text:p>Taller de Pintacaras + Talleres de Circo</text:p>'
    '<text:p>Cabalgata Parque Miraflores. 5 de enero de 2019</text:p></table:table-cell>'
    '<table:table-cell office:value-type="date" office:date-value="2019-01-11T00:00:00"><text:p>11/01/19</text:p>'
    '</table:table-cell>' + _texto_ods("1 día") +
    '<table:table-cell office:value-type="float" office:value="605"><text:p>605,00 €</text:p></table:table-cell>'
    '<table:table-cell office:value-type="float" office:value="1"><text:p>1</text:p></table:table-cell>'
    + _texto_ods("G87606521") + _texto_ods("ASOCIACION DE KOLORES") + '</table:table-row>'
    '<table:table-row><table:table-cell/>' + _texto_ods("2018/002872") + _texto_ods("Reparación Cortalunas") +
    '<table:table-cell office:value-type="date" office:date-value="2019-01-11"/>'
    '<table:table-cell table:number-columns-spanned="2" office:value-type="string"><text:p>15 días</text:p>'
    '</table:table-cell><table:covered-table-cell/>'
    '<table:table-cell office:value-type="float" office:value="1"/>' + _texto_ods("A36633600") +
    '<table:table-cell office:value-type="string"><text:p>INCIPRESA<text:s text:c="2"/>S.A</text:p>'
    '</table:table-cell></table:table-row>'
    '<table:table-row table:number-rows-repeated="1048000"><table:table-cell table:number-columns-repeated="1024"/>'
    '</table:table-row></table:table>')

CABECERA_LEGANES = ["NIF\t", "Adjudicatario\t", "Expediente\t", "Objeto del contrato\t", "Fecha contrato\t",
                    "Precio sin impuestos\t", "Precio con impuestos", "Duración contrato"]


def _leganes(periodo, anio):
    return _xlsx({"Datos": [
        ["INFORME MENSUAL DE CONTRATOS MENORES"], ["ENTIDAD:", "Junta de Gobierno del Ayuntamiento de Leganés"],
        ["AÑO:", anio], ["MENSUAL", periodo], [f"Informe generado el 31-07-{anio}"], CABECERA_LEGANES,
        ["B82281395", "DESCALZOS PRODUCCIONES SL", f"{anio}/0183", "Representación del espectáculo “Pijama para seis”",
         f"30-JUL-{anio}", "2.560", "3.097,6 €", 1],
        ["47542054L", "GONZALO CARDONE DOMINGUEZ", f"{anio}/0172", "Representación del espectáculo “Un mundo perfecto”",
         f"20-JUL-{anio}", "1.400", "1.694 €", 1]]})


LEGANES_2015 = ('NIF/CIF Tercero;Razón Social Tercero;Procedimiento de Contratación;Num. Expediente;'
                'Titulo Expediente;Importe Total Presup.Licit.;Organismo\r\n'
                'G84682830;ASOCIACION CULTURAL FLAMENCA JONDO;Contrato Menor;0001/2015;Concurso Cante Silla de Oro;'
                '18.000,00 €;JMD La Fortuna\r\n'
                '52795437H;CARMEN SERRANO AGUILELLA;Contrato Menor;0002/2015;'
                '"Teatro Inf ""La fábrica juguetes defect""-10ene14";1.700,00 €;Cultura\r\n').encode("cp1252")

SANTA_CRUZ_2024 = (
    'LISTADO DE CONTRATOS ENTRE EL 01/01/2024 Y EL 31/12/2024;;;;;;;;;;;;\r\n'
    'CONTRATO;EXPEDIENTE;FECHA ALTA;UNIDAD DE CONTRATACIÓN;OBJETO DEL CONTRATO;TIPO;SUBTIPO;PROCEDIMIENTO;'
    'DESCRIPCION_ESTADO;PRESUPUESTO BASE SIN IMPUESTOS;IMPORTE DE ADJUDICACION;IMPORTE DE ADJ SIN IMPUESTOS;\r\n'
    'MEN2024000002;1/2024/MC-MEN;02/01/2024 00:00;O.A. de Fiestas y Actividades Recreativas;Suministro mediante '
    'arrendamiento plataforma giratoria para la gala de elección de la Reina del Carnaval 2024;Suministro;Alquiler;'
    'Contrato menor;Adjudicado;2225;2380,75;2225;\r\n'
    'MEN2024000003;2/2024/MC-MEN;02/01/2024 00:00;Organismo Autónomo de Cultura;Adquisición de diferentes alfombras '
    'para el Teatro Guimerá.;Suministro;Adquisición;Contrato menor;Adjudicado;11214,95;6067,51;6067,51;\r\n'
).encode("cp1252")

CORDOBA_CSV = ('nid;NIF;Adjudicatario;Objeto;Duracion;ImporteLicitacionSinIVA;ImporteDeAdjudicacionSinIVA;'
               'ImporteDeAdjudicacionIVA;InstrumDePublic;NLicitad;Fecha;Decreto;Delegacion\r\n'
               '166;B95604021;CORREO INTELIGENTE POSTAL, S.L.;Correspondencia Ordinaria, notificaciones, etc;'
               '2 meses;14999,17;14999,17;18149;PCE;1;14/01/2021 00:00:00;171-21;GMU\r\n').encode("utf-8")

CORDOBA_ODS = _ods(
    '<table:table table:name="TERCER_TRIMESTRE"><table:table-row>'
    + _texto_ods("RELACIÓN CONTRATOS MENORES TERCER TRIMESTRE 2024") + '</table:table-row><table:table-row>'
    + "".join(_texto_ods(t) for t in ["NIF", "Adjudicatario", "Objeto", "Duración", "Importe licitación sin IVA",
                                      "Importe de adjudicac."]) + '</table:table-row><table:table-row>'
    + _texto_ods("B19665173") + _texto_ods("PROVISIONA INGENIERIA SL") + _texto_ods("SERVICIO DE ASISTENCIA")
    + _texto_ods("26 de junio al  18 de agosto")
    + '<table:table-cell office:value-type="float" office:value="13112.04"/>'
      '<table:table-cell office:value-type="currency" office:value="12213.87"/></table:table-row></table:table>')


# ---------------------------------------------------------------------------
# Portales simulados
# ---------------------------------------------------------------------------

V = "https://www.valladolid.gob.es"
RUTA_VLL = "/es/perfil-contratante/contratos-menores-volumen-contratacion-tipo-procedimiento"
VLL_1T = (f"{V}{RUTA_VLL}/ano-2025/ayuntamiento-valladolid.ficheros/"
          "1067400-CONTRATACION%20PRIMER%20TRIMESTE%20EJERCICIO%202025%20AYUNTAMIENTO%20VALLADOLID.xlsx")
VLL_3T = (f"{V}{RUTA_VLL}/ano-2025/ayuntamiento-valladolid.ficheros/1135791-CONTRATACION%20PRIMER%2CSEGUNDO"
          "%20Y%20TERCER%20TRIMES%20EJERCICIO%202025%20AYUNTAMIENTO%20VALLADOLID.xlsx")
VLL_2024 = f"{V}{RUTA_VLL}/ano-2024.ficheros/1051832-CONTRATACION%20EJERCICIO%202024%20AYUNTAMIENTO%20VALLADOLID.xlsx"
VLL_PDF = f"{V}{RUTA_VLL}/ano-2025/fundacion-municipal-deportes.ficheros/1093627-SEGUNDO%20TRIMESTRE%20%202025.pdf"

# Fuenlabrada y Santa Cruz: la API de la plataforma de transparencia (registros como los reales del 19-dic-2026: los
# campos de texto en {"es": …} en Fuenlabrada y como cadena en Santa Cruz; el fichero en /download/<nombre con sufijo>)
DESCARGA_FUE = "https://transparencia.ayto-fuenlabrada.es/download/"
FUE_2026 = DESCARGA_FUE + "Contratos-menores-AYTO-Y-OO.AA_.-2T-2026.xls_4603..xls"
FUE_NG = DESCARGA_FUE + "NEXT-GENERATION-2021-2025-AYTO_9901.xlsx"
FUE_2019 = DESCARGA_FUE + "AYTO-1T-2019.ods_880..ods"
API_FUE = "https://transparencia.ayto-fuenlabrada.es/api/v1/entity-record/index"
API_SC = "https://transparencia.santacruzdetenerife.es/api/v1/entity-record/index"


def registro_portal(fecha, textos, documentos, idioma=True):
    """Un registro de la API: textos en builderInputComponent, builderInputComponent1…; documentos [(campo, url, path)]."""
    datos = {"inputDateComponent": fecha}
    for i, t in enumerate(textos):
        datos["builderInputComponent" + (str(i) if i else "")] = {"es": t} if idioma else t
    for campo, url, path in documentos:
        datos[campo] = {"id": "img-x", "path": path, "type": "application/octet-stream",
                        "image": url.split(".es", 1)[1] if ".es/" in url else url, "fromLink": True}
    return {"id": 1, "uuid": "u", "dynamic_entity_id": 75, "data": datos}

L = "https://www.leganes.org"
LEG_JULIO = f"{L}/documents/113177/417685/Informe_menores_julio_2026.xlsx/c62bff07?t=1790159490114"
LEG_JULIO_AGOSTO = f"{L}/documents/113177/250601/Informe+julio+y+agosto+menores.xlsx/7b9d53f2?t=1774353904774"
LEG_2015 = f"{L}/documents/113177/250360/0_60474_1.csv/400e0946?t=1774353945469"
LEG_PDF = f"{L}/documents/113177/250360/0_53439_1.pdf/32700a77?t=1774353943302"
LEG_AGOSTO = f"{L}/documents/131847/231195/Informe_menores_agosto_2026.xlsx/d1f5265f?t=1790159511328"

SC = "https://transparencia.santacruzdetenerife.es/download/"
SC_2024 = SC + "CONTRATOS_MENORES_2024_CSV.csv"
SC_RESUMEN = SC + "Resumen_menores_2024_CSV.csv"
SC_PDF = SC + "CONTRATOS_MENORES_2024.pdf"

P = "https://www.palma.es"
PAL_3T26 = f"{P}/documents/39028/19784129/Contractes+menors+3r+trim+2026.xlsx+%28108+KB%29.xlsx/c753d5b3?t=1792741767221"
PAL_3T26_PDF = f"{P}/documents/39028/19784129/Contractes+menors+3r+trim+2026.pdf+%28419+KB%29.pdf/6b9d0cb9?t=1792741768"
PAL_2T25 = f"{P}/documents/39048/18116062/Contractes+menors+2on+TRIM+2025.xlsx/7311187d?t=1761048831562"
PAL_2T26 = f"{P}/documents/39028/19784129/Contractes+menors+2n+trim+2026.xlsx+%28112+KB%29.xlsx/7febd2d9?t=1792741771917"
PAL_3T19 = f"{P}/documents/39048/11934097/Contratos+menores+3er+trim.+2019+%28excel%29.xls/2070163b?t=1678790110914"
PAL_SIN = f"{P}/documents/39048/11934097/0_144892_1.xls/e7ee2955?t=1678786108185"
PAL_2014 = f"{P}/documents/39048/11934097/Contratos+menores+2on+trim.2014.pdf/dfe5cf10?t=1678786098462"
PAL_RETRIBUCIONES = f"{P}/documents/39028/12041063/0_92180_1.pdf/fa04755e?t=1677665562204"

MAL = "https://datosabiertos.malaga.eu/recursos/presidencia/"
COR = "https://datosabiertos.cordoba.es/dataset/x/resource/"


def _a(href, texto):
    return f'<a target="_blank" href="{href}" class="link-icon w-100" download> <i class="fa"></i> {texto} </a>'


def pagina_valladolid(enlaces):
    return ("<html><body>" + "".join(_a(h, t) for h, t in enlaces) + "</body></html>").encode("utf-8")


AYTO_OOAA = "Ayuntamiento y Organismos Autónomos"
REG_FUE_2026 = registro_portal("2026-08-25", ["2026", "2º Trimestre 2026", AYTO_OOAA, AYTO_OOAA],
                               [("documentUploadComponent1", FUE_2026, "Contratos-menores-AYTO-Y-OO.AA_.-2T-2026.xls")])
REG_FUE_NG = registro_portal("2025-12-31", ["2025", "Información complementaria financiación UE-Next Generation 2021-2025",
                                            AYTO_OOAA], [("documentUploadComponent1", FUE_NG, "NEXT-GENERATION-2021-2025-AYTO.xlsx")])
REG_FUE_2019 = registro_portal("2019-05-23", ["2019", "1er Trimestre 2019 – Ayuntamiento"],
                               [("documentUploadComponent1", FUE_2019, "AYTO-1T-2019.ods")])
REGISTROS_FUENLABRADA = [REG_FUE_2026, REG_FUE_NG, REG_FUE_2019]

ENLACES_LEGANES = [(LEG_AGOSTO, "Menores agosto 2026"), (LEG_JULIO, "Menores julio 2026"),
                   (LEG_JULIO_AGOSTO, "Menores julio y agosto 2024"), (LEG_PDF, "Menores Septiembre 2023"),
                   (LEG_PDF, "09 Menores Septiembre 2016"), (LEG_2015, "Listado Contratos Menores 2015")]


def pagina_leganes(enlaces):
    return ('<html><body><div class="d-flex flex-wrap">'
            + "".join(_a(url.replace(L, ""), texto) for url, texto in enlaces)
            + '</div><a href="/web/transparencia/buscador">Buscador</a></body></html>').encode("utf-8")


ENLACES_PALMA = [(PAL_3T26, "Contractes menors 3r trim 2026.xlsx (108 KB)"),
                 (PAL_3T26_PDF, "Contractes menors 3r trim 2026.pdf (419 KB)"),
                 (PAL_2T26, "Contractes menors 2n trim 2026.xlsx (112 KB)"),
                 (PAL_2T25, "Contractes menors 2on TRIM 2025.xlsx"),
                 (PAL_3T19, "Contratos menores 3er trim. 2019 (excel)"), (PAL_SIN, "0_144892_1.xls"),
                 (PAL_2014, "Contratos menores 2on trim.2014")]


def pagina_palma(enlaces, bloque=True):
    """Página de Palma: el menú del sitio (enlaza las retribuciones, también en /documents/) y el
    bloque «Documentos» con la relación trimestral, como la real."""
    menu = f'<nav><a class="nav-link" href="{PAL_RETRIBUCIONES}" title="Ir a Retribuciones">Retribuciones</a></nav>'
    documentos = "".join(f'<a href="{url.replace(P, "")}">\n    {texto}\n</a>' for url, texto in enlaces)
    cuerpo = (f'<div class="content_wrapper_documents"><h3 class="title_content">Documentos </h3>{documentos}'
              '</div><p>Fecha última modificación: 23 de octubre de 2026</p></section>') if bloque else documentos
    return f"<html><body>{menu}<section>{cuerpo}<section><a href=\"/documents/1/2/x.pdf/u\">x</a></section>" \
           "</body></html>".encode("utf-8")


def _palma(trimestre, anio, cabecera=("Data", "Import", "EMPRESA ADJUDICATÀRIA", "OBJECTE CONTRACTE")):
    """XLSX de Palma: una hoja con las cuatro columnas (nombres inventados)."""
    return _xlsx({f"Ct Menors {trimestre}T {anio}": [list(cabecera),
                  [datetime(anio, 3 * trimestre - 2, 1), 363, "EMPRESA INVENTADA, SL", "Servei de prova"],
                  [datetime(anio, 3 * trimestre - 1, 15), 4912.6, "ALTRA EMPRESA, SA",
                   "CM SERVEI EXP: GP 15/26 - MEGABANNER"]]})


def _recurso_ckan(nombre, formato, url, identificador="r"):
    return {"id": identificador, "name": nombre, "format": formato, "url": url}


def paquetes_malaga():
    return [
        {"id": "1", "name": "contratos-menores-2o-trimestre-2026-ayuntamiento-de-malaga",
         "title": "Contratos Menores 2o Trimestre 2026 - Ayuntamiento de Málaga", "resources": [
             _recurso_ckan("pdf", "PDF", MAL + "contratacion2026/2TRMENORES.pdf"),
             _recurso_ckan("xlsx", "XLSX", MAL + "contratacion2026/2TRMENORES.xlsx"),
             _recurso_ckan("ods", "ODS", MAL + "contratacion2026/2TRMENORES.ods")]},
        {"id": "2", "name": "contratos-menores-4-trimestre-2016-cemi",
         "title": "Contratos menores 4 trimestre 2016 - CEMI", "resources": [
             _recurso_ckan("pdf", "PDF", MAL + "cemicontratacion2016/CONTRATOS_MENORES_4TRIMESTRE_2016.pdf"),
             _recurso_ckan("xls", "XLS", MAL + "cemicontratacion2016/CONTRATOS_MENORES_4TRIMESTRE_2016.xls")]},
        {"id": "3", "name": "contratos-menores-3-trimestre-2016-ayuntamiento-de-malaga",
         "title": "Contratos menores 3 trimestre 2016 - Ayuntamiento de Málaga", "resources": [
             _recurso_ckan("pdf", "PDF", MAL + "contratacion2016/CONTRATOS_MENORES_3TRIMESTRE_2016.pdf")]},
        {"id": "4", "name": "informacion-sig-mapa-estrategico-de-ruido-de-malaga-zonas-tranquilas-indice-lnoche",
         "title": "Información SIG Mapa Estratégico de Ruido de Málaga - Zonas tranquilas Índice Lnoche",
         "resources": [_recurso_ckan("csv", "CSV", MAL + "ruido/lnoche.csv")]},
    ]


def paquetes_cordoba():
    return [
        {"id": "1", "name": "contratacion-administrativa-contratos-menores",
         "title": "Contratación administrativa - Contratos menores", "resources": [
             _recurso_ckan("AYUNCORDOBA_2025_CONTRATOS_MENORES_4T", "PDF",
                           COR + "a/download/ayuncordoba_2025_contratos_menores_4t.pdf"),
             _recurso_ckan("AYUNCORDOBA_2024_CONTRATOS_MENORES_3T", "PDF",
                           COR + "b/download/ayuncordoba_2024_contratos_menores_3t.pdf"),
             _recurso_ckan("AYUNCORDOBA_2024_CONTRATOS_MENORES_3T", "XLS",
                           COR + "c/download/ayuncordoba_2024_contratos_menores_3t.ods")]},
        {"id": "2", "name": "contratos-menores", "title": "Contratos menores", "resources": [
            _recurso_ckan("Contratos menores (VISUALIZACIÓN)", "CSV", COR + "d/download/contratos_menores_2020.csv")]},
        {"id": "3", "name": "jgl-acuerdos-2021",
         "title": "Junta de Gobierno Local del Ayuntamiento de Córdoba - Acuerdos 2021", "resources": [
             _recurso_ckan("a.-jgl-n-744-21.-toma-conoc.-contratos-menores", "PDF", COR + "e/download/jgl.pdf")]},
    ]


class FakeResponse:
    def __init__(self, status=200, body=b"", json_data=None):
        self.status_code = status
        self._body = body
        self._json = json_data
        self.headers = {}

    def json(self):
        return self._json if self._json is not None else json.loads(self._body.decode("utf-8"))

    @property
    def text(self):
        return self._body.decode("utf-8", "replace")

    def iter_content(self, chunk_size=8192):
        yield self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakePortal:
    """urls: url completa -> bytes | código HTTP; ckan: url de package_search ->
    lista de paquetes | código HTTP."""

    def __init__(self):
        self.urls = {}
        self.ckan = {}
        self.api = {}            # url de la API de la plataforma de transparencia -> registros | código HTTP
        self.llamadas = []

    def get(self, url, params=None, headers=None, timeout=None, stream=False):
        self.llamadas.append((url, dict(params or {})))
        if url in self.ckan:
            paquetes = self.ckan[url]
            if isinstance(paquetes, int):
                return FakeResponse(status=paquetes)
            ini, n = int(params["start"]), int(params["rows"])
            return FakeResponse(json_data={"success": True, "result": {"count": len(paquetes),
                                                                       "results": paquetes[ini:ini + n]}})
        if url in self.api:
            registros = self.api[url]
            if isinstance(registros, int):
                return FakeResponse(status=registros)
            pagina, n = int(params["page"]), int(params["per_page"])
            assert params["dynamic_entity_uuid"] == M.ENTIDAD_MENORES_PORTAL
            return FakeResponse(json_data={"data": registros[(pagina - 1) * n:pagina * n],
                                           "meta": {"current_page": pagina, "per_page": n, "total": len(registros),
                                                    "last_page": max(1, -(-len(registros) // n))}})
        cuerpo = self.urls.get(url, 404)
        if isinstance(cuerpo, int):
            return FakeResponse(status=cuerpo, body=b"<html><body>Not Found</body></html>")
        return FakeResponse(body=cuerpo)

    def pedidas(self, url):
        return sum(1 for u, _ in self.llamadas if u == url)

    def pedidas_de(self, prefijo):
        return [u for u, _ in self.llamadas if u.startswith(prefijo)]


def _publicar_todo(portal):
    portal.urls[M.URL_GIJON] = _gijon(REG_A, REG_B, REG_C)
    for anio in range(M.VIGO_DESDE, ANIO + 1):
        portal.urls[M.URL_VIGO.format(aa=f"{anio % 100:02d}")] = VIGO_2019 if anio == 2019 else _vigo(anio)
    portal.urls["https://datos.vigo.org/data/sector-publico/contratos-menores-2018.csv"] = _vigo(2018)
    portal.ckan[M.URL_CKAN_VIGO] = [{"id": "v", "name": "contratos_menores-18", "title": "Contratos menores do 2018",
                                     "resources": [
                                         _recurso_ckan("csv", "CSV", "https://datos.vigo.org/data/sector-publico/"
                                                                     "contratos-menores-2018.csv"),
                                         _recurso_ckan("csv", "CSV", M.URL_VIGO.format(aa="25"))]}]
    portal.urls[M.URL_VALLADOLID] = pagina_valladolid(
        [(f"{RUTA_VLL}/ano-2024", "Año 2024"), (f"{RUTA_VLL}/ano-2025", "Año 2025"),
         (f"{RUTA_VLL}.nodos,10,10", "Siguiente")])
    portal.urls[f"{V}{RUTA_VLL}/ano-2024"] = pagina_valladolid([(VLL_2024.replace(V, ""), "xlsx")])
    portal.urls[f"{V}{RUTA_VLL}/ano-2025"] = pagina_valladolid(
        [(f"{RUTA_VLL}/ano-2025", "Año 2025"), (f"{RUTA_VLL}/ano-2025/ayuntamiento-valladolid", "Ayuntamiento"),
         (f"{RUTA_VLL}/ano-2025/fundacion-municipal-deportes", "FMD")])
    portal.urls[f"{V}{RUTA_VLL}/ano-2025/ayuntamiento-valladolid"] = pagina_valladolid(
        [(VLL_1T.replace(V, ""), "xlsx"), (VLL_3T.replace(V, ""), "xlsx")])
    portal.urls[f"{V}{RUTA_VLL}/ano-2025/fundacion-municipal-deportes"] = pagina_valladolid(
        [(VLL_PDF.replace(V, ""), "pdf")])
    portal.urls[VLL_1T] = portal.urls[VLL_3T] = _valladolid(2025)
    portal.urls[VLL_2024] = _valladolid(2024)
    portal.urls[VLL_PDF] = b"%PDF-1.5"
    portal.api[API_FUE] = list(REGISTROS_FUENLABRADA)
    portal.urls[FUE_2026] = _fuenlabrada_xlsx()
    portal.urls[FUE_NG] = _xlsx({"2021": [["Num. Expe.", "Importe"], ["2021/001072", 15125]]})
    portal.urls[FUE_2019] = FUENLABRADA_ODS
    portal.urls[M.URL_LEGANES] = pagina_leganes(ENLACES_LEGANES)
    portal.urls[LEG_JULIO] = _leganes("JULIO", 2026)
    portal.urls[LEG_JULIO_AGOSTO] = _leganes("JULIO Y AGOSTO", 2024)
    portal.urls[LEG_2015] = LEGANES_2015
    portal.urls[LEG_PDF] = b"%PDF-1.5"
    portal.urls[LEG_AGOSTO] = b"<!DOCTYPE html><html><head><title>Home - Ayuntamiento de Legan\xc3\xa9s</title></html>"
    portal.ckan[M.URL_CKAN_MALAGA] = paquetes_malaga()
    portal.urls[MAL + "contratacion2026/2TRMENORES.xlsx"] = _xlsx({"Informe de Contratos": [
        ["AYUNTAMIENTO DE MÁLAGA"], ["LISTADO CONTRATOS"],
        ["Nº de contrato", "Objeto del contrato", "Importe adjudicación  (IVA incluido)", "CIF", "Adjudicatario"],
        ["2026000024/MEN/AYTO/SERV", "OBJETO DEL CONTRATO _x000D_\nBiblioparque en parques infantiles", "1.050,00 €",
         "G93338226", "ASOCIACION CULTURAMA"]]})
    portal.urls[MAL + "cemicontratacion2016/CONTRATOS_MENORES_4TRIMESTRE_2016.xls"] = _xlsx({"Hoja1": [
        ["CONTRATOS MENORES TRAMITADOS  POR EL CENTRO MUNICIPAL DE INFORMÁTICA  EN EL CUARTO TRIMESTRE 2016"],
        ["EXPTE", "DESCRIPCION", "TOTAL", "TERCERO"],
        [62, "Seguros anuales vehículos R. Kangoo 4x4 1025DBF", 1549.71, "Axa Seguros Generales, S.A."]]})
    portal.ckan[M.URL_CKAN_CORDOBA] = paquetes_cordoba()
    portal.urls[COR + "c/download/ayuncordoba_2024_contratos_menores_3t.ods"] = CORDOBA_ODS
    portal.urls[COR + "d/download/contratos_menores_2020.csv"] = CORDOBA_CSV
    portal.api[API_SC] = [
        registro_portal("2025-12-31", ["2025", "Contratos menores 2025"],
                        [("documentUploadComponent3", SC + "CONTRATACION_PLAN_ANUAL_2026.pdf", "CONTRATACION_PLAN_ANUAL_2026.pdf")],
                        idioma=False),
        registro_portal("2024-12-31", ["2024", "Contratos menores 2024"],
                        [("documentUploadComponent1", SC_2024, "CONTRATOS_MENORES_2024_CSV.csv"),
                         ("documentUploadComponent2", SC_RESUMEN, "Resumen_menores_2024_CSV.csv"),
                         ("documentUploadComponent3", SC_PDF, "CONTRATOS_MENORES_2024.pdf")], idioma=False)]
    portal.urls[SC_2024] = SANTA_CRUZ_2024
    portal.urls[SC_RESUMEN] = b"NUMERO DE CONTRATOS MENORES EN EL EJERCICIO 2024;;;;;;;;;1.267\r\n"
    portal.urls[M.URL_PALMA] = pagina_palma(ENLACES_PALMA)
    portal.urls[PAL_3T26] = _palma(3, 2026)
    portal.urls[PAL_2T26] = _palma(2, 2026)
    portal.urls[PAL_2T25] = _palma(2, 2025)
    portal.urls[PAL_3T19] = _palma(3, 2019, cabecera=("DATA", "IMPORT", "EMPRESA ADJUDICATÀRIA", "OBJECTE CONTRACTE"))
    portal.urls[PAL_SIN] = _palma(3, 2021)
    portal.urls[PAL_3T26_PDF] = portal.urls[PAL_2014] = portal.urls[PAL_RETRIBUCIONES] = b"%PDF-1.5"


@pytest.fixture
def portal(monkeypatch):
    fake = FakePortal()
    monkeypatch.setattr(requests, "get", fake.get)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    _publicar_todo(fake)
    return fake


def _ejecutar(salida, *args):
    return M.main(["--salida", str(salida), *args])


def _parquet(salida, municipio):
    return pd.read_parquet(salida / f"{municipio}_menores.parquet")


def _log(salida):
    return (salida / "raw" / "descarga_log.txt").read_text(encoding="utf-8")


def _manifiesto(salida):
    return json.loads((salida / "raw" / "_manifiesto.json").read_text(encoding="utf-8"))


def _v(serie):
    return [None if pd.isna(v) else v for v in serie]


# ---------------------------------------------------------------------------
# Un municipio cada vez: lo que se lee y cómo
# ---------------------------------------------------------------------------

def test_gijon_json_con_los_numeros_tal_cual(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "gijon") == 0

    tabla = pq.read_table(tmp_path / "gijon_menores.parquet")
    assert all(pa.types.is_string(f.type) for f in tabla.schema if f.name != "_en_ultima_descarga")
    df = tabla.to_pandas()
    assert list(df.columns[:3]) == ["codigo_contrato", "lote", "numero_expediente"]
    assert "organo_de_contrataciÓn" in df.columns            # nombres tal como vienen
    assert df["presupuesto_base_de_licitaciÓn"].tolist() == ["49,59", "169,4", "17847,5"]
    assert df["precio_de_adjudicaciÓn"].tolist() == ["60", "169,4", "15427,5"]
    assert df["valor_estimado_sin_iva"].tolist() == ["0", "140", "14750.50"]   # no pasa por float
    assert _v(df["lote"]) == [None] * 3 and set(df["duraciÓn_del_contrato"]) == {" "}
    assert df["cif_adjudicatario"].tolist() == ["**35**63**", "0***882***", "A28242808"]
    assert df["_anio"].tolist() == ["2018", "2024", "2026"]                    # columna ejercicio
    assert set(df["_municipio"]) == {"Gijón"} and set(df["_codigo_ine"]) == {"33024"}
    assert set(df["_fuente"]) == {M.URL_GIJON} and df["_en_ultima_descarga"].all()
    raw = tmp_path / "raw" / "gijon" / "contratos_menores_adjudicados.json"
    assert raw.read_bytes() == _gijon(REG_A, REG_B, REG_C)                    # original tal cual
    assert portal.pedidas_de("https://www.valladolid") == []                  # solo el municipio pedido


def test_gijon_numeros_sin_cero_inicial(portal, tmp_path):
    """Desde el 11-dic-2026 el JSON de Gijón trae «"importe_del_iva" : .46» (no es JSON válido): se lee con el cero
    puesto y un aviso; lo que va dentro de las cadenas no se toca. Registro real de la versión del 18-dic (FMCEUP)."""
    real = ('{"codigo_contrato" : "02.DIRECCIONFMCEUPMEN2019000001","lote" : "","numero_expediente" : "1/2019",'
            '"objeto_del_contrato" : "Pilas: .5 y -.5 voltios","ejercicio" : 2019,"presupuesto_base_de_licitaciÓn" : 5.01,'
            '"valor_estimado_sin_iva" : 0,"precio_de_adjudicaciÓn" : 5.01,"importe_del_iva" : .46,"concurrencia" : -.5}')
    portal.urls[M.URL_GIJON] = _gijon(REG_A, real)
    assert _ejecutar(tmp_path, "--municipio", "gijon") == 0
    df = _parquet(tmp_path, "gijon")
    fila = df[df["codigo_contrato"] == "02.DIRECCIONFMCEUPMEN2019000001"].iloc[0]
    assert (fila["importe_del_iva"], fila["concurrencia"]) == ("0.46", "-0.5")
    assert fila["objeto_del_contrato"] == "Pilas: .5 y -.5 voltios"            # dentro de la cadena, tal cual
    assert fila["precio_de_adjudicaciÓn"] == "5.01" and len(df) == 2
    assert "contratos_menores_adjudicados.json: 2 números sin cero inicial" in _log(tmp_path)
    raw = tmp_path / "raw" / "gijon" / "contratos_menores_adjudicados.json"
    assert raw.read_bytes() == _gijon(REG_A, real)                             # el original, sin tocar


def test_json_numeros_sin_cero_solo_fuera_de_las_cadenas():
    texto, n = M._json_numeros_sin_cero('{"a" : .46, "b": [-.5, .7], "c": "x: .5 \\" .9", "d": 1.5}')
    assert n == 3 and json.loads(texto) == {"a": 0.46, "b": [-0.5, 0.7], "c": 'x: .5 " .9', "d": 1.5}
    assert M._cargar_json('{"a": 1}') == ({"a": "1"}, 0)
    with pytest.raises(json.JSONDecodeError):
        M._cargar_json('{"a": }')


def test_vigo_csv_anual_ckan_y_anios_no_publicados(portal, tmp_path):
    del portal.urls[M.URL_VIGO.format(aa=f"{ANIO % 100:02d}")]               # año en curso sin publicar
    assert _ejecutar(tmp_path, "--municipio", "vigo") == 0

    for anio in range(M.VIGO_DESDE, ANIO + 1):
        assert portal.pedidas(M.URL_VIGO.format(aa=f"{anio % 100:02d}")) == 1
    assert portal.pedidas(M.URL_VIGO.format(aa="25")) == 1                    # el CKAN no la duplica
    df = _parquet(tmp_path, "vigo")
    d19 = df[df["_anio"] == "2019"]
    assert len(d19) == 3 and d19["expediente"].isna().all()                  # 2019 no trae expediente
    assert d19["asunto"].iloc[1] == "CONTRATO MENOR DE SUBMINISTRO\nPAPELETAS ELECCIONES LOCALESD"
    assert d19["asunto"].iloc[2].endswith('DA REVISTA "A MOVIDA"')
    assert d19["importe"].tolist() == ["4513.0", "13157.3", "1452.0"]          # tal cual, sin convertir
    assert df.loc[df["_anio"] == "2025", "expediente"].tolist() == ["21362/77"]
    assert df.loc[df["_anio"] == "2018", "_archivo_origen"].tolist() == ["vigo/contratos-menores-2018.csv"]
    log = _log(tmp_path)
    assert f"vigo: {ANIO}" in log and "4 registros en 5 líneas" in log


def test_vigo_catalogo_ckan_caido_no_impide_la_descarga(portal, tmp_path):
    portal.ckan[M.URL_CKAN_VIGO] = 503
    assert _ejecutar(tmp_path, "--municipio", "vigo") == 0
    assert len(portal.pedidas_de(M.URL_CKAN_VIGO)) == M.INTENTOS_OPCIONAL == 2   # opcional: no espera minutos
    assert len(_parquet(tmp_path, "vigo")) == 3 + (ANIO - 2019)                  # las URL conocidas
    assert "vigo: catálogo CKAN" in _log(tmp_path)


def test_vigo_anio_confirmado_que_no_esta_es_un_error(portal, tmp_path):
    del portal.urls[M.URL_VIGO.format(aa="21")]
    assert _ejecutar(tmp_path, "--municipio", "vigo") == 1
    assert "vigo 2021: año publicado según las fuentes" in _log(tmp_path)


def test_valladolid_solo_hojas_de_operaciones_y_trimestres_acumulados(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "valladolid") == 0

    df = _parquet(tmp_path, "valladolid")
    assert len(df) == 6 and set(df["_hoja"]) == {"OPERACIONES SICALWIN"}      # 2 operaciones x 3 ficheros
    assert "TERCEROS" not in df.columns and "01. Alcaldía" not in df.columns
    assert list(df.columns[:len(CABECERA_SICALWIN)]) == CABECERA_SICALWIN
    por_fichero = df.groupby("_archivo_origen")[["_anio", "_trimestre"]].first()
    assert por_fichero.to_dict("index") == {
        "valladolid/2024/1051832-CONTRATACION EJERCICIO 2024 AYUNTAMIENTO VALLADOLID.xlsx":
            {"_anio": "2024", "_trimestre": "1-4"},
        "valladolid/2025/1067400-CONTRATACION PRIMER TRIMESTE EJERCICIO 2025 AYUNTAMIENTO VALLADOLID.xlsx":
            {"_anio": "2025", "_trimestre": "1"},
        "valladolid/2025/1135791-CONTRATACION PRIMER,SEGUNDO Y TERCER TRIMES EJERCICIO 2025 AYUNTAMIENTO "
        "VALLADOLID.xlsx": {"_anio": "2025", "_trimestre": "1-3"}}
    fila = df[df["_anio"] == "2025"].iloc[1]
    assert (fila["Nº Operación"], fila["Fecha"], fila["Importe"]) == ("220250005020", "2025-03-21", "726.5")
    assert portal.pedidas(VLL_PDF) == 0                                       # el PDF no se baja
    inventario = json.loads((tmp_path / "raw" / "valladolid" / "_inventario.json").read_text(encoding="utf-8"))
    assert [(r["url"], r["estructurado"], r["motivo"]) for r in inventario if r["formato"] == "pdf"] == [
        (VLL_PDF, False, "PDF")]
    log = _log(tmp_path)
    assert "no se cargan 2 hojas de resumen o auxiliares" in log
    assert "Hoja1 (2 filas, sin fila de cabecera), MENOR-AREA (3 filas)" in log   # la lista de códigos, no se carga
    assert "[Hoja1]: sin fila de cabecera" not in log                             # no parece de los registros
    assert "valladolid: 1 ficheros (PDF: 1)" in log


def test_fuenlabrada_listado_paginado_titulos_y_ods(portal, tmp_path, monkeypatch):
    monkeypatch.setattr(M, "POR_PAGINA_PORTAL", 2)
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0

    assert [p["page"] for u, p in portal.llamadas if u == API_FUE] == [1, 2]   # hasta meta.last_page
    assert portal.pedidas(FUE_NG) == 1
    assert sorted(_manifiesto(tmp_path)) == ["fuenlabrada/2019/AYTO-1T-2019.ods",       # el nombre del fichero subido
                                             "fuenlabrada/2021-2025/NEXT-GENERATION-2021-2025-AYTO.xlsx",
                                             "fuenlabrada/2026/Contratos-menores-AYTO-Y-OO.AA_.-2T-2026.xls"]
    df = _parquet(tmp_path, "fuenlabrada")
    assert df["_archivo_origen"].str.contains("NEXT-GENERATION").sum() == 1
    ayto = df[df["_hoja"] == "Menores_ayto_2trim_2026"]
    assert _v(ayto["Num. Expe."]) == ["2026/MSV/000911", None]
    assert _v(ayto["Adjudicatario"])[1] == "Total A VALLEKAS EDICIONES MUSICALES S. L    "   # subtotal
    assert set(ayto["_titulo_tabla"]) == {"CONTRATOS MENORES. AYUNTAMIENTO DE FUENLABRADA\nSEGUNDO TRIMESTRE DE 2026"}
    assert set(ayto["_titulo"]) == {"2º Trimestre 2026"}
    assert (ayto["_anio"].iloc[0], ayto["_trimestre"].iloc[0]) == ("2026", "2")
    ng = df[df["_archivo_origen"].str.contains("NEXT-GENERATION")]
    assert ng["_anio"].tolist() == ["2021-2025"] and ng["_trimestre"].isna().all()
    # ODS: párrafos con salto de línea, <text:s>, fecha, números y celdas combinadas
    ods = df[df["_archivo_origen"] == "fuenlabrada/2019/AYTO-1T-2019.ods"]
    assert ods["Num. Expe."].tolist() == ["2019/000001", "2018/002872"]
    assert ods["Título"].iloc[0] == ("Taller de Pintacaras + Talleres de Circo\n"
                                     "Cabalgata Parque Miraflores. 5 de enero de 2019")
    assert ods["Fecha Aprobación"].tolist() == ["2019-01-11", "2019-01-11"]
    assert _v(ods["Importe"]) == ["605", None] and ods["Num. Licitadores"].tolist() == ["1", "1"]
    assert ods["Plazo Ejec."].tolist() == ["1 día", "15 días"]
    assert ods["Adjudicatario"].tolist() == ["ASOCIACION DE KOLORES", "INCIPRESA  S.A"]
    assert set(ods["_titulo_tabla"]) == {"AYUNTAMIENTO DE FUENLABRADA"}
    assert (ods["_anio"].iloc[0], ods["_trimestre"].iloc[0]) == ("2019", "1")
    assert "hojas sin filas de datos: OTAF 4ºTR 2018 (NINGÚN  CONTRATO" in _log(tmp_path)


def test_leganes_periodo_del_texto_del_enlace_y_enlace_roto(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1                # agosto 2026 da la portada

    df = _parquet(tmp_path, "leganes")
    julio = df[df["_titulo"] == "Menores julio 2026"]
    assert (julio["_anio"].iloc[0], julio["_mes"].iloc[0]) == ("2026", "07")
    assert julio["NIF\t"].tolist() == ["B82281395", "47542054L"]            # cabecera con tabulador
    assert "ENTIDAD: Junta de Gobierno del Ayuntamiento de Leganés" in julio["_titulo_tabla"].iloc[0]
    assert set(df.loc[df["_titulo"] == "Menores julio y agosto 2024", "_mes"]) == {"07-08"}
    d15 = df[df["_anio"] == "2015"]
    assert d15["Importe Total Presup.Licit."].tolist() == ["18.000,00 €", "1.700,00 €"]      # cp1252
    assert d15["Titulo Expediente"].iloc[1] == 'Teatro Inf "La fábrica juguetes defect"-10ene14'
    assert d15["_archivo_origen"].tolist() == ["leganes/2015/0_60474_1.csv"] * 2
    assert portal.pedidas(LEG_PDF) == 0
    log = _log(tmp_path)
    assert "leganes/2026/Informe_menores_agosto_2026.xlsx: la respuesta es HTML" in log
    assert "se enlaza como 'Menores Septiembre 2023' y como '09 Menores Septiembre 2016'" in log
    assert not (tmp_path / "raw" / "leganes" / "2026" / "Informe_menores_agosto_2026.xlsx").exists()


def test_leganes_url_nueva_del_mismo_fichero_es_una_version_nueva(portal, tmp_path):
    del portal.urls[LEG_AGOSTO]
    portal.urls[M.URL_LEGANES] = pagina_leganes([(LEG_JULIO_AGOSTO, "Menores julio y agosto 2024")])
    _ejecutar(tmp_path, "--municipio", "leganes")
    SLEEP_REAL(1.1)
    nueva = LEG_JULIO_AGOSTO.replace("t=1774353904774", "t=1790000000000")   # Liferay: otra ?t=
    portal.urls[M.URL_LEGANES] = pagina_leganes([(nueva, "Menores julio y agosto 2024")])
    portal.urls[nueva] = _leganes("JULIO Y AGOSTO (corregido)", 2024)
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0               # 2024 es año cerrado

    assert portal.pedidas(nueva) == 1
    raw = tmp_path / "raw" / "leganes" / "2024" / "Informe+julio+y+agosto+menores.xlsx"
    assert len(M.versiones(raw)) == 2
    assert _manifiesto(tmp_path)["leganes/2024/Informe+julio+y+agosto+menores.xlsx"]["url"] == nueva
    df = _parquet(tmp_path, "leganes")
    assert len(df) == 2 and df["_en_ultima_descarga"].all()                 # mismas filas: no se duplican


def test_cada_url_conserva_su_ruta_local(portal, tmp_path):
    """Una URL ya descargada sigue en su ruta aunque cambie el texto del enlace
    (y con él el periodo), y un fichero nuevo con el mismo nombre que se enlaza
    antes no la ocupa: lleva un hash de su URL."""
    rel = "leganes/2024/Informe+julio+y+agosto+menores.xlsx"
    portal.urls[M.URL_LEGANES] = pagina_leganes([(LEG_JULIO_AGOSTO, "Menores julio y agosto 2024")])
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0
    SLEEP_REAL(1.1)
    otro = f"{L}/documents/113177/999999/Informe+julio+y+agosto+menores.xlsx/aa11?t=1"
    portal.urls[otro] = _leganes("JULIO Y AGOSTO (OO.AA.)", 2024)
    portal.urls[M.URL_LEGANES] = pagina_leganes([(otro, "Menores julio y agosto 2024 OO.AA."),
                                                 (LEG_JULIO_AGOSTO, "Menores julio y agosto")])   # sin año
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0

    manifiesto = _manifiesto(tmp_path)
    assert manifiesto[rel]["url"] == LEG_JULIO_AGOSTO and manifiesto[rel]["publicado"]
    [nuevo] = [r for r in manifiesto if r != rel]
    assert nuevo.startswith("leganes/2024/Informe+julio+y+agosto+menores__") and manifiesto[nuevo]["url"] == otro
    df = _parquet(tmp_path, "leganes")
    assert len(df) == 4 and df["_en_ultima_descarga"].all()                 # nada duplicado ni retirado


def test_malaga_ckan_formato_preferido_y_periodo_del_titulo(portal, tmp_path, monkeypatch):
    monkeypatch.setattr(M, "FILAS_CKAN", 1)
    assert _ejecutar(tmp_path, "--municipio", "malaga") == 0

    assert len(portal.pedidas_de(M.URL_CKAN_MALAGA)) == 4                     # paginado
    assert portal.pedidas(MAL + "contratacion2026/2TRMENORES.xlsx") == 1
    for url in ["contratacion2026/2TRMENORES.pdf", "contratacion2026/2TRMENORES.ods", "ruido/lnoche.csv",
                "cemicontratacion2016/CONTRATOS_MENORES_4TRIMESTRE_2016.pdf"]:
        assert portal.pedidas(MAL + url) == 0
    df = _parquet(tmp_path, "malaga")
    ayto = df[df["_titulo"] == "Contratos Menores 2o Trimestre 2026 - Ayuntamiento de Málaga"]
    assert (ayto["_anio"].iloc[0], ayto["_trimestre"].iloc[0]) == ("2026", "2")
    assert ayto["Objeto del contrato"].iloc[0] == "OBJETO DEL CONTRATO \r\nBiblioparque en parques infantiles"
    assert ayto["_titulo_tabla"].iloc[0] == "AYUNTAMIENTO DE MÁLAGA | LISTADO CONTRATOS"
    cemi = df[df["_titulo"] == "Contratos menores 4 trimestre 2016 - CEMI"]
    assert cemi[["EXPTE", "TOTAL", "_anio", "_trimestre"]].values.tolist() == [["62", "1549.71", "2016", "4"]]
    log = _log(tmp_path)
    assert ("malaga: 4 ficheros (PDF: 1, mismo fichero en ODS (se baja el XLSX): 1, mismo fichero en PDF "
            "(se baja el XLS): 1, mismo fichero en PDF (se baja el XLSX): 1)") in log


def test_cordoba_ckan_grupos_por_nombre_de_recurso(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "cordoba") == 0

    df = _parquet(tmp_path, "cordoba")
    ods = df[df["_archivo_origen"].str.endswith(".ods")]                     # declarado XLS: se lee como ODS
    assert ods[["NIF", "Importe licitación sin IVA", "Importe de adjudicac.", "_anio", "_trimestre"]].values.tolist() == [
        ["B19665173", "13112.04", "12213.87", "2024", "3"]]
    assert ods["Duración"].iloc[0] == "26 de junio al  18 de agosto"
    csv_ = df[df["_archivo_origen"] == "cordoba/contratos-menores/contratos_menores_2020.csv"]
    assert csv_["ImporteLicitacionSinIVA"].tolist() == ["14999,17"]
    assert csv_["_anio"].isna().all()               # el nombre dice 2020 pero el recurso no trae año
    assert portal.pedidas_de(COR + "a/") == portal.pedidas_de(COR + "b/") == portal.pedidas_de(COR + "e/") == []
    assert "cordoba: 2 ficheros (PDF: 1, mismo fichero en PDF (se baja el ODS): 1); años 2024-2025" in _log(tmp_path)


def test_santa_cruz_csv_con_fila_de_titulo(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "santa_cruz_tenerife") == 0

    df = _parquet(tmp_path, "santa_cruz_tenerife")
    assert list(df.columns[:4]) == ["CONTRATO", "EXPEDIENTE", "FECHA ALTA", "UNIDAD DE CONTRATACIÓN"]
    assert "Unnamed: 12" not in df.columns                                   # separador final vacío
    assert df["IMPORTE DE ADJUDICACION"].tolist() == ["2380,75", "6067,51"]
    assert set(df["_titulo_tabla"]) == {"LISTADO DE CONTRATOS ENTRE EL 01/01/2024 Y EL 31/12/2024"}
    assert set(df["_anio"]) == {"2024"} and set(df["_codigo_ine"]) == {"38038"}
    assert portal.pedidas(SC_RESUMEN) == portal.pedidas(SC_PDF) == 0
    assert "santa_cruz_tenerife: 2 ficheros (PDF: 1, resumen (no son registros): 1)" in _log(tmp_path)


def test_palma_bloque_de_documentos_y_trimestre_en_catalan(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "palma") == 0

    df = _parquet(tmp_path, "palma")
    assert len(df) == 10 and set(df["_codigo_ine"]) == {"07040"}
    periodos = dict(zip(df["_archivo_origen"], zip(df["_anio"], df["_trimestre"])))
    assert periodos["palma/2026/Contractes+menors+3r+trim+2026.xlsx+(108+KB).xlsx"] == ("2026", "3")
    assert periodos["palma/2026/Contractes+menors+2n+trim+2026.xlsx+(112+KB).xlsx"] == ("2026", "2")
    assert periodos["palma/2025/Contractes+menors+2on+TRIM+2025.xlsx"] == ("2025", "2")
    assert periodos["palma/2019/Contratos+menores+3er+trim.+2019+(excel).xls"] == ("2019", "3")
    assert _v(df.loc[df["_archivo_origen"] == "palma/sin_anio/0_144892_1.xls", "_anio"]) == [None, None]
    tercero = df[df["_archivo_origen"].str.contains("3r\\+trim\\+2026")]
    assert tercero["Import"].tolist() == ["363", "4912.6"]                     # el número tal cual
    assert tercero["EMPRESA ADJUDICATÀRIA"].tolist() == ["EMPRESA INVENTADA, SL", "ALTRA EMPRESA, SA"]
    assert _v(df.loc[df["_anio"] == "2019", "IMPORT"]) == ["363", "4912.6"]   # otra cabecera
    assert portal.pedidas(PAL_3T26_PDF) == portal.pedidas(PAL_2014) == 0
    assert portal.pedidas(PAL_RETRIBUCIONES) == 0                            # el menú no es la relación
    assert "palma: 2 ficheros (PDF: 2)" in _log(tmp_path)


def test_palma_sin_bloque_de_documentos_no_descarga_ni_retira(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "palma") == 0
    portal.urls[M.URL_PALMA] = pagina_palma(ENLACES_PALMA, bloque=False)
    llamadas = len(portal.llamadas)
    assert _ejecutar(tmp_path, "--municipio", "palma") == 1
    assert len(portal.llamadas) == llamadas + 1                              # solo la página
    assert "palma: no se pudo leer la lista de ficheros (la página no trae el bloque de documentos" in _log(tmp_path)
    assert all(e.get("publicado", True) for e in _manifiesto(tmp_path).values())
    assert _parquet(tmp_path, "palma")["_en_ultima_descarga"].all()


def test_xls_binario(tmp_path):
    xlwt = pytest.importorskip("xlwt")
    pytest.importorskip("xlrd")
    libro = xlwt.Workbook()
    hoja = libro.add_sheet("PMD 4ºTR 2018")
    hoja.write(0, 0, "PATRONATO DE DEPORTES")
    for c, v in enumerate(["Num. Expe.", "Título", "Fecha Aprobación", "Importe"]):
        hoja.write(1, c, v)
    hoja.write(2, 0, "2018/002198")
    hoja.write(2, 1, "Placas señalética para Polideportivos")
    hoja.write(2, 2, datetime(2018, 10, 1), xlwt.easyxf(num_format_str="DD/MM/YYYY"))
    hoja.write(2, 3, 10760.53)
    ruta = tmp_path / "4-CONTRATOS-MENORES-AYTO-Y-OOAA-4o-TRIMESTRE-2018.xls"
    libro.save(str(ruta))
    df, _ = M.leer_tabla(ruta)
    assert df[["Num. Expe.", "Fecha Aprobación", "Importe", "_hoja", "_titulo_tabla"]].values.tolist() == [
        ["2018/002198", "2018-10-01", "10760.53", "PMD 4ºTR 2018", "PATRONATO DE DEPORTES"]]


def test_cabecera_con_huecos_y_hoja_sin_cabecera_no_se_comen_el_primer_registro(tmp_path):
    """Málaga, 2T 2017: 4 rótulos sobre 8 columnas (celdas combinadas); 3T 2021,
    Hoja2: lista de códigos de área sin cabecera."""
    ruta = tmp_path / "CONTRATOS_MENORES_2TRIMESTRE_2017.xlsx"
    ruta.write_bytes(_xlsx({
        "C.M.2trim2017": [
            ["CONTRATOS MENORES TRAMITADOS EN EL SEGUNDO TRIMESTRE DE 2017"],
            ["Expte.", None, "Descripción", None, None, "Total", None, "Tercero"],
            [2017000395, 108, "SERVICIO DE DIFUSIÓN Y PUESTA EN VALOR DEL MUSEO DEL PATRIMONIO MUNICIPAL", "SV",
             17900, 21659, "01   3335 22609", "FACTORÍA DE ARTE Y DESARROLLO S.L.U."],
            [2017000416, 94, "SERVICIO ESTERILIZACIÓN PARA LOS ANIMALES EN ADOPCIÓN", "SV", 2999.99, 3629.99,
             "21   3115 22706", "EMILIO GARCIA-MONCLUS DEL CASTILLO"]],
        "Hoja2": [[19, "ALCALDÍA"], [22, "INFRAESTR. Y PROYECTOS"]]}))
    df, avisos = M.leer_tabla(ruta)
    cm = df[df["_hoja"] == "C.M.2trim2017"]
    assert cm["Expte."].tolist() == ["2017000395", "2017000416"]
    assert cm["Total"].tolist() == ["21659", "3629.99"] and cm["Unnamed: 4"].tolist() == ["17900", "2999.99"]
    assert set(cm["_titulo_tabla"]) == {"CONTRATOS MENORES TRAMITADOS EN EL SEGUNDO TRIMESTRE DE 2017"}
    codigos = df[df["_hoja"] == "Hoja2"]
    assert codigos[["columna_1", "columna_2"]].values.tolist() == [["19", "ALCALDÍA"], ["22", "INFRAESTR. Y PROYECTOS"]]
    assert any("[C.M.2trim2017]: 4 columnas con valores y sin nombre" in a for a in avisos)
    assert any("[Hoja2]: sin fila de cabecera" in a for a in avisos)          # se carga: el aviso sigue suelto


def test_valladolid_cabecera_real_y_hojas_auxiliares_sin_cabecera(tmp_path):
    """Formato medido en los 40 ficheros de Valladolid (2017-2026): las hojas de registros traen la
    cabecera en la primera fila (OPERACIONES SICALWIN, con una fila de total al pie en 2018 y 2025; en
    2017, una hoja por área). Las que se leían «sin fila de cabecera» son la lista de códigos de área
    (Hoja1, a veces tras una fila vacía) y los totales por área de 2017 (TOTALES), que no tienen
    cabecera en el original y no se cargan: el aviso va con ellas, no suelto."""
    ruta = tmp_path / "1179354-CONTRATACION EJERCICIO 2025 AYUNTAMIENTO VALLADOLID.xlsx"
    operacion = [220250049061, "AD", datetime(2025, 10, 2), 22025007039, "2025 01 9207 22699", 828.85,
                 "UNIFORMES Y VESTUARIO LABORAL, S.L.", "ADJUDICA OTROS GASTOS: OBSEQUIO PAÑOLETA", 220, "VALLADOLID",
                 "VALLADOLID", "Suministro - De suministro", "AdDirec - Adjudicación Directa", "SinC - Sin Criterio",
                 "Contratación menor", "Cuarto", "2", "2. Gastos corrientes en bienes y servicios", "01",
                 "01. Alcaldía", "9207", "9207. Gobierno y relaciones", "22", "22699"]
    ruta.write_bytes(_xlsx({
        "Hoja1": [[None, None], ["01", "01. Alcaldía"], ["02", "02. Urbanismo y vivienda"]],
        "OPERACIONES SICALWIN": [CABECERA_SICALWIN, operacion, [None] * 5 + [154636997.88]],
        "% PROVINCIAS": [["PROCEDIMIENTO", "Contratación menor"], ["Suma de Importe", None], ["VALLADOLID", 3]]}))
    df, avisos = M.leer_valladolid(ruta)
    assert [c for c in df.columns if not c.startswith("_")] == CABECERA_SICALWIN
    assert set(df["_hoja"]) == {"OPERACIONES SICALWIN"} and "_titulo_tabla" not in df.columns
    assert df["Nº Operación"].tolist() == ["220250049061", None]                 # el total al pie, como viene
    assert _v(df["Importe"]) == ["828.85", "154636997.88"]
    assert not any("sin fila de cabecera (" in a for a in avisos)
    assert any("no se cargan 2 hojas de resumen o auxiliares (quedan en el original): "
               "Hoja1 (2 filas, sin fila de cabecera), % PROVINCIAS (2 filas)" in a for a in avisos)

    ruta = tmp_path / "403633-ÁREAS 1º TRIMESTRE 2017 YOLANDA DEFINITIVO.xlsx"
    ruta.write_bytes(_xlsx({
        "ALCALDÍA 01": [["NOMBRE DE TERCERO", "CONCEPTO", "IMPORTE"],
                        ["ABACO C.E. INFORMATICOS, S.L.", "MANTENIMIENTO CONTROL HORARIO WCRONOS", 1921.92],
                        ["TOTAL", None, 55356.69]],
        "TOTALES": [["SUMA TOTAL CONTRATOS MENORES\n(2º TRIMESTRE 2015)", None], ["Alcaldia", 55356.69],
                    ["TOTAL", 561271.69]]}))
    df, avisos = M.leer_valladolid(ruta)
    assert [c for c in df.columns if not c.startswith("_")] == ["NOMBRE DE TERCERO", "CONCEPTO", "IMPORTE"]
    assert df["NOMBRE DE TERCERO"].tolist() == ["ABACO C.E. INFORMATICOS, S.L.", "TOTAL"]
    assert any("TOTALES (2 filas, sin fila de cabecera)" in a for a in avisos)
    assert not any("sin fila de cabecera (" in a for a in avisos)


# ---------------------------------------------------------------------------
# Sesgo del superviviente
# ---------------------------------------------------------------------------

def test_registro_retirado_y_modificado_se_conservan(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "gijon") == 0
    SLEEP_REAL(1.1)          # la versión nueva tiene que llevar otra fecha (resolución: 1 s)
    reg_c2 = REG_C.replace('"15427,5"', '"15500"')
    portal.urls[M.URL_GIJON] = _gijon(REG_A, reg_c2)
    assert _ejecutar(tmp_path, "--municipio", "gijon") == 0

    df = _parquet(tmp_path, "gijon")
    assert df[["_anio", "precio_de_adjudicaciÓn", "_en_ultima_descarga"]].values.tolist() == [
        ["2018", "60", True], ["2024", "169,4", False], ["2026", "15427,5", False], ["2026", "15500", True]]
    assert len(M.versiones(tmp_path / "raw" / "gijon" / "contratos_menores_adjudicados.json")) == 2


@pytest.mark.parametrize("fallo", [503, b"<html><body>Mantenimiento</body></html>", _gijon()])
def test_descarga_fallida_no_pierde_nada(portal, tmp_path, fallo):
    assert _ejecutar(tmp_path, "--municipio", "gijon") == 0
    SLEEP_REAL(1.1)
    portal.urls[M.URL_GIJON] = fallo
    assert _ejecutar(tmp_path, "--municipio", "gijon") == (0 if isinstance(fallo, bytes) and b"contrato" in fallo
                                                           else 1)
    df = _parquet(tmp_path, "gijon")
    assert len(df) == 3 and df["_en_ultima_descarga"].all()                 # nada se marca como retirado
    raw = tmp_path / "raw" / "gijon" / "contratos_menores_adjudicados.json"
    if not (isinstance(fallo, bytes) and b"contrato" in fallo):
        assert raw.read_bytes() == _gijon(REG_A, REG_B, REG_C) and len(M.versiones(raw)) == 1
    else:                    # JSON sin registros: se guarda, pero no retira nada
        assert "no tiene registros que cargar; no se marca nada como retirado" in _log(tmp_path)


def test_fichero_que_deja_de_enlazarse_queda_retirado_y_si_vuelve_se_repone(portal, tmp_path):
    rel = "valladolid/2024/1051832-CONTRATACION EJERCICIO 2024 AYUNTAMIENTO VALLADOLID.xlsx"
    pagina_2024 = portal.urls[f"{V}{RUTA_VLL}/ano-2024"]
    assert _ejecutar(tmp_path, "--municipio", "valladolid") == 0
    SLEEP_REAL(1.1)
    portal.urls[f"{V}{RUTA_VLL}/ano-2024"] = pagina_valladolid([])          # la página deja de enlazarlo
    assert _ejecutar(tmp_path, "--municipio", "valladolid") == 0

    df = _parquet(tmp_path, "valladolid")
    retirado = df["_archivo_origen"] == rel
    assert retirado.sum() == 2 and not df.loc[retirado, "_en_ultima_descarga"].any()
    assert df.loc[~retirado, "_en_ultima_descarga"].all()
    assert _manifiesto(tmp_path)[rel]["publicado"] is False and (tmp_path / "raw" / rel).exists()
    assert f"valladolid {rel}: el portal ya no lo enlaza" in _log(tmp_path)

    SLEEP_REAL(1.1)
    portal.urls[f"{V}{RUTA_VLL}/ano-2024"] = pagina_2024                     # vuelve (2024 es un año cerrado)
    assert _ejecutar(tmp_path, "--municipio", "valladolid") == 0
    assert portal.pedidas(VLL_2024) == 2 and _manifiesto(tmp_path)[rel]["publicado"] is True
    df = _parquet(tmp_path, "valladolid")
    assert len(df) == 6 and df["_en_ultima_descarga"].all()


def test_fuenlabrada_lista_entera_retira_sin_pedir(portal, tmp_path):
    """Portal nuevo (API, oct-2026): la lista es entera; lo que deja de salir se retira sin volver a pedirlo."""
    rel = "fuenlabrada/2019/AYTO-1T-2019.ods"
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0
    SLEEP_REAL(1.1)
    portal.api[API_FUE] = [REG_FUE_2026, REG_FUE_NG]
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0
    assert portal.pedidas(FUE_2019) == 1
    assert _manifiesto(tmp_path)[rel]["publicado"] is False
    df = _parquet(tmp_path, "fuenlabrada")
    assert not df.loc[df["_archivo_origen"] == rel, "_en_ultima_descarga"].any()
    assert f"fuenlabrada {rel}: el portal ya no lo enlaza; se conservan sus filas" in _log(tmp_path)


def test_lista_incompleta_lo_que_no_sale_solo_se_retira_con_404(portal, tmp_path, monkeypatch):
    """Una lista que pierde entradas (lo era la de Fuenlabrada hasta oct-2026, «lista_incompleta»): no salir
    en ella no retira un fichero; se comprueba su URL."""
    monkeypatch.setitem(M.MUNICIPIOS["fuenlabrada"], "lista_incompleta", True)
    rel = "fuenlabrada/2019/AYTO-1T-2019.ods"
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0
    SLEEP_REAL(1.1)
    portal.api[API_FUE] = [REG_FUE_2026, REG_FUE_NG]                         # la lista lo pierde
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0
    assert portal.pedidas(FUE_2019) == 2                                     # se vuelve a pedir su URL
    assert _parquet(tmp_path, "fuenlabrada")["_en_ultima_descarga"].all()
    assert _manifiesto(tmp_path)[rel]["publicado"] is True

    SLEEP_REAL(1.1)
    del portal.urls[FUE_2019]                                                # ahora sí lo han quitado
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0
    df = _parquet(tmp_path, "fuenlabrada")
    retirado = df["_archivo_origen"] == rel
    assert retirado.sum() == 2 and not df.loc[retirado, "_en_ultima_descarga"].any()
    assert df.loc[~retirado, "_en_ultima_descarga"].all()
    assert _manifiesto(tmp_path)[rel]["publicado"] is False
    assert f"fuenlabrada {rel}: el portal ya no lo enlaza y su URL da HTTP 404" in _log(tmp_path)


def test_misma_url_en_dos_conjuntos_se_baja_una_vez(portal, tmp_path):
    xlsx = MAL + "cemicontratacion2020/CONTRATOS_MENORES_1TRIMESTRE_2020.xlsx"
    portal.ckan[M.URL_CKAN_MALAGA] = [   # el conjunto del 2T enlaza el fichero del 1T (así está en el portal)
        {"id": "1", "name": "contratos-menores-1-trimestre-2020-cemi",
         "title": "Contratos menores 1 trimestre 2020 - CEMI", "resources": [_recurso_ckan("xlsx", "XLSX", xlsx)]},
        {"id": "2", "name": "contratos-menores-2-trimestre-2020-cemi",
         "title": "Contratos menores 2 trimestre 2020 - CEMI", "resources": [_recurso_ckan("xlsx", "XLSX", xlsx)]}]
    portal.urls[xlsx] = _xlsx({"Hoja1": [["NIF ADJUDICATARIO", "IMPORTE"], ["A28855260", 302.02]]})
    assert _ejecutar(tmp_path, "--municipio", "malaga") == 0
    SLEEP_REAL(1.1)
    assert _ejecutar(tmp_path, "--municipio", "malaga") == 0

    assert portal.pedidas(xlsx) == 1                                         # una copia (2020: año cerrado)
    assert list(_manifiesto(tmp_path)) == [
        "malaga/contratos-menores-1-trimestre-2020-cemi/CONTRATOS_MENORES_1TRIMESTRE_2020.xlsx"]
    df = _parquet(tmp_path, "malaga")
    assert len(df) == 1 and df["_en_ultima_descarga"].all()
    assert (df["_trimestre"].iloc[0], df["_titulo"].iloc[0]) == ("1", "Contratos menores 1 trimestre 2020 - CEMI")
    assert ("se enlaza como 'Contratos menores 1 trimestre 2020 - CEMI' y como "
            "'Contratos menores 2 trimestre 2020 - CEMI'") in _log(tmp_path)


@pytest.mark.parametrize("pagina", [503, []])
def test_listado_caido_o_vacio_no_retira_nada(portal, tmp_path, pagina):
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0
    SLEEP_REAL(1.1)
    portal.api[API_FUE] = pagina
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 1
    df = _parquet(tmp_path, "fuenlabrada")
    assert df["_en_ultima_descarga"].all()
    assert all(e["publicado"] for e in _manifiesto(tmp_path).values())
    assert "fuenlabrada:" in _log(tmp_path).split("ERRORES")[-1]


def test_anio_sondeado_que_pasa_a_dar_404_queda_retirado(portal, tmp_path):
    url = M.URL_VIGO.format(aa=f"{ANIO % 100:02d}")
    assert _ejecutar(tmp_path, "--municipio", "vigo") == 0
    SLEEP_REAL(1.1)
    del portal.urls[url]
    assert _ejecutar(tmp_path, "--municipio", "vigo") == 0
    df = _parquet(tmp_path, "vigo")
    assert df.loc[df["_anio"] == str(ANIO), "_en_ultima_descarga"].tolist() == [False]
    assert df.loc[df["_anio"] != str(ANIO), "_en_ultima_descarga"].all()
    assert f"vigo vigo/contratos-menores-{ANIO % 100:02d}.csv: el portal ya no lo sirve" in _log(tmp_path)


# ---------------------------------------------------------------------------
# Errores de origen permanentes (raw/_fallos_origen.json)
# ---------------------------------------------------------------------------

REL_AGOSTO = "leganes/2026/Informe_menores_agosto_2026.xlsx"
REL_JULIO = "leganes/2026/Informe_menores_julio_2026.xlsx"
MAL_4T_2020 = MAL + "contratacion2020/CONTRATOS_MENORES_4TRIMESTRE_2020.xlsx"
REL_MAL_4T_2020 = "malaga/contratos-menores-4-trimestre-2020-ayuntamiento-de-malaga/CONTRATOS_MENORES_4TRIMESTRE_2020.xlsx"


def _fallos(salida):
    ruta = salida / "raw" / M.FALLOS_ORIGEN
    return json.loads(ruta.read_text(encoding="utf-8")) if ruta.exists() else None


def _una_semana_despues(salida, horas=24 * 7):
    """Como si la ejecución anterior hubiera sido hace `horas` (el semanal): retrasa las fechas de
    los fallos anotados."""
    ruta = salida / "raw" / M.FALLOS_ORIGEN
    datos = json.loads(ruta.read_text(encoding="utf-8"))
    for entrada in datos.values():
        for campo in ("primera", "ultima"):
            entrada[campo] = M.iso(M._instante(entrada[campo]) - timedelta(hours=horas))
    ruta.write_text(json.dumps(datos), encoding="utf-8")


def _ultimo_resumen(salida):
    texto = _log(salida)
    return texto[texto.rfind(M.TITULO):]


def _bloque(resumen, titulo):
    """Líneas del bloque `titulo` del resumen ('' si no está)."""
    if titulo not in resumen:
        return ""
    return resumen.split(titulo, 1)[1].split("\n\n", 1)[0]


CONOCIDOS = "ERRORES DE ORIGEN CONOCIDOS"
ERRORES = "ERRORES - vuelve a ejecutar"


def _malaga_con_4t_2020(portal):
    """El conjunto del 4T-2020 del Ayuntamiento de Málaga enlaza un XLSX que da 404 (así está)."""
    portal.ckan[M.URL_CKAN_MALAGA] = paquetes_malaga() + [
        {"id": "5", "name": "contratos-menores-4-trimestre-2020-ayuntamiento-de-malaga",
         "title": "Contratos menores 4 trimestre 2020 - Ayuntamiento de Málaga", "resources": [
             _recurso_ckan("pdf", "PDF", MAL + "contratacion2020/CONTRATOS_MENORES_4TRIMESTRE_2020.pdf"),
             _recurso_ckan("xlsx", "XLSX", MAL_4T_2020)]}]


def test_error_de_origen_permanente_da_codigo_1_solo_la_primera_vez(portal, tmp_path):
    """Leganés enlaza como XLSX de agosto de 2026 la portada del sitio (HTML), igual cada semana: el
    semanal no puede fallar siempre por eso, pero la primera vez sí avisa con código 1."""
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1                  # fallo nuevo
    entrada = _fallos(tmp_path)[REL_AGOSTO]
    assert (entrada["estado"], entrada["detalle"], entrada["veces"], entrada["url"]) == (
        "invalido", "la respuesta es HTML, no una tabla", 1, LEG_AGOSTO)
    assert f"leganes {REL_AGOSTO}: la respuesta es HTML" in _bloque(_ultimo_resumen(tmp_path), ERRORES)

    for semana in (2, 3):
        _una_semana_despues(tmp_path)
        assert _ejecutar(tmp_path, "--municipio", "leganes") == 0              # el mismo fallo: conocido
        resumen = _ultimo_resumen(tmp_path)
        assert "COMPLETADO (con 1 errores de origen conocidos)" in resumen and ERRORES not in resumen
        conocido = _bloque(resumen, CONOCIDOS)
        assert f"leganes {REL_AGOSTO}: la respuesta es HTML, no una tabla ({LEG_AGOSTO})" in conocido
        assert f"({semana} intentos seguidos)" in conocido and "falla igual desde" in conocido
        assert _fallos(tmp_path)[REL_AGOSTO]["veces"] == semana
    assert portal.pedidas(LEG_AGOSTO) == 3                                     # se sigue pidiendo
    assert not (tmp_path / "raw" / REL_AGOSTO).exists()
    df = _parquet(tmp_path, "leganes")                                         # el resto, normal
    assert len(df) == 6 and df["_en_ultima_descarga"].all()
    ruta = tmp_path / "raw" / M.FALLOS_ORIGEN
    assert len(M.versiones(ruta)) == 3                                         # sin machacar historia
    antes = ruta.read_bytes()
    assert _ejecutar(tmp_path, "--solo-procesar") == 0 and ruta.read_bytes() == antes


def test_404_de_un_recurso_enlazado_es_permanente_si_se_repite_al_dia_siguiente(portal, tmp_path):
    """Málaga: el XLSX del 4T-2020 da 404 en cada ejecución. Dos ejecuciones seguidas en unos
    minutos no bastan (un 404 de una hora no es permanente); a la semana siguiente, sí."""
    _malaga_con_4t_2020(portal)
    assert _ejecutar(tmp_path, "--municipio", "malaga") == 1
    assert _fallos(tmp_path)[REL_MAL_4T_2020]["firma"] == "no_existe: HTTP 404"
    SLEEP_REAL(1.1)
    assert _ejecutar(tmp_path, "--municipio", "malaga") == 1                   # en seguida: sigue siendo error
    assert "(2 intentos seguidos)" in _bloque(_ultimo_resumen(tmp_path), ERRORES)
    _una_semana_despues(tmp_path)
    assert _ejecutar(tmp_path, "--municipio", "malaga") == 0
    assert f"malaga {REL_MAL_4T_2020}: HTTP 404" in _bloque(_ultimo_resumen(tmp_path), CONOCIDOS)
    assert len(_parquet(tmp_path, "malaga")) == 2                              # los demás ficheros, normal


def test_404_pasajero_no_retira_nada_y_al_volver_sale_del_registro(portal, tmp_path):
    """Un 404 un día y 200 al siguiente en un fichero ya descargado: la primera vez es un error, sus
    filas y su copia se conservan, y al volver se baja normal y sale del registro. Si vuelve a
    fallar después, es un fallo nuevo."""
    portal.urls[M.URL_LEGANES] = pagina_leganes([e for e in ENLACES_LEGANES if e[0] != LEG_AGOSTO])
    julio = portal.urls[LEG_JULIO]
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0 and _fallos(tmp_path) is None
    SLEEP_REAL(1.1)
    portal.urls[LEG_JULIO] = 404
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
    assert f"leganes {REL_JULIO}: HTTP 404" in _bloque(_ultimo_resumen(tmp_path), ERRORES)
    df = _parquet(tmp_path, "leganes")
    assert (df["_archivo_origen"] == REL_JULIO).sum() == 2 and df["_en_ultima_descarga"].all()
    assert (tmp_path / "raw" / REL_JULIO).read_bytes() == julio and _manifiesto(tmp_path)[REL_JULIO]["publicado"]

    SLEEP_REAL(1.1)
    portal.urls[LEG_JULIO] = julio
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0
    recuperados = _bloque(_ultimo_resumen(tmp_path), "RECUPERADOS")
    assert f"leganes {REL_JULIO}: vuelve a bajarse (sin_cambios); fallaba desde" in recuperados
    assert _fallos(tmp_path) == {}
    assert len(M.versiones(tmp_path / "raw" / M.FALLOS_ORIGEN)) == 2

    SLEEP_REAL(1.1)
    portal.urls[LEG_JULIO] = 404
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1                  # otra vez nuevo
    assert _fallos(tmp_path)[REL_JULIO]["veces"] == 1


def test_fallo_nuevo_o_que_cambia_sigue_dando_codigo_1(portal, tmp_path):
    """Con un error de origen ya conocido, otro fichero que empieza a fallar da código 1; y si el
    conocido cambia de fallo (de HTML a 404), también."""
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
    _una_semana_despues(tmp_path)
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0

    portal.urls[LEG_JULIO] = 404
    _una_semana_despues(tmp_path)
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1                  # julio: nuevo
    resumen = _ultimo_resumen(tmp_path)
    assert f"leganes {REL_JULIO}: HTTP 404" in _bloque(resumen, ERRORES)
    assert f"leganes {REL_AGOSTO}" in _bloque(resumen, CONOCIDOS)             # agosto sigue conocido

    portal.urls[LEG_AGOSTO] = 404                                              # agosto cambia de fallo
    _una_semana_despues(tmp_path)
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
    resumen = _ultimo_resumen(tmp_path)
    assert f"leganes {REL_AGOSTO}: HTTP 404 ({LEG_AGOSTO})" in _bloque(resumen, ERRORES)
    assert f"leganes {REL_JULIO}: HTTP 404" in _bloque(resumen, CONOCIDOS)   # julio: ya conocido
    assert (_fallos(tmp_path)[REL_AGOSTO]["firma"], _fallos(tmp_path)[REL_AGOSTO]["veces"]) == (
        "no_existe: HTTP 404", 1)


def test_otra_url_del_mismo_fichero_es_un_fallo_nuevo(portal, tmp_path):
    """Si el portal cambia el enlace (otra URL sin contar ?t=) y sigue fallando igual, es un fallo
    nuevo; otra ?t= de Liferay es la misma URL."""
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
    otra_t = LEG_AGOSTO.replace("t=1790159511328", "t=1790999999999")
    portal.urls[otra_t] = portal.urls[LEG_AGOSTO]
    portal.urls[M.URL_LEGANES] = pagina_leganes([(otra_t, "Menores agosto 2026")] + ENLACES_LEGANES[1:])
    _una_semana_despues(tmp_path)
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0                  # misma URL sin ?t=
    otra = LEG_AGOSTO.replace("/d1f5265f?", "/0e11aa22?")
    portal.urls[otra] = portal.urls[LEG_AGOSTO]
    portal.urls[M.URL_LEGANES] = pagina_leganes([(otra, "Menores agosto 2026")] + ENLACES_LEGANES[1:])
    _una_semana_despues(tmp_path)
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
    assert _fallos(tmp_path)[REL_AGOSTO]["veces"] == 1 and _fallos(tmp_path)[REL_AGOSTO]["url"] == otra


@pytest.mark.parametrize("respuesta", [503, 403])
def test_fallos_pasajeros_dan_codigo_1_aunque_se_repitan(portal, tmp_path, respuesta):
    """Red, 429, 5xx u otros 4xx pueden ser del portal o nuestros: nunca pasan a conocidos."""
    portal.urls[LEG_AGOSTO] = respuesta
    for _ in range(3):
        assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
        _una_semana_despues(tmp_path)
    entrada = _fallos(tmp_path)[REL_AGOSTO]
    assert entrada["estado"] == "error" and entrada["veces"] == 3
    assert "(3 intentos seguidos)" in _bloque(_ultimo_resumen(tmp_path), ERRORES)


def test_fallo_que_el_portal_deja_de_enlazar_sale_del_registro(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
    portal.urls[M.URL_LEGANES] = pagina_leganes(ENLACES_LEGANES[1:])
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 0
    assert _fallos(tmp_path) == {}
    assert (f"leganes {REL_AGOSTO}: el portal ya no lo enlaza; sale del registro de fallos"
            in _bloque(_ultimo_resumen(tmp_path), "AVISOS"))


def test_lista_incompleta_no_olvida_los_fallos(portal, tmp_path, monkeypatch):
    """Una lista que pierde entradas (Fuenlabrada hasta oct-2026): que un fichero que falla no salga en la
    lista no prueba que ya no se enlace (como al retirar)."""
    monkeypatch.setitem(M.MUNICIPIOS["fuenlabrada"], "lista_incompleta", True)
    portal.urls[FUE_NG] = b"<!DOCTYPE html><html><body>Error</body></html>"
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 1
    rel = "fuenlabrada/2021-2025/NEXT-GENERATION-2021-2025-AYTO.xlsx"
    assert _fallos(tmp_path)[rel]["estado"] == "invalido"
    portal.api[API_FUE] = [REG_FUE_2026, REG_FUE_2019]
    assert _ejecutar(tmp_path, "--municipio", "fuenlabrada") == 0
    assert rel in _fallos(tmp_path) and _fallos(tmp_path)[rel]["veces"] == 1


def test_anio_confirmado_de_vigo_que_da_404_tambien_puede_ser_permanente(portal, tmp_path):
    del portal.urls[M.URL_VIGO.format(aa="21")]
    assert _ejecutar(tmp_path, "--municipio", "vigo") == 1
    _una_semana_despues(tmp_path)
    assert _ejecutar(tmp_path, "--municipio", "vigo") == 0
    assert "vigo 2021: año publicado según las fuentes y ahora no disponible" in _bloque(
        _ultimo_resumen(tmp_path), CONOCIDOS)


def test_registro_ilegible_cuenta_todo_como_nuevo(portal, tmp_path):
    ruta = tmp_path / "raw" / M.FALLOS_ORIGEN
    ruta.parent.mkdir(parents=True)
    ruta.write_text("{roto", encoding="utf-8")
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1
    assert f"{M.FALLOS_ORIGEN} ilegible" in _bloque(_ultimo_resumen(tmp_path), "AVISOS")
    assert _fallos(tmp_path)[REL_AGOSTO]["veces"] == 1
    assert [p.read_text(encoding="utf-8") for p in M.versiones(ruta)[:-1]] == ["{roto"]   # la copia rota, guardada


@pytest.mark.parametrize("mala", ["texto", ["lista"], 7, True])
def test_registro_con_entradas_que_no_son_objetos_las_descarta_con_aviso(portal, tmp_path, mala):
    """JSON válido con alguna entrada que no es un objeto (editado a mano, p.ej.): antes, AttributeError
    en registro.fallo() (el fallo de agosto), en _bajado() (julio se baja) y en olvidar() (un fichero
    que ya no se enlaza), y ningún Parquet. Esas entradas se descartan con aviso: su fallo cuenta como
    nuevo (código 1, no esconde nada) y las demás entradas se conservan."""
    buena = {"municipio": "malaga", "url": MAL_4T_2020, "clave_url": M._clave_url(MAL_4T_2020),
             "estado": "no_existe", "detalle": "HTTP 404", "firma": "no_existe: HTTP 404",
             "primera": "2026-09-01T00:00:00Z", "ultima": "2026-09-01T00:00:00Z", "veces": 1}
    ruta = tmp_path / "raw" / M.FALLOS_ORIGEN
    ruta.parent.mkdir(parents=True)
    original = json.dumps({REL_AGOSTO: mala, REL_JULIO: mala, "leganes/2019/ya_no_se_enlaza.xlsx": mala,
                           REL_MAL_4T_2020: buena})
    ruta.write_text(original, encoding="utf-8")
    assert _ejecutar(tmp_path, "--municipio", "leganes") == 1                  # el fallo de agosto, nuevo
    assert len(_parquet(tmp_path, "leganes")) == 6                             # y el Parquet, normal
    avisos = _bloque(_ultimo_resumen(tmp_path), "AVISOS")
    assert f"{M.FALLOS_ORIGEN}: 3 entradas que no son un objeto" in avisos and REL_JULIO in avisos
    fallos = _fallos(tmp_path)
    assert fallos[REL_AGOSTO]["veces"] == 1 and fallos[REL_AGOSTO]["estado"] == "invalido"
    assert fallos[REL_MAL_4T_2020] == buena                                    # la de otro municipio, intacta
    assert sorted(fallos) == sorted([REL_AGOSTO, REL_MAL_4T_2020])
    assert [p.read_text(encoding="utf-8") for p in M.versiones(ruta)[:-1]] == [original]   # la copia, guardada


# ---------------------------------------------------------------------------
# Refresco, CLI y rutas
# ---------------------------------------------------------------------------

def test_solo_se_vuelven_a_pedir_los_anios_recientes(portal, tmp_path):
    _ejecutar(tmp_path, "--municipio", "vigo")
    _ejecutar(tmp_path, "--municipio", "vigo")
    assert portal.pedidas(M.URL_VIGO.format(aa="19")) == 1
    assert portal.pedidas(M.URL_VIGO.format(aa=f"{ANIO % 100:02d}")) == 2
    assert portal.pedidas(M.URL_VIGO.format(aa=f"{(ANIO - 1) % 100:02d}")) == 2
    _ejecutar(tmp_path, "--municipio", "vigo", "--comprobar-todo")
    assert portal.pedidas(M.URL_VIGO.format(aa="19")) == 2
    assert not (tmp_path / "raw" / "vigo" / "_historico").exists()           # nada cambió


def test_cli_varios_municipios_y_solo_procesar(portal, tmp_path):
    assert _ejecutar(tmp_path, "--municipio", "santa_cruz_tenerife", "--municipio", "cordoba") == 0
    assert portal.pedidas(API_SC) == 1 and portal.pedidas_de(M.URL_CKAN_CORDOBA)
    assert portal.pedidas(M.URL_GIJON) == 0 and portal.pedidas_de(M.URL_FUENLABRADA) == []
    assert sorted(p.name for p in tmp_path.glob("*.parquet")) == [
        "cordoba_menores.parquet", "santa_cruz_tenerife_menores.parquet"]
    (tmp_path / "cordoba_menores.parquet").unlink()
    llamadas = len(portal.llamadas)
    assert _ejecutar(tmp_path, "--solo-procesar") == 0
    assert len(portal.llamadas) == llamadas                                  # sin descargas
    assert len(_parquet(tmp_path, "cordoba")) == 2                           # se regenera desde raw/
    with pytest.raises(SystemExit):
        _ejecutar(tmp_path, "--municipio", "madrid")


def test_cli(portal, tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "argv", [str(SCRIPT), "--salida", str(tmp_path), "--municipio", "gijon"])
    with pytest.raises(SystemExit) as salida:
        runpy.run_path(str(SCRIPT), run_name="__main__")
    assert salida.value.code == 0
    assert (tmp_path / "gijon_menores.parquet").exists()


def test_salida_por_defecto_en_el_repo():
    assert M.SALIDA == REPO_ROOT / "municipios_menores"


def test_periodo_de_textos_reales():
    casos = {"1er Trimestre 2018": ("2018", "1", None), "4-TR-2022-AYTO-Y-OO.AA_..xls": ("2022", "4", None),
             "Menores julio y agosto 2024": ("2024", None, "07-08"), "03-04 Menores Marzo y Abril 2016":
                 ("2016", None, "03-04"), "12 Menores Diciembre 2016": ("2016", None, "12"),
             "Menores 2Trimestre 2023": ("2023", "2", None), "contratos menores ii trimestre 2026": ("2026", "2", None),
             "Contratos-menores-AYTO-y-OOAA-1-ER-TRIMESTRE-2021.xls": ("2021", "1", None),
             "14511_15315320181404.xlsx": (None, None, None)}
    assert {t: M.periodo_de_texto(t) for t in casos} == casos


def _en_mayusculas(resultado):
    """Una «lectura arreglada»: el mismo resultado con el texto de las columnas del origen en
    mayúsculas (las de control, _..., igual)."""
    df, *resto = resultado
    df = df.copy()
    for c in df.columns:
        if not str(c).startswith("_") and (df[c].dtype == object or pd.api.types.is_string_dtype(df[c])):
            df[c] = df[c].str.upper()
    return (df, *resto)


def _comprobar_arreglo(antes, despues):
    """Regla 3: mismas filas, historia intacta y el arreglo en TODAS las filas del origen."""
    assert len(despues) == len(antes) > 0
    assert despues["_primera_descarga"].tolist() == antes["_primera_descarga"].tolist()
    for c in despues.columns:
        if not str(c).startswith("_") and (despues[c].dtype == object or pd.api.types.is_string_dtype(despues[c])):
            valores = despues[c].dropna()
            assert (valores == valores.str.upper()).all(), c

def test_un_arreglo_de_lectura_llega_a_las_filas_ya_guardadas(portal, tmp_path, monkeypatch):
    """Regla 3: el Parquet se construye con el código actual desde todas las versiones del crudo.
    Antes solo se aplicaban las versiones posteriores al Parquet anterior y un arreglo de lectura no
    llegaba a las filas ya guardadas."""
    assert _ejecutar(tmp_path, "--municipio", "gijon") == 0
    antes = {p.name: pd.read_parquet(p) for p in sorted(tmp_path.glob("*_menores.parquet"))}
    for municipio, (descubrir, leer) in list(M.ADAPTADORES.items()):
        monkeypatch.setitem(M.ADAPTADORES, municipio,
                            (descubrir, lambda ruta, *a, _leer=leer, **k: _en_mayusculas(_leer(ruta, *a, **k))))
    assert _ejecutar(tmp_path, "--municipio", "gijon") == 0   # sin --solo-parquet: el crudo no cambia
    assert antes
    for nombre, df in antes.items():
        _comprobar_arreglo(df, pd.read_parquet(tmp_path / nombre))
