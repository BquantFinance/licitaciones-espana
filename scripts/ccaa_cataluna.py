#!/usr/bin/env python3
"""
================================================================================
CATALUÑA CONTRATACIÓN PÚBLICA Y SECTOR PÚBLICO - DESCARGA COMPLETA v2.0
================================================================================
TODOS los datasets de:
- Portal Transparencia Catalunya (Socrata)
- Open Data Barcelona (CKAN)
- Datos adicionales Gencat

Incluye: Contratación, Subvenciones, Convenios, Presupuestos, Sector Público,
         Retribuciones, Entes locales, etc.
================================================================================
"""

import argparse
import os
import re
import time
import json
import requests
import pandas as pd
from pathlib import Path
from datetime import datetime, timezone
import sys
import logging

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comun.historico import guardar_version  # noqa: E402

# =============================================================================
# CONFIGURACIÓN
# =============================================================================

OUTPUT_DIR = "catalunya_datos_completos"
FORCE_DOWNLOAD = False
# Sin fecha de actualización en el portal (metadatos de Socrata o de CKAN que no llegan o no la
# traen) no se sabe si la copia local está al día. Por defecto se conserva y se avisa en el log y en
# el resumen; con CATALUNA_DESCARGAR_SIN_FECHA=1 (o --descargar-sin-fecha) se vuelve a descargar.
DESCARGAR_SIN_FECHA = os.environ.get("CATALUNA_DESCARGAR_SIN_FECHA", "0") == "1"

# =============================================================================
# PORTAL TRANSPARENCIA CATALUNYA (Socrata)
# URL base: https://analisi.transparenciacatalunya.cat
# =============================================================================

SOCRATA_BASE = "https://analisi.transparenciacatalunya.cat"

# TODOS los datasets organizados por categoría
SOCRATA_DATASETS = {
    # =========================================================================
    # CONTRATACIÓN PÚBLICA
    # =========================================================================
    'hb6v-jcbf': ('01_contratacion/registro_publico_contratos', 'Inscripciones Registro Público de Contratos'),
    'ybgg-dgi6': ('01_contratacion/publicaciones_pscp', 'Publicaciones Plataforma Servicios Contratación Pública'),
    'a23c-d6vp': ('01_contratacion/licitaciones_adjudicaciones_curso', 'Licitaciones y adjudicaciones en curso'),
    'u9d7-egbx': ('01_contratacion/contratacion_programada', 'Contratación programada Generalitat'),
    '5fq6-4v39': ('01_contratacion/contratacion_emergencia_covid', 'Contratación emergencia COVID-19'),
    'dkrd-id95': ('01_contratacion/resoluciones_tribunal', 'Resoluciones Tribunal Catalán Contratos'),
    'nn7v-4yxe': ('01_contratacion/adjudicaciones_generalitat', 'Adjudicaciones Generalitat Catalunya'),
    '8idu-wkjv': ('01_contratacion/fase_ejecucion', 'Publicaciones fase ejecución'),
    # Menores de la Generalitat y su sector público, 2020-2024 (ventana de 5 años). Los
    # importes vienen en céntimos y se sirven tal cual. Antes se pedía ydq4-xy5b (404)
    'qjue-2pk9': ('01_contratacion/contratos_menores_generalitat', 'Contratos Menores Generalitat'),
    'jxvs-kzbu': ('01_contratacion/adjudicaciones_contractuales_quincenal', 'Adjudicaciones contractuales quincenales'),
    
    # =========================================================================
    # SUBVENCIONES Y AYUDAS (RAISC)
    # =========================================================================
    's9xt-n979': ('02_subvenciones/raisc_concesiones', 'Concesiones RAISC (Registro subvenciones Catalunya)'),
    'khxn-nv6a': ('02_subvenciones/raisc_convocatorias', 'Convocatorias RAISC'),
    '3gku-b36y': ('02_subvenciones/convocatorias_subvenciones', 'Convocatorias de subvenciones'),
    
    # =========================================================================
    # CONVENIOS Y ENCARGOS DE GESTIÓN
    # =========================================================================
    'exh2-diuf': ('03_convenios/registro_convenios', 'Registre de Convenis de Col·laboració i Cooperació'),
    
    # =========================================================================
    # PRESUPUESTOS Y FINANZAS
    # =========================================================================
    'w2cu-rmuv': ('04_presupuestos/evolucion_presupuestos', 'Evolución presupuestos Generalitat'),
    'yd9k-7jhw': ('04_presupuestos/presupuestos_aprobados', 'Presupuestos aprobados Generalitat'),
    'ajns-4mi7': ('04_presupuestos/ejecucion_mensual_despeses', 'Ejecución mensual presupuesto - Despeses'),
    '42am-vra2': ('04_presupuestos/ejecucion_mensual_ingressos', 'Ejecución mensual presupuesto - Ingressos'),
    'wwmk-zys7': ('04_presupuestos/ejecucion_consolidado_sector_publico', 'Ejecución consolidado sector público'),
    'nuym-4erw': ('04_presupuestos/despeses_2019', 'Despeses 2019'),
    
    # =========================================================================
    # SECTOR PÚBLICO Y ENTIDADES
    # =========================================================================
    'gr39-ik6u': ('05_sector_publico/registro_sector_publico', 'Registro sector público Generalitat'),
    'abb9-zcju': ('05_sector_publico/codigos_departamentos_ens', 'Códigos departamentos, ens y organismos'),
    '6nei-4b44': ('05_sector_publico/ens_locals_catalunya', 'Dades generals dels ens locals de Catalunya'),
    'vevv-8fvw': ('05_sector_publico/ajuntaments', 'Dades d\'ens locals - Ajuntaments'),
    'twhi-gz6x': ('05_sector_publico/ajuntaments_catalunya', 'Ajuntaments de Catalunya'),
    'nm3n-3vbj': ('05_sector_publico/composicio_plens', 'Composició plens ajuntaments, consells, diputacions'),
    
    # =========================================================================
    # RECURSOS HUMANOS Y RETRIBUCIONES
    # =========================================================================
    'x9au-abcn': ('06_recursos_humanos/altos_cargos_retribuciones', 'Alts càrrecs i retribucions'),
    'b4zx-cfga': ('06_recursos_humanos/retribuciones_funcionarios', 'Retribucions personal funcionari'),
    'abap-7r6z': ('06_recursos_humanos/retribuciones_laboral', 'Retribucions personal laboral'),
    '3b6m-hrxk': ('06_recursos_humanos/taules_retributives_alts_carrecs', 'Taules retributives alts càrrecs'),
    'a2hm-uzyj': ('06_recursos_humanos/convocatorias_personal', 'Convocatòries de Personal'),
    '6p3u-9s8y': ('06_recursos_humanos/enunciats_examens', 'Enunciats exàmens accés funció pública'),
    
    # =========================================================================
    # GEOGRAFÍA Y TERRITORIO
    # =========================================================================
    '9aju-tpwc': ('07_territorio/municipis_catalunya_geo', 'Municipis Catalunya Geo'),
    'x5xm-w9x7': ('07_territorio/municipis_espanya', 'Municipis d\'Espanya'),
}

# Datasets de la lista que el portal ya no sirve: HTTP 404 en api/views (CSV y metadatos), en
# resource/ y en /d/, y no están en el catálogo del portal (Discovery API) ni en Wayback
# (comprobado el 2026-10-26). Nunca se han descargado aquí: dan 404 desde la primera descarga en
# producción (28-sep-2026) y no están en la release v2026.02. Se siguen pidiendo cada vez, por si
# vuelven: con 404 se anotan como retirados en origen (no son un fallo de la descarga); si vuelven a
# responder, se descargan como los demás y se avisa para quitarlos de aquí. Lo más parecido que
# sirve hoy el portal ya se descarga: ybgg-dgi6 (publicaciones de la PSCP, también las licitaciones
# en curso) y nn7v-4yxe (adjudicaciones de la Generalitat de los últimos 5 años; 9uy7-wgbh las trae
# desde 2015, con las mismas columnas salvo cuatro, y no está en la lista).
SOCRATA_RETIRADOS = {
    'a23c-d6vp': '2026-09-28',
    'jxvs-kzbu': '2026-09-28',
}

# =============================================================================
# OPEN DATA BARCELONA (CKAN)
# =============================================================================

BCN_BASE = "https://opendata-ajuntament.barcelona.cat"

BCN_DATASETS = {
    # Contratación
    'perfil-contractant': 'perfil_contratante',
    'contractes-menors': 'contratos_menores',
    'relacio-contractistes': 'contratistas',
    'resums-trimestrals-contractacio': 'resumen_trimestral',
    'modificacions-de-contractes': 'modificaciones_contratos',
    # "Contractes menors derivats d'una autorització genèrica de despesa". El slug
    # anterior ('contractes-menors-autoritzacio-generica') no existe en el portal
    # (package_list: ... 'contractes-menors', 'contractes-menors-a-generica',
    # 'corredors-bici-bcn' ...): package_show daba 404 y no se descargaba nada.
    'contractes-menors-a-generica': 'contratos_menores_autorizacion',
}

# Categorías (--categorias): la carpeta de cada dataset de Socrata sin su número
# ('01_contratacion/...' → 'contratacion'). Open Data Barcelona es todo contratación.
CATEGORIAS = None   # None: todas


def categoria_socrata(subpath):
    return re.sub(r'^\d+_', '', subpath.split('/')[0])


CATEGORIAS_DISPONIBLES = sorted({categoria_socrata(s) for s, _ in SOCRATA_DATASETS.values()})


def socrata_seleccionados():
    """Datasets de Socrata de las categorías pedidas (--categorias; por defecto, todos)."""
    return {k: v for k, v in SOCRATA_DATASETS.items()
            if CATEGORIAS is None or categoria_socrata(v[0]) in CATEGORIAS}

# =============================================================================
# LOGGING Y ESTADÍSTICAS
# =============================================================================

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(message)s',
    datefmt='%H:%M:%S'
)
log = logging.getLogger(__name__).info

stats = {'downloaded': 0, 'skipped': 0, 'failed': 0, 'bytes': 0, 'records': 0, 'retirados': 0,
         'sin_fecha': 0, 'sin_fecha_saltados': 0}

# Session con headers
session = requests.Session()
session.headers['User-Agent'] = 'BQuantFinance/2.0 (Gerard BQuant - Investigación académica)'

# =============================================================================
# FUNCIONES AUXILIARES
# =============================================================================

def epoch_ckan(valor):
    """Fecha ISO de CKAN (UTC sin zona, p. ej. '2025-11-03T10:15:00.123456') -> epoch, o None"""
    if not valor:
        return None
    try:
        fecha = datetime.fromisoformat(str(valor).replace('Z', '+00:00'))
    except ValueError:
        return None
    if fecha.tzinfo is None:
        fecha = fecha.replace(tzinfo=timezone.utc)
    return fecha.timestamp()


def metadatos_socrata(dataset_id):
    """(código HTTP o None, rowsUpdatedAt en epoch o None) de los metadatos de un dataset Socrata."""
    try:
        r = session.get(f"{SOCRATA_BASE}/api/views/{dataset_id}.json", timeout=30)
        if r.status_code == 200:
            valor = r.json().get('rowsUpdatedAt')
            return 200, (float(valor) if valor else None)
        return r.status_code, None
    except Exception:
        return None, None


def fecha_actualizacion_socrata(dataset_id):
    """rowsUpdatedAt (epoch) de un dataset Socrata, o None si no se puede saber"""
    return metadatos_socrata(dataset_id)[1]


class PuertaCerrada(Exception):
    """La web ha dicho que no (401, 403, 407, 429, 451 o captcha): no se le pide nada más."""


CODIGOS_NEGATIVA = {401, 403, 407, 429, 451}


def comprobar_negativa(r):
    """Lanza PuertaCerrada si la respuesta es una negativa, y ValueError si llega una página en vez de datos
    (guardada, sustituiría a la copia buena)."""
    if r.status_code in CODIGOS_NEGATIVA:
        raise PuertaCerrada(f"HTTP {r.status_code} en {r.url}")
    if 'html' in (r.headers.get('content-type') or '').lower():
        trozo = next(r.iter_content(chunk_size=200_000), b'')
        # Un «no existe» no es una negativa, aunque la plantilla de la web lleve un captcha en el buscador
        if r.status_code not in (404, 410) and b'captcha' in trozo.lower():
            raise PuertaCerrada(f"captcha en {r.url}")
        r.raise_for_status()
        raise ValueError(f"llegó una página web en vez de datos: {r.url}")


def download_with_progress(url, path, desc="", timeout=600, modificado=None, comprobar=None):
    """Descarga un archivo con indicador de progreso.

    modificado: fecha (epoch) de la última actualización en el portal. Si la copia
    local es anterior se vuelve a descargar (antes un archivo ya descargado no se
    actualizaba nunca y los datasets que crecen se quedaban congelados).
    Si el portal no da la fecha (None) la copia local no se salta en silencio: se avisa
    («⚠️ Sin fecha») y se cuenta en el resumen; con DESCARGAR_SIN_FECHA se vuelve a descargar.
    La copia anterior no se machaca: guardar_version la deja en _historico/ si
    el contenido cambió (el RPC y los menores de la Generalitat son ventanas
    móviles de 5 años: lo que sale de la ventana solo queda en esas versiones).
    comprobar: función que mira la respuesta antes de guardarla (comprobar_negativa). Su PuertaCerrada
    sale de aquí: quien llama tiene que dejar de pedir.
    """
    global stats
    
    if not FORCE_DOWNLOAD and path.exists() and path.stat().st_size > 0:
        if modificado is None:
            stats['sin_fecha'] += 1
            copia = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).strftime('%Y-%m-%d')
            if not DESCARGAR_SIN_FECHA:
                log(f"⚠️ Sin fecha: {path.name}: el portal no da la fecha de actualización; se conserva la copia "
                    f"local del {copia} sin saber si el origen cambió (CATALUNA_DESCARGAR_SIN_FECHA=1 la descarga)")
                stats['skipped'] += 1
                stats['sin_fecha_saltados'] += 1
                return True
            log(f"⚠️ Sin fecha: {path.name}: el portal no da la fecha de actualización; se vuelve a descargar "
                f"(copia local del {copia})")
        elif path.stat().st_mtime >= modificado:
            log(f"⏭️ Skip: {path.name}")
            stats['skipped'] += 1
            return True
        else:
            log(f"🔄 {path.name}: actualizado en el portal después de la copia local, se vuelve a descargar")
    
    path.parent.mkdir(parents=True, exist_ok=True)
    # Descargar a un temporal: un archivo cortado no debe quedar como "ya descargado"
    tmp_path = path.with_name(path.name + '.part')
    
    try:
        r = session.get(url, timeout=timeout, stream=True)
        if comprobar:
            comprobar(r)
        r.raise_for_status()
        
        total_size = int(r.headers.get('content-length', 0))
        downloaded = 0
        start_time = time.time()
        
        with open(tmp_path, 'wb') as f:
            for chunk in r.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)
                    
                    if downloaded % (1024 * 1024) < 8192:
                        elapsed = time.time() - start_time
                        speed = downloaded / elapsed / 1024 / 1024 if elapsed > 0 else 0
                        
                        if total_size > 0:
                            pct = downloaded / total_size * 100
                            print(f"\r   ⏳ {downloaded/1024/1024:.1f}MB / {total_size/1024/1024:.1f}MB ({pct:.0f}%) - {speed:.1f}MB/s", end='', flush=True)
                        else:
                            print(f"\r   ⏳ {downloaded/1024/1024:.1f}MB - {speed:.1f}MB/s", end='', flush=True)
        
        print()  # Nueva línea
        
        size = tmp_path.stat().st_size
        if size == 0:
            tmp_path.unlink()
            log(f"❌ Error {desc}: respuesta vacía")
            stats['failed'] += 1
            return False
        
        guardar_version(path, desde=tmp_path)
        stats['downloaded'] += 1
        stats['bytes'] += size
        size_str = f"{size/1024:.1f}KB" if size < 1024*1024 else f"{size/1024/1024:.2f}MB"
        log(f"✅ {desc}: {path.name} ({size_str})")
        return True
        
    except PuertaCerrada:
        stats['failed'] += 1
        tmp_path.unlink(missing_ok=True)
        raise
    except Exception as e:
        print()
        log(f"❌ Error {desc}: {e}")
        stats['failed'] += 1
        tmp_path.unlink(missing_ok=True)
        return False


# Filas por trozo al contar registros: el CSV entero no cabe en memoria (el de concesiones RAISC
# pesa 19 GB y la descarga moría al contarlo)
FILAS_POR_TROZO_CONTEO = 500_000


def count_csv_records(path):
    """Cuenta registros en CSV, por trozos y como texto (solo se usa para informar)"""
    for encoding in ['utf-8', 'latin-1', 'cp1252']:
        for sep in [',', ';', '\t']:
            try:
                total = 0
                for trozo in pd.read_csv(path, encoding=encoding, sep=sep, on_bad_lines='skip', dtype=str,
                                         chunksize=FILAS_POR_TROZO_CONTEO):
                    if len(trozo.columns) <= 1:
                        break
                    total += len(trozo)
                else:
                    return total
            except Exception:
                continue
    return 0


# =============================================================================
# DESCARGAS SOCRATA
# =============================================================================

def download_socrata_datasets(output_dir):
    """Descarga todos los datasets de Socrata"""
    log("\n" + "="*70)
    log("📥 PORTAL TRANSPARENCIA CATALUNYA (Socrata)")
    seleccion = socrata_seleccionados()
    log(f"   {len(seleccion)} datasets a descargar")
    log("="*70)
    
    socrata_dir = output_dir / "01_transparencia_catalunya"
    socrata_dir.mkdir(exist_ok=True)
    
    for i, (dataset_id, (subpath, descripcion)) in enumerate(seleccion.items(), 1):
        log(f"\n[{i}/{len(seleccion)}] 📊 {descripcion}")
        
        # Crear subdirectorio
        full_path = socrata_dir / subpath
        full_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Descargar CSV
        url_csv = f"{SOCRATA_BASE}/api/views/{dataset_id}/rows.csv?accessType=DOWNLOAD"
        path_csv = Path(str(full_path) + ".csv")
        codigo, modificado = metadatos_socrata(dataset_id)
        if modificado is None and dataset_id not in SOCRATA_RETIRADOS:
            log(f"   ⚠️ Metadatos de {dataset_id} sin fecha (rowsUpdatedAt): "
                f"{'sin respuesta' if codigo is None else f'HTTP {codigo}'}")
        if dataset_id in SOCRATA_RETIRADOS:
            if codigo == 404:
                log(f"   🗄️ Retirado en origen: {dataset_id} da HTTP 404 desde {SOCRATA_RETIRADOS[dataset_id]} "
                    f"(no es un fallo; se sigue comprobando)")
                stats['retirados'] += 1
                time.sleep(1)
                continue
            log(f"   ⚠️ {dataset_id} está en SOCRATA_RETIRADOS pero responde (HTTP {codigo}): se descarga; "
                f"quitarlo de la lista")
        
        if download_with_progress(url_csv, path_csv, descripcion, modificado=modificado):
            n = count_csv_records(path_csv)
            if n > 0:
                log(f"   📝 {n:,} registros")
                stats['records'] += n
        
        # Pequeña pausa para no sobrecargar
        time.sleep(1)


def download_socrata_metadata(output_dir):
    """Descarga metadatos de todos los datasets"""
    log("\n" + "="*70)
    log("📥 METADATOS SOCRATA")
    log("="*70)
    
    meta_dir = output_dir / "01_transparencia_catalunya" / "_metadata"
    meta_dir.mkdir(parents=True, exist_ok=True)
    
    for dataset_id, (subpath, _) in socrata_seleccionados().items():
        filename = subpath.split('/')[-1]
        url = f"{SOCRATA_BASE}/api/views/{dataset_id}.json"
        path = meta_dir / f"{filename}_metadata.json"
        
        try:
            r = session.get(url, timeout=30)
            if r.status_code == 200:
                with open(path, 'w', encoding='utf-8') as f:
                    json.dump(r.json(), f, ensure_ascii=False, indent=2)
            elif r.status_code == 404 and dataset_id in SOCRATA_RETIRADOS:
                pass   # retirado en origen: ya consta en la descarga
            else:
                log(f"   ⚠️ Metadatos {dataset_id}: HTTP {r.status_code}")
        except Exception as e:
            log(f"   ⚠️ Metadatos {dataset_id}: {e}")
        
        time.sleep(0.3)
    
    log(f"✅ Metadatos guardados en {meta_dir}")


# =============================================================================
# DESCARGAS BARCELONA
# =============================================================================

def cerrado_bcn(output_dir):
    """Fichero que recuerda que Barcelona dijo que no. Mientras exista no se le pide nada; lo borra una persona."""
    return Path(output_dir) / "02_barcelona" / "CERRADO.txt"


def download_barcelona_datasets(output_dir):
    """Descarga datasets de Open Data Barcelona.

    Si la web dice que no (PuertaCerrada), se para en esa petición, lo apunta en CERRADO.txt y las
    pasadas siguientes no piden nada. Lo ya descargado se conserva."""
    log("\n" + "="*70)
    log("📥 OPEN DATA BARCELONA (CKAN)")
    log(f"   {len(BCN_DATASETS)} datasets a descargar")
    log("="*70)
    
    bcn_dir = output_dir / "02_barcelona"
    bcn_dir.mkdir(exist_ok=True)
    cerrado = cerrado_bcn(output_dir)
    if cerrado.exists():
        log(f"⛔ Barcelona dijo que no: no se le pide nada mientras exista {cerrado}")
        return
    
    for i, (dataset_slug, local_name) in enumerate(BCN_DATASETS.items(), 1):
        log(f"\n[{i}/{len(BCN_DATASETS)}] 📊 {dataset_slug}")
        
        try:
            api_url = f"{BCN_BASE}/data/api/3/action/package_show?id={dataset_slug}"
            r = session.get(api_url, timeout=30)
            comprobar_negativa(r)
            
            if r.status_code == 200:
                data = r.json()
                if data.get('success') and data.get('result'):
                    resources = data['result'].get('resources', [])
                    
                    dataset_dir = bcn_dir / local_name
                    dataset_dir.mkdir(exist_ok=True)
                    rutas_usadas = {}  # ruta -> url, para detectar recursos distintos con el mismo nombre
                    
                    for resource in resources:
                        res_url = resource.get('url') or ''
                        res_name = resource.get('name') or 'unknown'  # CKAN puede devolver null
                        res_format = (resource.get('format') or '').lower()
                        
                        if res_format in ['csv', 'xlsx', 'xls', 'json']:
                            safe_name = "".join(c if c.isalnum() or c in '._-' else '_' for c in res_name)
                            if not safe_name.endswith(f'.{res_format}'):
                                safe_name = f"{safe_name}.{res_format}"
                            
                            path = dataset_dir / safe_name
                            if rutas_usadas.get(path, res_url) != res_url:
                                # Mismo nombre que otro recurso: no saltarlo como "ya descargado"
                                res_id = str(resource.get('id') or '')[:8]
                                path = dataset_dir / f"{Path(safe_name).stem}_{res_id}.{res_format}"
                            rutas_usadas[path] = res_url
                            modificado = epoch_ckan(resource.get('last_modified') or resource.get('metadata_modified'))
                            if download_with_progress(res_url, path, res_name, modificado=modificado,
                                                      comprobar=comprobar_negativa):
                                if res_format == 'csv':
                                    n = count_csv_records(path)
                                    if n > 0:
                                        log(f"   📝 {n:,} registros")
                                        stats['records'] += n
                        
                        time.sleep(0.5)
            else:
                log(f"   ⚠️ HTTP {r.status_code}")
            
        except PuertaCerrada as e:
            cerrado.write_text(f"{datetime.now().strftime('%Y-%m-%d %H:%M')} · {e}\n", encoding='utf-8')
            log(f"   ⛔ Barcelona dice que no: {e}. No se le pide nada más, ni hoy ni en las pasadas siguientes")
            return
        except Exception as e:
            log(f"   ⚠️ Error: {e}")
        
        time.sleep(1)


# =============================================================================
# DATOS ADICIONALES GENCAT
# =============================================================================

def download_gencat_adicional(output_dir):
    """Descarga datos adicionales de Gencat"""
    log("\n" + "="*70)
    log("📥 DATOS ADICIONALES GENCAT")
    log("="*70)
    
    gencat_dir = output_dir / "03_gencat_adicional"
    gencat_dir.mkdir(exist_ok=True)
    
    # Adjudicaciones históricas por año
    adjudicaciones_url = "https://contractacio.gencat.cat/ca/principis/transparencia-bones-practiques/transparencia/adjudicacions-contractuals-plataforma/"
    
    log(f"\n📋 Nota: Datos históricos adicionales disponibles en:")
    log(f"   {adjudicaciones_url}")
    
    # Guardar info
    with open(gencat_dir / "FUENTES_ADICIONALES.txt", 'w', encoding='utf-8') as f:
        f.write("""FUENTES ADICIONALES DE DATOS DE CONTRATACIÓN

1. Adjudicaciones Contractuales Históricas:
   https://contractacio.gencat.cat/ca/principis/transparencia-bones-practiques/transparencia/adjudicacions-contractuals-plataforma/
   
2. Plataforma de Serveis de Contractació Pública:
   https://contractaciopublica.gencat.cat/
   
3. Registre Públic de Contractes:
   https://contractacio.gencat.cat/ca/serveis/registre-public-contractes/

4. Junta Consultiva de Contractació Administrativa:
   https://contractacio.gencat.cat/ca/jcca/

5. Tribunal Català de Contractes del Sector Públic:
   https://tribunalcontractes.gencat.cat/
""")
    
    log(f"✅ Info guardada en {gencat_dir}/FUENTES_ADICIONALES.txt")


# =============================================================================
# MAIN
# =============================================================================

def _lista_categorias(texto, disponibles):
    """'contratacion,convenios' → {'contratacion', 'convenios'}; error si alguna no existe."""
    pedidas = {c.strip() for c in texto.split(',') if c.strip()}
    malas = sorted(pedidas - set(disponibles))
    if malas or not pedidas:
        raise argparse.ArgumentTypeError(
            f"categorías desconocidas: {', '.join(malas) or '(ninguna)'}; hay: {', '.join(sorted(disponibles))}")
    return pedidas


def argumentos(argv):
    parser = argparse.ArgumentParser(description="Descarga los datos públicos de contratación de Catalunya")
    parser.add_argument("--salida", default=None,
                        help=f"carpeta de descarga (por defecto {OUTPUT_DIR}, relativa al directorio actual)")
    parser.add_argument("--descargar-sin-fecha", action="store_true",
                        help="vuelve a descargar los archivos cuyo portal no da la fecha de actualización "
                             "(como CATALUNA_DESCARGAR_SIN_FECHA=1); por defecto se conservan y se avisa")
    parser.add_argument("--categorias", default=None,
                        type=lambda s: _lista_categorias(s, CATEGORIAS_DISPONIBLES),
                        help=f"solo estas categorías, separadas por comas ({', '.join(CATEGORIAS_DISPONIBLES)}); "
                             "Open Data Barcelona va con 'contratacion'. Por defecto, todas")
    return parser.parse_args(list(argv))


def main(argv=()):
    global OUTPUT_DIR, CATEGORIAS, DESCARGAR_SIN_FECHA
    args = argumentos(argv)
    if args.descargar_sin_fecha:
        DESCARGAR_SIN_FECHA = True
    if args.salida is not None:
        OUTPUT_DIR = str(args.salida)
    CATEGORIAS = args.categorias
    start = time.time()
    
    print("\n" + "="*70)
    print("🚀 CATALUÑA - DESCARGA COMPLETA DE DATOS PÚBLICOS v2.0")
    print("="*70)
    print(f"""
Descargando TODOS los datos disponibles:
- {len(SOCRATA_DATASETS)} datasets del Portal Transparencia Catalunya
- {len(BCN_DATASETS)} datasets de Open Data Barcelona
- Datos adicionales de Gencat

Categorías incluidas:
✓ Contratación pública
✓ Subvenciones y ayudas (RAISC)
✓ Convenios y encargos de gestión
✓ Presupuestos y finanzas
✓ Sector público y entidades
✓ Recursos humanos y retribuciones
✓ Geografía y territorio
""")
    print("="*70)
    
    output_dir = Path(OUTPUT_DIR)
    output_dir.mkdir(parents=True, exist_ok=True)
    log(f"📁 {output_dir.absolute()}")
    
    # === DESCARGAS ===
    if CATEGORIAS is not None:
        log(f"🗂️ Solo las categorías: {', '.join(sorted(CATEGORIAS))}")
    download_socrata_datasets(output_dir)
    download_socrata_metadata(output_dir)
    if CATEGORIAS is None or 'contratacion' in CATEGORIAS:
        download_barcelona_datasets(output_dir)
    download_gencat_adicional(output_dir)
    
    # === RESUMEN ===
    elapsed = time.time() - start
    
    print("\n" + "="*70)
    log("📊 RESUMEN FINAL")
    print("="*70)
    log(f"✅ Archivos descargados: {stats['downloaded']}")
    log(f"⏭️ Archivos saltados: {stats['skipped']}")
    log(f"❌ Archivos fallidos: {stats['failed']}")
    log(f"🗄️ Retirados en origen (HTTP 404, ver SOCRATA_RETIRADOS): {stats['retirados']}")
    if stats['sin_fecha']:
        log(f"⚠️ Sin fecha del portal: {stats['sin_fecha']} archivos ya descargados "
            f"({stats['sin_fecha_saltados']} se conservan sin saber si el origen cambió)")
    log(f"📝 Registros totales: {stats['records']:,}")
    log(f"💾 Tamaño total: {stats['bytes']/1024/1024:.2f} MB")
    log(f"⏱️ Tiempo: {elapsed/60:.1f} minutos")
    print("="*70)
    
    # Informe
    with open(output_dir / "INFORME.md", 'w', encoding='utf-8') as f:
        f.write(f"""# CATALUÑA - DATOS PÚBLICOS COMPLETOS
## Informe de descarga v2.0

**Fecha:** {datetime.now().strftime('%Y-%m-%d %H:%M')}

### Estadísticas
- Archivos descargados: {stats['downloaded']}
- Archivos saltados: {stats['skipped']}
- Archivos fallidos: {stats['failed']}
- Retirados en origen (HTTP 404): {stats['retirados']}
- Sin fecha del portal: {stats['sin_fecha']} (se conservan sin saber si el origen cambió: {stats['sin_fecha_saltados']})
- Registros totales: {stats['records']:,}
- Tamaño total: {stats['bytes']/1024/1024:.2f} MB
- Tiempo: {elapsed/60:.1f} minutos

### Estructura de directorios
```
{OUTPUT_DIR}/
├── 01_transparencia_catalunya/
│   ├── 01_contratacion/
│   │   ├── registro_publico_contratos.csv  ⭐ PRINCIPAL
│   │   ├── publicaciones_pscp.csv
│   │   ├── licitaciones_adjudicaciones_curso.csv
│   │   ├── contratacion_programada.csv
│   │   ├── contratacion_emergencia_covid.csv
│   │   ├── resoluciones_tribunal.csv
│   │   ├── adjudicaciones_generalitat.csv
│   │   ├── fase_ejecucion.csv
│   │   ├── contratos_menores_generalitat.csv
│   │   └── adjudicaciones_contractuales_quincenal.csv
│   ├── 02_subvenciones/
│   │   ├── raisc_concesiones.csv
│   │   ├── raisc_convocatorias.csv
│   │   └── convocatorias_subvenciones.csv
│   ├── 03_convenios/
│   │   └── registro_convenios.csv
│   ├── 04_presupuestos/
│   │   ├── evolucion_presupuestos.csv
│   │   ├── presupuestos_aprobados.csv
│   │   ├── ejecucion_mensual_despeses.csv
│   │   ├── ejecucion_mensual_ingressos.csv
│   │   └── ejecucion_consolidado_sector_publico.csv
│   ├── 05_sector_publico/
│   │   ├── registro_sector_publico.csv
│   │   ├── codigos_departamentos_ens.csv
│   │   ├── ens_locals_catalunya.csv
│   │   ├── ajuntaments.csv
│   │   └── composicio_plens.csv
│   ├── 06_recursos_humanos/
│   │   ├── altos_cargos_retribuciones.csv
│   │   ├── retribuciones_funcionarios.csv
│   │   ├── retribuciones_laboral.csv
│   │   └── convocatorias_personal.csv
│   ├── 07_territorio/
│   │   ├── municipis_catalunya_geo.csv
│   │   └── municipis_espanya.csv
│   └── _metadata/
├── 02_barcelona/
│   ├── perfil_contratante/
│   ├── contratos_menores/
│   ├── contratistas/
│   ├── resumen_trimestral/
│   ├── modificaciones_contratos/
│   └── contratos_menores_autorizacion/
└── 03_gencat_adicional/
```

### Datasets por categoría

#### Contratación Pública ({len([k for k in SOCRATA_DATASETS if '01_contratacion' in SOCRATA_DATASETS[k][0]])} datasets)
- Registro Público de Contratos (hb6v-jcbf) - PRINCIPAL
- Publicaciones PSCP (ybgg-dgi6)
- Licitaciones y adjudicaciones en curso (a23c-d6vp; retirado en origen: 404 desde el 28-sep-2026)
- Contratación programada (u9d7-egbx)
- Emergencia COVID-19 (5fq6-4v39)
- Resoluciones Tribunal (dkrd-id95)
- Adjudicaciones Generalitat (nn7v-4yxe)
- Fase ejecución (8idu-wkjv)
- Contratos menores de la Generalitat (qjue-2pk9; importes en céntimos)
- Adjudicaciones quincenales (jxvs-kzbu; retirado en origen: 404 desde el 28-sep-2026)

#### Subvenciones y Ayudas ({len([k for k in SOCRATA_DATASETS if '02_subvenciones' in SOCRATA_DATASETS[k][0]])} datasets)
- RAISC Concesiones (s9xt-n979)
- RAISC Convocatorias (khxn-nv6a)
- Convocatorias subvenciones (3gku-b36y)

#### Convenios ({len([k for k in SOCRATA_DATASETS if '03_convenios' in SOCRATA_DATASETS[k][0]])} datasets)
- Registro Convenios (exh2-diuf)

#### Presupuestos ({len([k for k in SOCRATA_DATASETS if '04_presupuestos' in SOCRATA_DATASETS[k][0]])} datasets)
- Evolución presupuestos (w2cu-rmuv)
- Presupuestos aprobados (yd9k-7jhw)
- Ejecución mensual despeses (ajns-4mi7)
- Ejecución mensual ingressos (42am-vra2)
- Consolidado sector público (wwmk-zys7)

#### Sector Público ({len([k for k in SOCRATA_DATASETS if '05_sector_publico' in SOCRATA_DATASETS[k][0]])} datasets)
- Registro sector público (gr39-ik6u)
- Códigos departamentos (abb9-zcju)
- Ens locals (6nei-4b44)
- Ajuntaments (vevv-8fvw, twhi-gz6x)
- Composició plens (nm3n-3vbj)

#### Recursos Humanos ({len([k for k in SOCRATA_DATASETS if '06_recursos_humanos' in SOCRATA_DATASETS[k][0]])} datasets)
- Alts càrrecs (x9au-abcn)
- Retribucions funcionaris (b4zx-cfga)
- Retribucions laboral (abap-7r6z)
- Taules retributives (3b6m-hrxk)
- Convocatòries personal (a2hm-uzyj)

### Notas
- Los archivos grandes (>100MB) pueden tardar varios minutos
- El Registro Público de Contratos es el dataset principal de contratación
- RAISC contiene todas las subvenciones de Catalunya
- Los datos de Barcelona solo incluyen el Ayuntamiento y Grupo Municipal
""")
    
    log(f"\n📄 Informe: {output_dir}/INFORME.md")
    
    # Crear índice de archivos
    with open(output_dir / "INDICE.txt", 'w', encoding='utf-8') as f:
        f.write("ÍNDICE DE ARCHIVOS DESCARGADOS\n")
        f.write("="*50 + "\n\n")
        
        for root, dirs, files in os.walk(output_dir):
            level = root.replace(str(output_dir), '').count(os.sep)
            indent = ' ' * 2 * level
            f.write(f'{indent}{os.path.basename(root)}/\n')
            subindent = ' ' * 2 * (level + 1)
            for file in sorted(files):
                filepath = Path(root) / file
                size = filepath.stat().st_size
                size_str = f"{size/1024:.1f}KB" if size < 1024*1024 else f"{size/1024/1024:.2f}MB"
                f.write(f'{subindent}{file} ({size_str})\n')
    
    log(f"📋 Índice: {output_dir}/INDICE.txt")

    # Sale con 1 en cada pasada mientras siga cerrada: si no, Barcelona se quedaría parada sin que nadie lo viera.
    # El formato del bloque es el que lee el avisador del servidor (repo licitaciones-vps).
    cerrado = cerrado_bcn(output_dir)
    if (CATEGORIAS is None or 'contratacion' in CATEGORIAS) and cerrado.exists():
        print(f"\nERRORES (1). Si una persona decide volver a pedir, borra {cerrado} "
              "y vuelve a ejecutar el script para reintentarlos:")
        print(f"  - Barcelona cerrada desde {cerrado.read_text(encoding='utf-8').strip()}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
