"""Open Data Barcelona (scripts/ccaa_cataluna.py): si la web dice que no, se para en esa petición, lo recuerda
en CERRADO.txt, conserva lo descargado y la pasada sale con 1. Con un servidor local; sin red."""
import http.server
import importlib.util
import json
import threading
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
CSV = b"a,b\n1,2\n"


@pytest.fixture
def cat(monkeypatch):
    spec = importlib.util.spec_from_file_location("ccaa_cataluna_no", REPO_ROOT / "scripts" / "ccaa_cataluna.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m.time, "sleep", lambda s: None)
    m.BCN_DATASETS = {"uno": "uno", "dos": "dos"}
    m.session.trust_env = False
    for nombre in ("download_socrata_datasets", "download_socrata_metadata", "download_gencat_adicional"):
        monkeypatch.setattr(m, nombre, lambda carpeta: None)
    return m


@pytest.fixture
def web(cat):
    """Cada conjunto tiene a.csv y b.csv. web.di[ruta] = (código, tipo, cuerpo) cambia una respuesta."""
    class Web:
        di, pedidas = {}, []
    w = Web()
    w.di, w.pedidas = {}, []

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            ruta = self.path.replace("/data/api/3/action/package_show?id=", "/api/")
            w.pedidas.append(ruta)
            if ruta in w.di:
                codigo, tipo, cuerpo = w.di[ruta]
            elif ruta.startswith("/api/"):
                n = ruta[5:]
                cuerpo = json.dumps({"success": True, "result": {"resources": [
                    {"url": f"{cat.BCN_BASE}/{n}/{f}.csv", "name": f"{f}.csv", "format": "CSV",
                     "last_modified": "2099-01-01T00:00:00"} for f in "ab"]}}).encode()
                codigo, tipo = 200, "application/json"
            else:
                codigo, tipo, cuerpo = 200, "text/csv", CSV
            self.send_response(codigo)
            self.send_header("Content-Type", tipo)
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    cat.BCN_BASE = f"http://127.0.0.1:{srv.server_port}"
    yield w
    srv.shutdown()
    srv.server_close()


def _pasada(cat, salida):
    return cat.main(["--salida", str(salida), "--categorias", "contratacion"])


def test_sin_negativas_baja_todo_y_sale_con_0(cat, web, tmp_path):
    assert _pasada(cat, tmp_path) == 0
    assert web.pedidas == ["/api/uno", "/uno/a.csv", "/uno/b.csv", "/api/dos", "/dos/a.csv", "/dos/b.csv"]
    assert not cat.cerrado_bcn(tmp_path).exists()


@pytest.mark.parametrize("codigo", [401, 403, 407, 429, 451])
def test_un_no_en_un_fichero_para_la_web_y_se_recuerda(cat, web, tmp_path, codigo, capsys):
    buena = tmp_path / "02_barcelona" / "uno" / "a.csv"
    buena.parent.mkdir(parents=True)
    buena.write_bytes(b"copia,buena\n1,2\n")
    web.di["/uno/a.csv"] = (codigo, "text/html", b"no")
    assert _pasada(cat, tmp_path) == 1
    assert web.pedidas == ["/api/uno", "/uno/a.csv"]                 # ni b.csv ni el segundo conjunto
    assert f"HTTP {codigo}" in cat.cerrado_bcn(tmp_path).read_text(encoding="utf-8")
    assert buena.read_bytes() == b"copia,buena\n1,2\n"
    assert not list(tmp_path.rglob("*.part"))
    assert "vuelve a ejecutar el script para reintentarlos" in capsys.readouterr().out

    web.pedidas.clear()
    web.di.clear()
    assert _pasada(cat, tmp_path) == 1                                # sigue avisando…
    assert web.pedidas == []                                          # …sin pedir nada
    cat.cerrado_bcn(tmp_path).unlink()
    assert _pasada(cat, tmp_path) == 0 and len(web.pedidas) == 6      # la reabre una persona


@pytest.mark.parametrize("ruta", ["/api/uno", "/uno/a.csv"])
@pytest.mark.parametrize("respuesta", [(403, "application/json", b"{}"),
                                       (200, "text/html; charset=utf-8", b"<html>Resol el CAPTCHA</html>")])
def test_tambien_en_la_ficha_y_con_captcha(cat, web, tmp_path, ruta, respuesta):
    web.di[ruta] = respuesta
    assert _pasada(cat, tmp_path) == 1
    assert web.pedidas[-1] == ruta


@pytest.mark.parametrize("respuesta", [(404, "text/html", b"no hay"), (404, "text/html", b"no hay <script src=recaptcha>"),
                                       (500, "text/html", b"error"),
                                       (200, "text/html", b"<html>en obras</html>"),
                                       (200, "text/html", b"<html>" + b"en obras " * 60_000)])
def test_lo_que_no_es_un_no_no_cierra_ni_pisa_la_copia(cat, web, tmp_path, respuesta):
    buena = tmp_path / "02_barcelona" / "uno" / "a.csv"
    buena.parent.mkdir(parents=True)
    buena.write_bytes(b"copia,buena\n1,2\n")
    web.di["/uno/a.csv"] = respuesta
    assert _pasada(cat, tmp_path) == 0
    assert len(web.pedidas) == 6 and buena.read_bytes() == b"copia,buena\n1,2\n"
