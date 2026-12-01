"""Arma la carpeta de ENTREGA: un repositorio Git limpio, separado del repositorio de trabajo.

    python scripts/preparar_entrega.py ../pulso_entrega

Que hace:
1. Recorre los commits del repositorio de trabajo en orden y, por cada uno, crea un commit equivalente en
   la carpeta de entrega con el mismo mensaje, autor y fecha (la historia es la real, no una inventada).
2. Solo copia archivos de la LISTA BLANCA (codigo, configuracion, pruebas, documentacion, resultados).
   Nunca copia el paquete de datos, el enunciado, logs, tablas Delta ni caches.
3. Limpia en las versiones viejas del perfilado las lineas que tenian filas literales del paquete.
4. Si en el repositorio de trabajo hay cambios sin commit, NO continua (primero hay que hacer commit).
5. Al final verifica la carpeta de entrega: busca rutas prohibidas, archivos grandes y lineas con forma de
   datos crudos del paquete fuera de tests/. Si encuentra algo, falla.

El repositorio de trabajo no se modifica. La carpeta destino se recrea desde cero en cada ejecucion.
Solo usa la biblioteca estandar (corre con el Python del equipo, sin Docker).
"""
import fnmatch
import os
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path

ORIGEN = Path(__file__).resolve().parents[1]

LISTA_BLANCA = [
    ".gitignore", ".gitattributes", "README.md", "DECISIONES.md", "HALLAZGOS_CALIDAD.md", "DISENO.md",
    "USO_DE_IA.md", "PLAN.md", "requirements.txt", "pytest.ini", "docker-compose.yml",
    "pyproject.toml", "databricks.yml",
    "docker/*", "conf/*", "src/*", "tests/*", "scripts/*", "docs/*", "resultados/*",
    "infra/*",
]
PROHIBIDOS = [
    "dataset_pulso_ESENCIAL-2026/*", "*.zip", "*.pdf", "pdf.txt", "*.log", "data/*", "spark-warehouse/*",
    "metastore_db/*", "*__pycache__*", "*.pyc", ".pytest_cache/*", ".venv/*",
    "*.tfstate", "*.tfstate.*", "*.tfvars", "*.tfplan", "*/.terraform/*", "dist/*", "build/*", ".databricks/*",
]
TAMANO_MAXIMO = 2_000_000          # bytes: los CSV de resultados pesan KB; algo de MB seria un dato crudo

# Lineas con forma de datos crudos del paquete (fuera de tests/, donde los datos son sinteticos).
PATRONES_DATOS = [
    re.compile(r'"key"\s*:\s*\{\s*"trx_id"'),                           # mensaje CDC Debezium
    re.compile(r"^\d{7};F\d{6,};"),                                       # fila CSV de MX
    re.compile(r"^\s+2026-\d{2}-\d{2} \{'segmento'"),                     # historia de comercio del perfilado
    re.compile(r"^trx_mx_\d{8}\.csv \[\("),                               # filas MX del perfilado
]


def git(*args, cwd=ORIGEN, env=None, texto=True):
    r = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=texto, env=env,
                       encoding="utf-8" if texto else None)
    if r.returncode != 0:
        raise SystemExit(f"git {' '.join(args)} fallo:\n{r.stderr}")
    return r.stdout


def permitido(ruta: str) -> bool:
    if any(fnmatch.fnmatch(ruta, p) for p in PROHIBIDOS):
        return False
    return any(fnmatch.fnmatch(ruta, p) for p in LISTA_BLANCA)


def sanear(ruta: str, contenido: bytes) -> bytes:
    """Quita lineas con filas literales del paquete (solo en la version detallada del perfilado)."""
    if not ruta.startswith("docs/detallado/"):
        return contenido
    lineas = contenido.decode("utf-8", errors="replace").splitlines(keepends=True)
    limpias = []
    for l in lineas:
        if any(p.search(l) for p in PATRONES_DATOS):
            continue
        if l.startswith("ejemplo historia comercio"):
            limpias.append("ejemplo de historia de un comercio: (valores omitidos por confidencialidad)\n")
            continue
        limpias.append(l)
    return "".join(limpias).encode("utf-8")


def _quitar_solo_lectura(funcion, ruta, _info):
    """En Windows Git deja .git/objects en solo lectura y rmtree falla con WinError 5: se quita el atributo
    y se reintenta la operacion."""
    os.chmod(ruta, stat.S_IWRITE)
    funcion(ruta)


def borrar_arbol(ruta: Path):
    shutil.rmtree(ruta, onerror=_quitar_solo_lectura)


def vaciar(destino: Path):
    for hijo in destino.iterdir():
        if hijo.name == ".git":
            continue
        borrar_arbol(hijo) if hijo.is_dir() else hijo.unlink()


def escribir_arbol(commit: str, destino: Path) -> int:
    vaciar(destino)
    n = 0
    for ruta in git("ls-tree", "-r", "--name-only", commit).splitlines():
        if not permitido(ruta):
            continue
        contenido = subprocess.run(["git", "show", f"{commit}:{ruta}"], cwd=ORIGEN, capture_output=True).stdout
        archivo = destino / ruta
        archivo.parent.mkdir(parents=True, exist_ok=True)
        archivo.write_bytes(sanear(ruta, contenido))
        n += 1
    return n


def verificar(destino: Path) -> list:
    problemas = []
    for raiz, dirs, archivos in os.walk(destino):
        if ".git" in dirs:
            dirs.remove(".git")
        for nombre in archivos:
            p = Path(raiz) / nombre
            rel = p.relative_to(destino).as_posix()
            if any(fnmatch.fnmatch(rel, x) for x in PROHIBIDOS):
                problemas.append(f"ruta prohibida: {rel}")
            if p.stat().st_size > TAMANO_MAXIMO:
                problemas.append(f"archivo grande ({p.stat().st_size} bytes): {rel}")
            if rel.startswith("tests/") or rel.startswith("scripts/preparar_entrega"):
                continue
            try:
                for i, l in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
                    if any(pt.search(l) for pt in PATRONES_DATOS):
                        problemas.append(f"posible dato del paquete en {rel}:{i}")
                        break
            except UnicodeDecodeError:
                pass
    return problemas


def main():
    destino = Path(sys.argv[1] if len(sys.argv) > 1 else ORIGEN.parent / "pulso_entrega").resolve()
    if destino == ORIGEN or ORIGEN in destino.parents:
        raise SystemExit("la carpeta de entrega debe estar FUERA del repositorio de trabajo")
    pendientes = [l for l in git("status", "--porcelain").splitlines() if permitido(l[3:].strip().strip('"'))]
    if pendientes:
        raise SystemExit("hay cambios sin commit en el repositorio de trabajo (haz commit primero):\n  "
                         + "\n  ".join(pendientes[:20]))

    if destino.exists():
        borrar_arbol(destino)
    destino.mkdir(parents=True)
    git("init", "-b", "main", cwd=destino)

    commits = git("rev-list", "--reverse", "HEAD").split()
    for c in commits:
        autor, correo, fecha_a, fecha_c, *msg = git("show", "-s", "--format=%an%n%ae%n%aI%n%cI%n%B", c).splitlines()
        n = escribir_arbol(c, destino)
        git("add", "-A", cwd=destino)
        if not git("status", "--porcelain", cwd=destino).strip():
            continue                                          # commit sin cambios en archivos de entrega
        env = {**os.environ, "GIT_AUTHOR_NAME": autor, "GIT_AUTHOR_EMAIL": correo, "GIT_AUTHOR_DATE": fecha_a,
               "GIT_COMMITTER_NAME": autor, "GIT_COMMITTER_EMAIL": correo, "GIT_COMMITTER_DATE": fecha_c}
        git("commit", "-q", "-m", "\n".join(msg).strip(), cwd=destino, env=env)
        print(f"  {c[:7]} -> {n} archivos: {msg[0] if msg else ''}")

    problemas = verificar(destino)
    if problemas:
        print("\nVERIFICACION FALLIDA:")
        for p in problemas:
            print("  -", p)
        sys.exit(1)
    print(f"\nEntrega lista en {destino}")
    print(git("log", "--oneline", cwd=destino))
    print("Verificacion: sin rutas prohibidas, sin archivos grandes, sin filas del paquete fuera de tests/.")


if __name__ == "__main__":
    main()
