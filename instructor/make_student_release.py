"""Build dist/week08_student_release.zip: the lab without solutions, secrets or generated data.

Run: docker compose exec lakehouse-lab python /workspace/instructor/make_student_release.py
"""
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "dist" / "week08_student_release.zip"
# An allow-list: a new private file stays private unless it is added here.
INCLUDE = ["README.md", "compose.yaml", "Dockerfile", ".gitignore", ".gitattributes",
           "data/README.md", "student", "scripts", "problem_set", "lakehouse-platform"]
SKIP_DIRS = {"__pycache__", "target", "logs", "dbt_packages", ".git"}
TOP = "week08_data_lakehouse_lab"


def wanted(path):
    parts = path.relative_to(ROOT).parts
    return (path.is_file() and not SKIP_DIRS.intersection(parts)
            and path.name not in {".env", ".user.yml"}
            and not path.name.endswith((".pyc", ".local.md")))


def content(path):
    data = path.read_bytes()
    if path.suffix == ".sh":
        return data.replace(b"\r\n", b"\n")
    if path == ROOT / "README.md":
        # The instructor section links to files that students do not get.
        return data.split(b"## For instructors")[0].rstrip() + b"\n"
    return data


def main():
    files = []
    for name in INCLUDE:
        item = ROOT / name
        files += sorted(item.rglob("*")) if item.is_dir() else [item]
    files = [f for f in files if wanted(f)]

    starter = (ROOT / "problem_set" / "pipeline.py").read_text(encoding="utf-8")
    if starter.count("raise NotImplementedError(") != 5:
        raise SystemExit("problem_set/pipeline.py is not the untouched starter. Restore it first.")

    TARGET.parent.mkdir(exist_ok=True)
    with zipfile.ZipFile(TARGET, "w", zipfile.ZIP_DEFLATED) as archive:
        for f in files:
            archive.writestr(f"{TOP}/{f.relative_to(ROOT).as_posix()}", content(f))
    print(f"{len(files)} files written to {TARGET}")


if __name__ == "__main__":
    main()
