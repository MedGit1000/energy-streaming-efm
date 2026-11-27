"""Rassembler les preuves d'une campagne dans une archive à renvoyer.

    python3 scripts/export_validation.py validation-AAAAMMJJ-HHMMSS

L'archive contient reports/<campagne>/ et les dossiers reports/<campagne>-*/ des runs :
dézippée à la racine du projet, le tableau de bord (make dashboard) relit ces runs.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from zipfile import ZIP_DEFLATED, ZipFile

SUITE = re.compile(r"validation-\d{8}-\d{6}")
EVIDENCE_SUFFIXES = {".json", ".log", ".txt", ".md", ".csv", ".tsv", ".png", ".jpg", ".jpeg", ".pdf"}


def export(reports: Path, suite: str) -> Path:
    if not SUITE.fullmatch(suite):
        raise ValueError("Identifiant de campagne attendu : validation-AAAAMMJJ-HHMMSS (reports/campagne.env)")
    campaign = reports / suite
    if not campaign.is_dir() or campaign.is_symlink():
        raise ValueError(f"Dossier de campagne introuvable : {campaign}")

    directories = [campaign, *sorted(reports.glob(f"{suite}-*"))]
    evidence = []
    for directory in directories:
        if directory.is_symlink() or not directory.is_dir():
            continue
        for entry in sorted(directory.rglob("*")):
            if entry.is_symlink() or not entry.is_file() or entry.suffix.lower() not in EVIDENCE_SUFFIXES:
                continue
            relative = entry.relative_to(reports)
            if any(part.startswith(".") for part in relative.parts):
                continue
            evidence.append((entry, Path("reports") / relative))
    if not evidence:
        raise ValueError(f"Aucune preuve trouvée pour {suite}")

    target = reports / f"{suite}-results.zip"
    with NamedTemporaryFile(dir=reports, suffix=".zip", delete=False) as handle:
        temporary = Path(handle.name)
    try:
        with ZipFile(temporary, "w", compression=ZIP_DEFLATED) as archive:
            archive.writestr("export-manifest.json", json.dumps({
                "campaign": suite,
                "exported_at_utc": datetime.now(timezone.utc).isoformat(),
                "files": [name.as_posix() for _, name in evidence],
            }, indent=2) + "\n")
            for source, name in evidence:
                archive.write(source, name.as_posix())
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", help="Identifiant de la campagne (reports/campagne.env)")
    args = parser.parse_args()
    try:
        print(export(Path("reports"), args.suite))
    except (OSError, ValueError) as error:
        parser.exit(1, f"Export impossible : {error}\n")
