"""Сборка PDF отчёта из HTML через Edge в headless-режиме (Windows)

uv run --no-project python report/build.py report/DZ6_Larkin.html
"""
import subprocess
import sys
from pathlib import Path

EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"


def main():
    html = Path(sys.argv[1]).resolve()
    pdf = html.with_suffix(".pdf")
    subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
                    f"--print-to-pdf={pdf}", html.as_uri()], check=True, timeout=120)
    print(f"{pdf}: {pdf.stat().st_size / 1024:.0f} KiB")


if __name__ == "__main__":
    main()
