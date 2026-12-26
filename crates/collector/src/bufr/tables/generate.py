#!/usr/bin/env python3
"""Builds the BUFR tables for the decoder: *.csv next to the script.

    generate.py <folder with the CSV files of https://github.com/wmo-im/BUFR4> <folder with the ecCodes tables>

The second folder has the element.table files from definitions/bufr/tables/0 of the ecmwf/eccodes
repository: dwd.table (local/8/78/0) and 13.table … 20.table (wmo/<version>). The WMO tables are
under the MIT licence, the ecCodes tables under Apache 2.0.
"""

import csv
import glob
import pathlib
import re
import sys

wmo, eccodes = map(pathlib.Path, sys.argv[1:3])
here = pathlib.Path(__file__).parent


def kind(unit):
    if unit == "CCITT IA5":
        return "s"
    return "c" if re.match(r"(code|flag) table|common code", unit, re.I) else "n"


def eccodes_table(path):
    table = {}
    for line in open(path, encoding="utf-8"):
        if line.strip() and not line.startswith("#"):
            fields = line.split("|")
            unit, *numbers = map(str.strip, fields[4:8])
            table[fields[0]] = (*numbers, kind(unit))
    return table


elements = {}
for path in sorted(glob.glob(str(wmo / "BUFRCREX_TableB_en_*.csv"))):
    for row in csv.DictReader(open(path, encoding="utf-8-sig")):
        keys = ("BUFR_Scale", "BUFR_ReferenceValue", "BUFR_DataWidth_Bits")
        elements[row["FXY"]] = (*(row[k].strip() for k in keys), kind(row["BUFR_Unit"]))
with open(here / "b.csv", "w") as out:
    out.write("# FXY,scale,reference value,bits,kind (n: number, c: code or flags, s: string)\n")
    for fxy, element in sorted(elements.items()):
        out.write(",".join((fxy, *element)) + "\n")

with open(here / "b_dwd.csv", "w") as out:
    out.write("# Local elements of DWD (centre 78), the format is that of b.csv\n")
    for fxy, element in eccodes_table(eccodes / "dwd.table").items():
        out.write(",".join((fxy, *element)) + "\n")

with open(here / "b_old.csv", "w") as out:
    out.write("# What elements were like in earlier versions of the tables: the version, then as in b.csv\n")
    for version in range(13, 21):
        for fxy, element in sorted(eccodes_table(eccodes / f"{version}.table").items()):
            if fxy in elements and element[:3] != elements[fxy][:3]:
                out.write(",".join((str(version), fxy, *element)) + "\n")

sequences = {}
for path in sorted(glob.glob(str(wmo / "BUFR_TableD_en_*.csv"))):
    for row in csv.DictReader(open(path, encoding="utf-8-sig")):
        sequences.setdefault(row["FXY1"], []).append(row["FXY2"])
with open(here / "d.csv", "w") as out:
    out.write("# FXY of a sequence and what it consists of\n")
    for fxy, parts in sorted(sequences.items()):
        out.write(f"{fxy},{' '.join(parts)}\n")
