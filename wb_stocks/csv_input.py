import csv
import io
import re
import stat
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path


# Maximum in the Wildberries stock update schema.
MAX_AMOUNT = 100_000


class InputError(Exception):
    pass


def identity(path: Path):
    try:
        info = path.stat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode):
        raise InputError("read_error")
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def issue(code, barcodes=(), lines=(), **details):
    return {"code": code, "barcodes": list(barcodes), "lines": list(lines), **details}


@dataclass(frozen=True)
class Entry:
    amount: int
    lines: list[int]


@dataclass(frozen=True)
class Snapshot:
    rows: int
    entries: dict[str, Entry]
    issues: list[dict]
    duplicates: int
    stamp: tuple


def read_snapshot(path: Path):
    try:
        before = identity(path)
        if before is None:
            raise InputError("missing")
        data = path.read_bytes()
        if identity(path) != before:
            raise InputError("changed")
        reader = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), delimiter=";", strict=True)
        header = next(reader, None)
        if header is None:
            raise InputError("empty")
        if header != ["баркод", "остаток"]:
            raise InputError("header")
        grouped = defaultdict(list)
        issues = []
        rows = 0
        while True:
            line = reader.line_num + 1
            row = next(reader, None)
            if row is None:
                break
            rows += 1
            if len(row) != 2:
                issues.append(issue("columns", lines=[line]))
                continue
            barcode, amount = (value.strip() for value in row)
            if not re.fullmatch(r"[0-9]{13}", barcode):
                issues.append(issue("barcode", [barcode], [line]))
                continue
            significant = amount.lstrip("0") or "0"
            if not re.fullmatch(r"[0-9]+", amount) or len(significant) > len(str(MAX_AMOUNT)) or int(significant) > MAX_AMOUNT:
                issues.append(issue("amount", [barcode], [line], value=amount))
                continue
            grouped[barcode].append((int(significant), line))
    except (OSError, UnicodeError, csv.Error) as exc:
        raise InputError("read_error") from exc
    entries = {}
    duplicates = 0
    for barcode, items in grouped.items():
        lines = [line for _, line in items]
        amounts = {amount for amount, _ in items}
        if len(amounts) > 1:
            issues.append(issue("csv_conflict", [barcode], lines, values=sorted(amounts)))
        else:
            entries[barcode] = Entry(items[0][0], lines)
            duplicates += len(items) - 1
    issues.sort(key=lambda item: item["lines"][0])
    return Snapshot(rows, entries, issues, duplicates, before)
