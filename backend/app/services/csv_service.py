import csv
import io
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

TRANSLIT_MAP = {
    "а": "a", "б": "b", "в": "v", "г": "g", "д": "d", "е": "e", "ё": "e",
    "ж": "zh", "з": "z", "и": "i", "й": "y", "к": "k", "л": "l", "м": "m",
    "н": "n", "о": "o", "п": "p", "р": "r", "с": "s", "т": "t", "у": "u",
    "ф": "f", "х": "h", "ц": "ts", "ч": "ch", "ш": "sh", "щ": "sch",
    "ъ": "", "ы": "y", "ь": "", "э": "e", "ю": "yu", "я": "ya",
}

INT_RE = re.compile(r"^-?\d+$")
NUM_RE = re.compile(r"^-?\d+[.,]\d+$")
BOOL_TRUE = {"true", "yes", "да", "t"}
BOOL_FALSE = {"false", "no", "нет", "f"}

DATE_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d",
    "%d.%m.%Y %H:%M:%S",
    "%d.%m.%Y %H:%M",
    "%d.%m.%Y",
)


def decode_csv_bytes(raw: bytes, encoding: str = "auto") -> tuple[str, str]:
    if encoding and encoding != "auto":
        return raw.decode(encoding), encoding

    for enc in ("utf-8-sig", "cp1251", "latin1"):
        try:
            return raw.decode(enc), enc
        except UnicodeDecodeError:
            continue
    raise ValueError("Не удалось определить кодировку CSV-файла")


def detect_delimiter(text_data: str, delimiter: str = "auto") -> str:
    if delimiter and delimiter != "auto":
        return "\t" if delimiter == "tab" else delimiter

    sample = "\n".join(text_data.splitlines()[:15])
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
        return dialect.delimiter
    except csv.Error:
        first_line = text_data.splitlines()[0] if text_data.splitlines() else ""
        counts = {",": first_line.count(","), ";": first_line.count(";"), "\t": first_line.count("\t")}
        best = max(counts, key=counts.get)
        return best if counts[best] > 0 else ","


def sanitize_column_name(raw_name: str, index: int, used: set[str]) -> str:
    lowered = raw_name.strip().lower()
    translit = "".join(TRANSLIT_MAP.get(ch, ch) for ch in lowered)
    cleaned = re.sub(r"[^a-z0-9_]+", "_", translit).strip("_")
    if not cleaned or cleaned[0].isdigit():
        cleaned = f"col_{cleaned or index + 1}"

    candidate = cleaned[:60]
    suffix = 2
    while candidate in used:
        candidate = f"{cleaned[:55]}_{suffix}"
        suffix += 1
    used.add(candidate)
    return candidate


def _parse_datetime(val: str) -> datetime | None:
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1]
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def infer_pg_type(values: list[str]) -> str:
    non_empty = [v.strip() for v in values if v is not None and v.strip() != ""]
    if not non_empty:
        return "TEXT"

    sample = non_empty[:500]

    if all(v.lower() in BOOL_TRUE or v.lower() in BOOL_FALSE for v in sample):
        return "BOOLEAN"

    if all(INT_RE.match(v) for v in sample):
        return "BIGINT"

    if all(INT_RE.match(v) or NUM_RE.match(v) for v in sample):
        return "NUMERIC"

    if all(_parse_datetime(v) is not None for v in sample):
        return "TIMESTAMP"

    return "TEXT"


def cast_value(raw_val: str | None, pg_type: str):
    if raw_val is None:
        return None
    s = raw_val.strip()
    if s == "":
        return None

    if pg_type == "BIGINT":
        return int(s)
    if pg_type == "NUMERIC":
        try:
            return Decimal(s.replace(",", "."))
        except InvalidOperation:
            return None
    if pg_type == "BOOLEAN":
        low = s.lower()
        if low in BOOL_TRUE:
            return True
        if low in BOOL_FALSE:
            return False
        raise ValueError(f"Некорректное булево значение: {s!r}")
    if pg_type == "TIMESTAMP":
        dt = _parse_datetime(s)
        if dt is None:
            raise ValueError(f"Некорректная дата/время: {s!r}")
        return dt
    return s


def parse_csv_content(raw: bytes, delimiter: str = "auto", encoding: str = "auto") -> dict:
    if not raw:
        raise ValueError("Файл пуст")

    text_data, used_encoding = decode_csv_bytes(raw, encoding)
    used_delimiter = detect_delimiter(text_data, delimiter)

    reader = csv.reader(io.StringIO(text_data), delimiter=used_delimiter)
    rows = [row for row in reader if any(cell.strip() != "" for cell in row)]
    if not rows:
        raise ValueError("В CSV-файле не найдены данные")

    raw_headers = rows[0]
    data_rows = rows[1:]
    if not raw_headers:
        raise ValueError("Не найдена строка заголовков")

    used_names: set[str] = set()
    columns: list[dict] = []

    for idx, raw_h in enumerate(raw_headers):
        col_name = sanitize_column_name(raw_h, idx, used_names)
        col_values = [r[idx] if idx < len(r) else "" for r in data_rows]
        pg_type = infer_pg_type(col_values)
        has_nulls = any(v.strip() == "" for v in col_values) if data_rows else True

        columns.append(
            {
                "original_name": raw_h.strip() or f"column_{idx + 1}",
                "column_name": col_name,
                "target_data_type": pg_type,
                "is_nullable": has_nulls,
            }
        )

    normalized_rows: list[list[str | None]] = []
    col_count = len(columns)
    for r in data_rows:
        padded = r[:col_count] + [""] * max(0, col_count - len(r))
        normalized_rows.append(padded)

    return {
        "encoding": used_encoding,
        "delimiter": used_delimiter,
        "columns": columns,
        "rows": normalized_rows,
        "total_rows": len(normalized_rows),
    }