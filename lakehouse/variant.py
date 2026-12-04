"""Вариант 8: Программист, разработчик Frontend, те же правила, что в ДЗ3 (dz3/hhmr/variant.py)

роль «Программист, разработчик» и в названии
- frontend в любом написании, или
- React / Vue / Angular без признаков мобильной, fullstack или бэкенд-вакансии
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

ROLE = "Программист, разработчик"

# в Java \b зависит от версии JDK и в 17 учитывает кириллицу,
# а в ДЗ3 граница слова была по ASCII (re.ASCII в Python, RE2 в DuckDB) - пишем её явно
_B = "(?<![A-Za-z0-9_])"
_E = "(?![A-Za-z0-9_])"

FRONTEND_RE = r"front[ \t\-–_]*end|фронт[ \t\-–]*[еэ]нд"
FRAMEWORK_RE = r"react|vue|angular"
NOT_FRONTEND_RE = (
    rf"native|mobile|мобильн|{_B}ios{_E}|android|flutter|swift|kotlin"
    r"|full[ \t\-–_]*stack|фул+[ \t\-–]*стек"
    r"|back[ \t\-–_]*end|б[эе]к[ \t\-–]*[еэ]нд|node|nest"
    rf"|python|django|php|laravel|symfony|\.net|{_B}net{_E}|[cс]#|{_B}java{_E}"
    rf"|golang|{_B}go{_E}|ruby|rails|spring|1с|bitrix|битрикс"
)

# пробельные символы как в ДЗ3: \s у Java и Python разный, поэтому перечислены явно
WS_RE = r"[ \t\n\r\f\x0B]+"


def is_variant(role: Column, name: Column) -> Column:
    low = F.lower(name)
    return (role == ROLE) & (
        low.rlike(FRONTEND_RE) | (low.rlike(FRAMEWORK_RE) & ~low.rlike(NOT_FRONTEND_RE))
    )


def parse_skills(raw: Column) -> Column:
    """'React; TypeScript;  react' -> ['react', 'typescript']: без пустых и дублей, по алфавиту"""
    parts = F.transform(F.split(F.coalesce(raw, F.lit("")), ";"),
                        lambda s: F.lower(F.trim(F.regexp_replace(s, WS_RE, " "))))
    return F.array_sort(F.array_distinct(F.filter(parts, lambda s: s != "")))
