import re
from pathlib import Path


SQL_ROOT = Path(__file__).resolve().parents[1] / 'sql'
PLACEHOLDER = re.compile(r'\{\{([a-z_]+)\}\}')

SECTION_HEADER = re.compile(r'^-- name: ([a-z][a-z_0-9]*)[ \t]*$', re.MULTILINE)


def render(path, *, section=None, **parameters):
    statement = path.read_text(encoding='utf-8')
    if section is not None:
        headers = list(SECTION_HEADER.finditer(statement))
        matches = [index for index, header in enumerate(headers) if header[1] == section]
        if len(matches) != 1:
            raise ValueError(f"{path}: expected exactly one SQL section named {section!r}")
        index = matches[0]
        end = headers[index + 1].start() if index + 1 < len(headers) else len(statement)
        statement = statement[headers[index].end():end].strip().removesuffix(';').rstrip()
        if not statement:
            raise ValueError(f"{path}: SQL section {section!r} is empty")
    return PLACEHOLDER.sub(lambda match: str(parameters[match[1]]), statement).strip()
