"""Scala lexical escaping, deliberately separate from HTML/JSON escaping."""

import re

BASE_PACKAGE = "com.worxbend.obs.websocket.client.protocol"
_ASCII_TRIM = "".join(chr(i) for i in range(33))
_WHITESPACE = re.compile(r"[ \t\n\x0b\f\r\u2028\u2029]+")
_UNICODE_ESCAPE = re.compile(r"\\(u+[0-9a-fA-F]{4})")


def quote(value: str) -> str:
    parts = []
    for char in value:
        if char == '"':
            parts.append('\\"')
        elif char == "\\":
            parts.append("\\\\")
        elif ord(char) < 32:
            parts.append(f"\\u{ord(char):04x}")
        else:
            parts.append(char)
    return '"' + "".join(parts) + '"'


def collapse(value: str) -> str:
    # java.lang.String.trim and Java's default ASCII \s, not Python's Unicode strip.
    trimmed = value.strip(_ASCII_TRIM)
    # Scala supports nested block comments and processes Unicode escapes before
    # tokenization. Neutralize openers and raw escape introducers as well.
    collapsed = _WHITESPACE.sub(" ", trimmed)
    escaped = _UNICODE_ESCAPE.sub(r"\\ \1", collapsed)
    return escaped.replace("/*", "/ *").replace("*/", "* /")
