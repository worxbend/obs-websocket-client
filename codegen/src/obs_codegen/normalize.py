"""Resolve schema semantics once, independently of rendering and filesystem I/O."""

import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass

from .errors import GenerationError
from .masks import numeric_expressions
from .metadata import validate_documentation
from .model import (
    EnumConstant,
    EnumDefinition,
    EventDefinition,
    Field,
    InventoryEntry,
    NormalizedSchema,
    RequestCategory,
    RequestDefinition,
)
from .scala import quote
from .schema import Overrides, Schema, SchemaEnum, SchemaField

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_NUMERIC_VALUE = re.compile(r"-?[0-9]+")
_OBJECT_MEMBERS = frozenset(
    {
        "equals",
        "hashCode",
        "toString",
        "getClass",
        "clone",
        "finalize",
        "notify",
        "notifyAll",
        "wait",
        "synchronized",
        "asInstanceOf",
        "isInstanceOf",
        "eq",
        "ne",
    }
)
_KEYWORDS = frozenset(
    "abstract case catch class def do else enum export extends false final finally for "
    "forSome given if implicit import lazy match new null object override package private "
    "protected return sealed super then this throw trait true try type val var while with "
    "yield _ as derives end extension infix inline opaque open transparent using".split()
)
_TYPE_HELPERS = frozenset(
    "String Long Int Boolean BigDecimal Unit Any Nothing Option Some None Vector Map "
    "Either Left Right Request Event Field JsonObject JsonValue ProtocolError ValueCodec "
    "NestedFields EventSelector RawRequest Catalog RequestApi RequestExecutor".split()
)
_COMPANION_MEMBERS = _OBJECT_MEMBERS | {"apply", "unapply", "fromProduct", "tupled", "curried"}
_RESERVED = _OBJECT_MEMBERS | frozenset(
    {
        "toJson",
        "decodeResponse",
        "copy",
        "productPrefix",
        "productArity",
        "productElement",
        "productIterator",
        "canEqual",
        "productElementName",
        "productElementNames",
    }
)
_ENVELOPE = frozenset({"requestType", "requestData", "eventType", "eventData"})


@dataclass(frozen=True, slots=True)
class TypeMapping:
    scala_type: str
    codec: str
    placeholder: str


_TYPES = {
    "String": TypeMapping("String", "ValueCodec.string", '""'),
    "Number": TypeMapping("BigDecimal", "ValueCodec.number", "BigDecimal(0)"),
    "Boolean": TypeMapping("Boolean", "ValueCodec.boolean", "false"),
    "Object": TypeMapping("JsonObject", "ValueCodec.obj", "JsonObject.empty"),
    "Any": TypeMapping("JsonValue", "ValueCodec.json", "JsonValue.Null"),
    "Array<Object>": TypeMapping(
        "Vector[JsonObject]", "ValueCodec.array(ValueCodec.obj)", "Vector.empty"
    ),
    "Array<String>": TypeMapping(
        "Vector[String]", "ValueCodec.array(ValueCodec.string)", "Vector.empty"
    ),
}


def renamed(name: str) -> str:
    return "payload" + name[0].upper() + name[1:] if name in _ENVELOPE else name


def reject_duplicates(kind: str, names: Iterable[str]) -> None:
    duplicates = sorted(name for name, count in Counter(names).items() if count > 1)
    if duplicates:
        raise GenerationError(f"Duplicate {kind} names in schema: {', '.join(duplicates)}")


def validate_identifier(owner: str, kind: str, name: str) -> None:
    if not name:
        raise GenerationError(f"Empty field name at {owner}.{kind}")
    if name == "_" or not all(_IDENTIFIER.fullmatch(segment) for segment in name.split(".")):
        raise GenerationError(f"Invalid Scala identifier at {owner}.{kind}.{name}")
    if (
        name in _RESERVED
        or name == (owner + "Response" if kind == "response" else owner)
        or name in {"data", "ValueCodec", "JsonObject", "NestedFields", "Map", "Right", "Field"}
        or (kind == "request" and name in {"validate", "executor", "requests"})
    ):
        raise GenerationError(
            f"Field name at {owner}.{kind}.{name} collides with a generated member"
        )


def _validate_type_name(kind: str, name: str) -> None:
    # Type names become filenames and unquoted Scala names. Never allow paths/code.
    if (
        not _IDENTIFIER.fullmatch(name)
        or name in _KEYWORDS
        or name in _TYPE_HELPERS
        or (kind in {"request", "event"} and name in {"data", "decode", "minimal", "selector"})
    ):
        raise GenerationError(f"Invalid generated {kind} name: {name!r}")


def _fields(
    owner: str, kind: str, fields: tuple[SchemaField, ...], nullable: frozenset[str]
) -> tuple[Field, ...]:
    reject_duplicates(f"field of {owner}.{kind}", (renamed(field.name) for field in fields))
    result = []
    for field in fields:
        validate_identifier(owner, kind, field.name)
        mapping = _TYPES.get(field.value_type)
        if mapping is None:
            raise GenerationError(
                f"Unsupported schema type: {field.value_type} at {owner}.{kind}.{field.name}"
            )
        accepts_null = f"{owner}.{kind}.{field.name}" in nullable
        description = [field.description]
        if field.restrictions is not None:
            description.append(f"Restrictions: {field.restrictions}")
        if field.optional_behavior is not None:
            description.append(f"When omitted: {field.optional_behavior}")
        result.append(
            Field(
                field.name,
                renamed(field.name),
                mapping.scala_type,
                mapping.codec,
                field.optional,
                accepts_null,
                " ".join(part for part in description if part),
                "None" if accepts_null else mapping.placeholder,
            )
        )
    return tuple(result)


def category_name(category: str) -> str:
    words = category.split(" ")
    name = words[0] + "".join(word[:1].upper() + word[1:] for word in words[1:])
    return "configuration" if name == "config" else name


def _categories(requests: tuple[RequestDefinition, ...]) -> tuple[RequestCategory, ...]:
    groups: dict[str, list[RequestDefinition]] = {}
    for request in requests:
        groups.setdefault(request.category, []).append(request)
    names = {category: category_name(category) for category in groups}
    reject_duplicates("category", names.values())
    reject_duplicates(
        "category class",
        (name[:1].upper() + name[1:] + "Api" for name in names.values()),
    )
    result = []
    for category, members in sorted(groups.items()):
        name = names[category]
        validate_identifier("RequestApi", "category", name)
        if (
            "." in name
            or name in _KEYWORDS
            or name in {"request", "catalog", "requests", "events", "enums"}
        ):
            raise GenerationError(f"Invalid generated category name: {name!r}")
        class_name = name[0].upper() + name[1:] + "Api"
        _validate_type_name("category class", class_name)
        reject_duplicates(f"method in {class_name}", (member.method_name for member in members))
        for member in members:
            if (
                member.method_name in _KEYWORDS
                or member.method_name in _OBJECT_MEMBERS
                or member.method_name == "executor"
            ):
                raise GenerationError(
                    f"Invalid generated category method: {class_name}.{member.method_name}"
                )
        result.append(RequestCategory(name, class_name, tuple(members)))
    return tuple(result)


def _enum(enumeration: SchemaEnum) -> EnumDefinition:
    name = enumeration.name
    reject_duplicates(
        f"identifier of enum {name}", (entry.identifier for entry in enumeration.entries)
    )
    for entry in enumeration.entries:
        if (
            not _IDENTIFIER.fullmatch(entry.identifier)
            or entry.identifier == "_"
            or entry.identifier in _COMPANION_MEMBERS
            or entry.identifier == name
        ):
            raise GenerationError(f"Invalid enum identifier at {name}.{entry.identifier}")
    values = tuple(entry.value for entry in enumeration.entries)
    if "" in values:
        raise GenerationError(f"Enum {name} has an empty enum value (JSON null in the schema)")
    textual = tuple(
        value for value in values if not (_NUMERIC_VALUE.fullmatch(value) or value.startswith("("))
    )
    if textual and len(textual) != len(values):
        raise GenerationError(
            f"Enum {name} mixes numeric/bitmask and string values: {', '.join(sorted(textual))}"
        )
    scala_type = "String" if textual else "Long"
    numeric = numeric_expressions(enumeration) if scala_type == "Long" else ()
    constants = []
    for index, entry in enumerate(enumeration.entries):
        raw = entry.value
        if scala_type == "String":
            expression = quote(raw)
        else:
            expression = numeric[index]
        constants.append(EnumConstant(entry.identifier, expression, entry.description))
    return EnumDefinition(name, scala_type, tuple(constants))


def normalize(schema: Schema, overrides: Overrides) -> NormalizedSchema:
    """Validate catalog-wide invariants, then resolve ordered immutable definitions."""
    for kind, names in (
        ("request", tuple(request.name for request in schema.requests)),
        ("event", tuple(event.name for event in schema.events)),
        ("enum", tuple(enumeration.name for enumeration in schema.enums)),
    ):
        reject_duplicates(kind, names)
        for name in names:
            _validate_type_name(kind, name)
    for doc in tuple(request.documentation for request in schema.requests) + tuple(
        event.documentation for event in schema.events
    ):
        validate_documentation(doc)
    request_names = {request.name for request in schema.requests}
    collisions = sorted(
        name + "Response" for name in request_names if name + "Response" in request_names
    )
    if collisions:
        raise GenerationError(
            f"Request names collide with generated response classes: {', '.join(collisions)}"
        )
    keys = {
        f"{request.name}.{kind}.{field.name}"
        for request in schema.requests
        for kind, fields in (
            ("request", request.request_fields),
            ("response", request.response_fields),
        )
        for field in fields
    } | {f"{event.name}.event.{field.name}" for event in schema.events for field in event.fields}
    nullable = frozenset(overrides.nullable_fields)
    unmatched = sorted(nullable - keys)
    if unmatched:
        raise GenerationError(f"Unmatched nullableFields overrides: {', '.join(unmatched)}")
    requests = tuple(
        RequestDefinition(
            request.name,
            _fields(request.name, "request", request.request_fields, nullable),
            _fields(request.name, "response", request.response_fields, nullable),
            request.documentation,
            request.category,
            request.name[0].lower() + request.name[1:],
        )
        for request in sorted(schema.requests, key=lambda request: request.name)
    )
    events = tuple(
        EventDefinition(
            event.name,
            _fields(event.name, "event", event.fields, nullable),
            event.documentation,
        )
        for event in sorted(schema.events, key=lambda event: event.name)
    )
    enums = tuple(
        _enum(enumeration)
        for enumeration in sorted(schema.enums, key=lambda enumeration: enumeration.name)
    )
    inventory = tuple(
        InventoryEntry(
            "request",
            request.name,
            request.documentation.initial_version,
            "; ".join(
                field.restrictions
                for field in request.request_fields
                if field.restrictions is not None
            ),
        )
        for request in schema.requests
    ) + tuple(
        InventoryEntry(
            "event",
            event.name,
            event.documentation.initial_version,
            "; ".join(
                field.restrictions for field in event.fields if field.restrictions is not None
            ),
        )
        for event in schema.events
    )
    return NormalizedSchema(requests, events, enums, _categories(requests), inventory)
