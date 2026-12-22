# Copyright 2022 J.P. Morgan Chase & Co.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
# specific language governing permissions and limitations under the License.


"""
Module to generate Avro schemas for Python types/classes
"""

from __future__ import annotations

import abc
import collections.abc
import dataclasses
import datetime
import decimal
import enum
import inspect
import re
import sys
import types
import uuid
from contextvars import ContextVar
from enum import StrEnum
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Dict,
    Final,
    ForwardRef,
    List,
    Literal,
    NotRequired,
    Optional,
    Tuple,
    Type,
    Union,
    get_args,
    get_origin,
    get_type_hints,
)

import meteorjson as orjson
import more_itertools
import typeguard

import py_avro_schema._typing
from py_avro_schema._alias import get_aliases, get_field_aliases_and_actual_type

if TYPE_CHECKING:
    # Pydantic not necessarily required at runtime
    import pydantic
    import pydantic.fields

if sys.version_info >= (3, 10):
    from typing import is_typeddict
else:
    from typing_extensions import is_typeddict

JSONStr = str
JSONObj = Dict[str, Any]
JSONArray = List[Any]
JSONType = Union[JSONStr, JSONObj, JSONArray]

NamesType = List[str]

RUNTIME_TYPE_KEY = "_runtime_type"
REF_ID_KEY = "__id"
REF_DATA_KEY = "__data"
SYMBOL_REGEX = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class TDMissingMarker(str):
    """
    Custom Typed Dict missing marker to indicate values that are in the annotations but not present at runtime.
    We are using a custom subclass string type to be able to differentiate them when creating schemas.
    See `py_avro_schema._schemas.TypedDictSchema._record_field` and `UnionSchema._validate_union`
    """

    ...


class BytesTDMissingMarker(bytes):
    """
    Similar to `TDMissingMarker` above, but is required for Typed Dict that have non-required values in `bytes`, as Avro
    is unable to manage Unions of `string` and `bytes`.
    """

    ...


TD_MISSING_MARKER = TDMissingMarker("__td_missing__")
BYTES_TD_MISSING_MARKER = BytesTDMissingMarker(b"__td_missing__")


class TypeNotSupportedError(TypeError):
    """Error raised when a Avro schema cannot be generated for a given Python type"""


class Option(enum.Flag):
    """
    Schema generation options

    Options can be passed in to the function :func:`py_avro_schema.generate`. Multiple values are specified like this::

       Option.INT_32 | Option.FLOAT_32
    """

    #: Format JSON data using 2 spaces indentation
    JSON_INDENT_2 = orjson.OPT_INDENT_2

    #: Sort keys in JSON data

    JSON_SORT_KEYS = orjson.OPT_SORT_KEYS

    #: Append a newline character at the end of the JSON data
    JSON_APPEND_NEWLINE = orjson.OPT_APPEND_NEWLINE  # type: ignore

    #: Use ``int`` schemas (32-bit) instead of ``long`` schemas (64-bit) for Python :class:`int`.
    INT_32 = enum.auto()

    #: Use ``float`` schemas (32-bit) instead of ``double`` schemas (64-bit) for Python class :class:`float`.
    FLOAT_32 = enum.auto()

    #: Use milliseconds instead of microseconds precision for (date)time schemas
    MILLISECONDS = enum.auto()

    #: Mandate default values to be specified for all dataclass fields. This option may be used to enforce default
    #: values on Avro record fields to support schema evolution/resolution.
    DEFAULTS_MANDATORY = enum.auto()

    #: Model ``Dict[str, Any]`` fields as string schemas instead of byte schemas (with logical type ``json``, to support
    #: JSON serialization inside Avro).
    LOGICAL_JSON_STRING = enum.auto()

    #: Do not populate namespaces automatically based on the package a Python class is defined in.
    NO_AUTO_NAMESPACE = enum.auto()

    #: Automatically populate namespaces using full (dotted) module names instead of top-level package names.
    AUTO_NAMESPACE_MODULE = enum.auto()

    #: Do not populate ``doc`` schema attributes based on Python docstrings
    NO_DOC = enum.auto()

    #: Use an alias specified as part of a class instead of the class name itself.
    #: This currently affects Pydantic models only.
    #: See https://docs.pydantic.dev/dev/api/config/#pydantic.config.ConfigDict.title
    USE_CLASS_ALIAS = enum.auto()

    #: Use the alias specified in a class field instead of the field/attribute name itself.
    #: This currently affects Pydantic models only.
    #: See https://docs.pydantic.dev/dev/api/fields/#pydantic.fields.Field
    USE_FIELD_ALIAS = enum.auto()

    #: TypedDict marked with ``total=False`` are valid structures when a field is missing. When of the field is also
    # optional, we need to have a way to distinguish between a `None` and a non-set field. With this option, the type
    # of each field is extended with `string`. This way, clients can add markers (e.g., `__td_missing__`) to discern
    # the two cases.
    MARK_NON_TOTAL_TYPED_DICTS = enum.auto()

    #: Adds a _runtime_type field to the record schemas that contains the name of the class
    ADD_RUNTIME_TYPE_FIELD = enum.auto()

    #: Add an __id field to records to track the id of mutable objects
    ADD_REFERENCE_ID = enum.auto()

    # Use deterministic default values for volatile types like datetime or strings like UUIDs. Non-deterministic
    # factories might a problem when comparing schemas, as they change every time a schema is generated by definition.
    DETERMINISTIC_DEFAULTS = enum.auto()

    #: Wraps lists and maps into a record type
    WRAP_INTO_RECORDS = enum.auto()


JSON_OPTIONS = [opt for opt in Option if opt.name and opt.name.startswith("JSON_")]


_SCHEMA_CLASSES: list[type] = []


def register_schema(cls: type | None = None, *, priority: int = 0):
    """
    Decorator to register a class as a known ``Schema``
    It also accept a priority value to sort the list of schemas. Default schemas have priority 0.

    Schema classes are instantiated when calling ``schema``. Example use::

      @register_schema
      class MySchema(Schema):
          @classmethod
          def handles_type(cls, py_type: Type) -> bool:
              ...
          ...
    """

    def _wrapper(_cls):
        """Wrapper function to attach priority and sort the list of schemas."""
        _cls.__py_avro_priority = priority
        _SCHEMA_CLASSES.append(_cls)
        return _cls

    return _wrapper if not cls else _wrapper(cls)


def avro_name(cls: Type) -> str:
    """A subclass must opt in explicitly, even when its base has a stable name."""
    return vars(cls).get("__avro_name__", cls.__name__)


_name_owners: ContextVar[Optional[dict[str, Type]]] = ContextVar("_name_owners", default=None)


def schema(
    py_type: Type,
    namespace: Optional[str] = None,
    names: Optional[NamesType] = None,
    options: Option = Option(0),
    processing: set[type] | None = None,
) -> JSONType:
    """
    Generate and return an Avro schema for a given Python type

    This function is called recursively, traversing the type tree down to primitive type leaves

    :param py_type:   The type/class to generate the schema for.
    :param namespace: The Avro namespace to add to all named schemas.
    :param names:     Sequence of Avro schema names to track previously defined named schemas.
    :param options:   Schema generation options as defined by :class:`Option` enum values. Specify multiple values like
                      this: ``Option.INT_32 | Option.FLOAT_32``.
    """
    if names is None:
        names = []
    token = _name_owners.set({})
    try:
        schema_obj = _schema_obj(py_type, namespace=namespace, options=options, processing=processing)
        return schema_obj.data(names=names)
    finally:
        _name_owners.reset(token)


def _fullname_for_forward_ref(py_type: Type, namespace: Optional[str], options: Option) -> str:
    """Computes the fully-qualified name to be used in a ForwardRef ot break cycles."""
    name = avro_name(py_type)
    if namespace is None and Option.NO_AUTO_NAMESPACE not in options:
        module = inspect.getmodule(py_type)
        if module and module.__name__ != "builtin":
            if Option.AUTO_NAMESPACE_MODULE in options:
                namespace = module.__name__
            else:
                namespace = module.__name__.split(".", 1)[0]
    return f"{namespace}.{name}" if namespace else name


def _schema_obj(
    py_type: Type,
    namespace: Optional[str] = None,
    options: Option = Option(0),
    processing: set[type] | None = None,
) -> "Schema":
    """
    Dispatch to relevant schema classes

    :param py_type:   The Python class to generate a schema for.
    :param namespace: The Avro namespace to add to schemas.
    :param options:   Schema generation options.
    """
    processing = processing or set()
    # If py_type is currently being processed further up the stack, emit a ForwardRef to break the cycle
    unwrapped = _type_from_annotated(py_type)
    if unwrapped in processing and hasattr(unwrapped, "__name__"):
        py_type = ForwardRef(_fullname_for_forward_ref(unwrapped, namespace, options))  # type: ignore
    # Find concrete Schema subclasses defined in the current module
    for schema_class in sorted(_SCHEMA_CLASSES, key=lambda c: getattr(c, "__py_avro_priority", 0)):
        # Find the first schema class that handles py_type
        schema_obj = schema_class(py_type, namespace=namespace, options=options, processing=processing)  # type: ignore
        if schema_obj:
            return schema_obj
    raise TypeNotSupportedError(f"Cannot generate Avro schema for Python type {py_type}")


# See https://avro.apache.org/docs/1.11.1/specification/#names
_AVRO_NAME_PATTERN = re.compile(r"^[A-Za-z]([A-Za-z0-9_])*$")
_UUID_PATTERN = re.compile(r"^[0-9a-f]{8}(?:-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})?$", re.IGNORECASE)


def is_valid_datetime(string: str) -> bool:
    """Checks is a given string is a valid datetime timestamp"""
    try:
        datetime.datetime.fromisoformat(string)
        return True
    except ValueError:
        return False


def validate_name(value: str) -> str:
    """Validate (and return) whether a given string is a valid Avro name"""
    if not re.match(_AVRO_NAME_PATTERN, value):
        raise ValueError(f"'{value}' is not a valid Avro name")
    return value


class Schema(abc.ABC):
    """Schema base"""

    def __new__(
        cls,
        py_type: Type,
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        Create an instance of this schema class if it handles py_type

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        if cls.handles_type(py_type):
            return super().__new__(cls)
        else:
            return None

    def __init__(
        self,
        py_type: Type,
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        A schema base

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        :param processing: Internal parameter to track types currently being processed (for circular references).
        """
        self.py_type = py_type
        self.options = options
        self._namespace = namespace  # Namespace override
        self.processing = processing or set()

    @property
    def namespace_override(self) -> Optional[str]:
        """Manually set namespace, if any"""
        return self._namespace

    @property
    def namespace(self) -> Optional[str]:
        """The namespace, taking into account auto-namespace options and any override"""
        if self._namespace is None and Option.NO_AUTO_NAMESPACE not in self.options:
            module = inspect.getmodule(self.py_type)
            if module and module.__name__ != "builtin":
                if Option.AUTO_NAMESPACE_MODULE in self.options:
                    return module.__name__
                else:
                    return module.__name__.split(".", 1)[0]  # top-level package
        return self._namespace  # The override

    @abc.abstractmethod
    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""

    @classmethod
    @abc.abstractmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""

    def make_default(self, py_default: Any) -> Any:
        """
        Return an Avro schema compliant default value for a given Python value

        Typically the Avro JSON schema default value is the same type as the Python type. But if required, this method
        could be overridden in subclasses.
        """
        return py_default

    def _wrap_as_record(
        self,
        names: NamesType,
        build_inner: collections.abc.Callable[[NamesType], JSONObj],
    ) -> JSONType:
        """
        Wrap a container schema into an Avro record with ``__id`` and ``__data`` fields. The wrapper's
        fullname is reserved in ``names`` before internal data is computed. This is to avoid a recursive inner type
        to be expanded again (as the wrapper is).
        """
        record_name = _avro_name_for_type(_type_from_annotated(self.py_type))
        fullname = f"{self.namespace}.{record_name}" if self.namespace else record_name
        if fullname in names:
            return fullname
        names.append(fullname)
        record_schema: JSONObj = {
            "type": "record",
            "name": record_name,
            "fields": [
                {"name": REF_ID_KEY, "type": ["null", "long"], "default": None},
                {"name": REF_DATA_KEY, "type": build_inner(names)},
            ],
        }
        if self.namespace:
            record_schema["namespace"] = self.namespace
        return record_schema


@register_schema
class PrimitiveSchema(Schema):
    """An Avro primitive schema for a given Python type"""

    # TODO: implement make_default for bool

    primitive_types = [
        # Tuple of (Python type, whether to include subclasses too, Avro schema)
        (bool, True, "boolean"),
        (bytes, True, "bytes"),
        (float, True, "double"),  # Return "double" (64 bit) schema for Python floats by default
        (int, True, "long"),  # Return "long" (64 bit) schema for Python integers by default
        (str, False, "string"),  # :class:`StrSubclassSchema` handles string subclasses
        (type(None), False, "null"),
    ]

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return any(
            _is_class(py_type, type_, include_subclasses=include_subclasses)
            for type_, include_subclasses, _ in cls.primitive_types
        )

    def data(self, names: NamesType) -> JSONStr:
        """Return the schema data"""
        if Option.INT_32 in self.options and issubclass(self.py_type, int):
            # If option is set to use 32 bit integers, return "int" schema instead of "double
            return "int"
        elif Option.FLOAT_32 in self.options and issubclass(self.py_type, float):
            # If option is set to use 32 bit floats, return "float" schema instead of "double"
            return "float"
        else:
            # We're guaranteed a match since :meth:`handles_types` applies first
            return next(
                data
                for type_, include_subclasses, data in self.primitive_types
                if _is_class(self.py_type, type_, include_subclasses=include_subclasses)
            )


@register_schema
class StrSubclassSchema(Schema):
    """An Avro string schema for a Python subclass of str, with a custom property referencing the class' fullname"""

    @classmethod
    def handles_type(cls, py_type: Type[str]) -> bool:
        """Whether this schema class can represent a given Python class"""
        return (
            inspect.isclass(py_type)
            and issubclass(py_type, str)
            and py_type is not str
            # Enums are always modelled as enum schemas, even when subclassing str
            and not issubclass(py_type, enum.Enum)
        )

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        fullname = avro_name(self.py_type)
        if self.namespace:
            fullname = f"{self.namespace}.{fullname}"
        return {
            "type": "string",
            "namedString": fullname,  # Custom property since "string" is not a named schema in Avro schema spec
        }


@register_schema
class LiteralSchema(Schema):
    """An Avro schema of any type for a Python Literal type, e.g. ``Literal[""]``"""

    def __init__(
        self,
        py_type: Type[Any],
        namespace: Optional[str] = None,
        options: Option = Option(0),
        **kwargs,
    ):
        """
        An Avro schema of any type for a Python Literal type, e.g. ``Literal[""]``

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options)
        py_type = _type_from_annotated(py_type)
        # For now we support Literals with the same type only. Potentially we could explose multiple literal types into
        # an Avro Union schema, but that may not be something that anyone would every want to use...
        try:
            (literal_type,) = {type(literal_value) for literal_value in get_args(py_type)}
        except ValueError:  # Too many values to unpack
            raise TypeError("Cannot generate Avro schema for Python typing.Literal with mixed type values")

        self.literal_value_schema = _schema_obj(literal_type, namespace=namespace, options=options)

    @classmethod
    def handles_type(cls, py_type: Type[Any]) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        return get_origin(py_type) is Literal

    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""
        return self.literal_value_schema.data(names=names)


@register_schema
class FinalSchema(Schema):
    """An Avro schema for Python ``typing.Final``"""

    def __init__(
        self,
        py_type: Type,
        namespace: Optional[str] = None,
        options: Option = Option(0),
        **kwargs,
    ):
        """An Avro schema for Python ``typing.Final``"""
        super().__init__(py_type, namespace, options)
        py_type = _type_from_annotated(py_type)
        try:
            real_type = get_args(py_type)[0]
        except IndexError:
            raise TypeError("Can't generate Avro schema from Python typing.Final without a type parameter")
        self.real_schema = _schema_obj(real_type, namespace=namespace, options=options)

    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""
        return self.real_schema.data(names=names)

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        return get_origin(py_type) is Final or py_type is Final


@register_schema
class TypeAsJSONSchema(Schema):
    """
    An Avro string schema representing a Python Dict[str, Any], List[Dict[str, Any]] or List[Any] assuming
    JSON serialization
    """

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return is_logically_json(py_type)

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        type_ = "string" if Option.LOGICAL_JSON_STRING in self.options else "bytes"
        return {
            "type": type_,
            "logicalType": "json",
        }

    def make_default(self, py_default: Any) -> str:
        """Return an Avro schema compliant default value for a given Python value"""
        return orjson.dumps(py_default).decode()


@register_schema
class UUIDSchema(Schema):
    """An Avro string schema representing a Python UUID object"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return _is_class(py_type, uuid.UUID)

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        return {
            "type": "string",
            "logicalType": "uuid",
        }

    def make_default(self, py_default: uuid.UUID) -> str:
        """
        Return an Avro schema compliant default value for a given Python value

        In case of a UUID, it is difficult to imagine how we could create default values other than an empty string. For
        schema evolution purposes, one might want to specify a default. And in a Python class, one is most likely to
        want a default that actually generates a random UUID.
        """
        return ""


@register_schema
class DateSchema(Schema):
    """An Avro logical type date schema for a given Python date type"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return _is_class(py_type, datetime.date) and not _is_class(py_type, datetime.datetime)

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        return {"type": "int", "logicalType": "date"}

    def make_default(self, py_default: datetime.date) -> int:
        """Return an Avro schema compliant default value for a given Python value"""
        if Option.DETERMINISTIC_DEFAULTS in self.options:
            return 0
        return (py_default - datetime.date(1970, 1, 1)).days


@register_schema
class TimeSchema(Schema):
    """An Avro logical type time (microseconds precision) schema for a given Python time type"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return _is_class(py_type, datetime.time)

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        logical_type = "time-millis" if Option.MILLISECONDS in self.options else "time-micros"
        type_by_logical_type = {
            "time-millis": "int",
            "time-micros": "long",
        }
        return {"type": type_by_logical_type[logical_type], "logicalType": logical_type}

    def make_default(self, py_default: datetime.time) -> int:
        """Return an Avro schema compliant default value for a given Python value"""
        if Option.DETERMINISTIC_DEFAULTS in self.options:
            return 0
        # Force UTC as we're concerned only about time diffs
        dt1 = datetime.datetime(1, 1, 1, tzinfo=datetime.timezone.utc)
        dt2 = datetime.datetime.combine(datetime.datetime(1, 1, 1), py_default, tzinfo=datetime.timezone.utc)
        return int((dt2 - dt1).total_seconds() * 1e6)


@register_schema
class DateTimeSchema(Schema):
    """An Avro logical type timestamp (microseconds precision) schema for a given Python datetime type"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return _is_class(py_type, datetime.datetime)

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        logical_type = "timestamp-millis" if Option.MILLISECONDS in self.options else "timestamp-micros"
        return {"type": "long", "logicalType": logical_type}

    def make_default(self, py_default: datetime.datetime) -> int:
        """Return an Avro schema compliant default value for a given Python value"""
        if Option.DETERMINISTIC_DEFAULTS in self.options:
            return 0
        if not py_default.tzinfo:
            raise TypeError(f"Default {py_default!r} must be timezone-aware")
        return int((py_default - datetime.datetime.fromtimestamp(0, tz=datetime.timezone.utc)).total_seconds() * 1e6)


@register_schema
class TimeDeltaSchema(Schema):
    """An Avro logical type duration schema for a given Python timedelta type"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return _is_class(py_type, datetime.timedelta)

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        return {
            "type": "fixed",
            "name": "datetime.timedelta",
            "size": 12,
            "logicalType": "duration",
        }

    def make_default(self, py_default: datetime.timedelta) -> str:
        """Return an Avro schema compliant default value for a given Python value"""
        raise ValueError(
            f"Defaults for {self.__class__} not currently supported. Use union with null-schema instead and default "
            f"value `None`"
        )


@register_schema
class ForwardSchema(Schema):
    """A forward/circular reference which in Avro is just the schema name"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return isinstance(py_type, (str, ForwardRef))

    def data(self, names: NamesType) -> JSONStr:
        """Return the schema data"""
        if isinstance(self.py_type, str):
            return self.py_type  # In Python you can forward ref using a string literal
        else:
            assert isinstance(self.py_type, ForwardRef)
            return self.py_type.__forward_arg__  # Or using a ForwardRef object containing the same string literal


@register_schema
class DecimalSchema(Schema):
    """
    An Avro bytes, logical decimal schema for a Python :class:`decimal.Decimal`

    For this to work, users must annotate variables with like so::

       >>> import decimal
       >>> from typing import Annotated
       >>> my_decimal: Annotated[decimal.Decimal, (4, 2)] = decimal.Decimal("12.34")
    """

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        # Here we are greedy: we catch any decimal.Decimal. However, data() might fail if the annotation is not correct.
        return (
            _is_class(py_type, decimal.Decimal)  # Using DecimalMeta
            or get_origin(py_type) is decimal.Decimal  # Deprecated: DecimalType
        )

    @classmethod
    def _decimal_meta(cls, py_type: Type) -> py_avro_schema._typing.DecimalMeta:
        """Return a decimal precision and scale for type, if possible"""
        origin = get_origin(py_type)
        args = get_args(py_type)
        if origin is Annotated and args and args[0] is decimal.Decimal:
            # Annotated[decimal.Decimal, pas.DecimalMeta(4, 2)]
            try:
                # At least one of the annotations should be a DecimalMeta object
                (meta,) = (arg for arg in args[1:] if isinstance(arg, py_avro_schema._typing.DecimalMeta))
            except ValueError:  # not enough/too many values to unpack
                raise TypeError(f"{py_type} is not annotated with a single 'py_avro_schema.DecimalMeta' object")
            return meta
        elif origin is decimal.Decimal:
            # Deprecated pas.DecimalType[4, 2]
            if cls._validate_meta_tuple(args):
                return py_avro_schema._typing.DecimalMeta(precision=args[0], scale=args[1])
            else:
                raise TypeError(f"{py_type} is not annotated with a tuple of integers (precision, scale)")
        else:
            # Anything else is not a supported decimal type
            raise TypeError(f"{py_type} is not a decimal type")

    @staticmethod
    def _validate_meta_tuple(tuple_: Tuple) -> bool:
        """Checks whether a given tuple is a tuple of (precision, scale)"""
        return len(tuple_) == 2 and all(isinstance(item, int) for item in tuple_)

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        meta = self._decimal_meta(self.py_type)
        data_ = {
            "type": "bytes",
            "logicalType": "decimal",
            "precision": meta.precision,
        }
        if meta.scale is not None:  # Avro spec: scale is optional, equals to zero when omitted
            data_["scale"] = meta.scale
        return data_

    def make_default(self, py_default: decimal.Decimal) -> str:
        """Return an Avro schema compliant default value for a given Python value"""
        meta = self._decimal_meta(self.py_type)
        scale = meta.scale or 0  # Scale is optional in Avro and should be interpreted as zero when omitted
        sign, digits, exp = py_default.as_tuple()
        assert isinstance(exp, int)  # for mypy
        if len(digits) > meta.precision:
            raise ValueError(
                f"Default value {py_default} has precision {len(digits)} which is greater than the schema's precision "
                f"{meta.precision}"
            )
        delta = exp + scale
        if delta < 0:
            raise ValueError(
                f"Default value {py_default} has scale {-exp} which is greater than the schema's scale {scale}"
            )

        unscaled_datum = 0
        for digit in digits:
            unscaled_datum = (unscaled_datum * 10) + digit
        unscaled_datum = 10**delta * unscaled_datum
        bytes_req = (unscaled_datum.bit_length() + 8) // 8
        if sign:
            unscaled_datum = -unscaled_datum
        return r"\u" + unscaled_datum.to_bytes(bytes_req, byteorder="big", signed=True).hex()


# Recursive schemas ----------------------------------------------------------------------------------------------------


@register_schema
class SequenceSchema(Schema):
    """An Avro array schema for a given Python sequence"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        origin = get_origin(py_type)
        return _is_class(origin, collections.abc.Sequence)

    def __init__(
        self,
        py_type: Type[collections.abc.MutableSequence],
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro array schema for a given Python sequence

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        py_type = _type_from_annotated(py_type)
        args = get_args(py_type)  # TODO: validate if args has exactly 1 item?
        self.items_schema = _schema_obj(args[0], namespace=namespace, options=options, processing=self.processing)

    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""
        if Option.WRAP_INTO_RECORDS not in self.options:
            return {"type": "array", "items": self.items_schema.data(names=names)}
        return self._wrap_as_record(
            names,
            lambda n: {"type": "array", "items": self.items_schema.data(names=n)},
        )

    def make_default(self, py_default: collections.abc.Sequence) -> JSONType:
        """Return an Avro schema compliant default value for a given Python Sequence

        :param py_default: The Python sequence to generate a default value for.
        """
        list_default = [self.items_schema.make_default(item) for item in py_default]
        if Option.WRAP_INTO_RECORDS in self.options:
            return {REF_ID_KEY: None, REF_DATA_KEY: list_default}
        return list_default


@register_schema
class SetSchema(SequenceSchema):
    """An Avro array schema for a given Python set"""

    @classmethod
    def handles_type(cls, py_type: type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        origin = get_origin(py_type)
        return _is_class(origin, collections.abc.MutableSet)

    def __init__(
        self,
        py_type: type[collections.abc.MutableSet],
        namespace: str | None = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro array schema for a given Python sequence

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)  # type: ignore


@register_schema
class DictSchema(Schema):
    """An Avro map schema for a given Python mapping"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        origin = get_origin(py_type)
        args = get_args(py_type)
        # TODO: should we return false if args does not have 2 items?
        return _is_class(origin, collections.abc.Mapping) and args[1] != Any  # dict values must be strongly typed

    def __init__(
        self,
        py_type: Type[collections.abc.MutableMapping],
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro map schema for a given Python mapping

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        :param processing: Internal parameter to track types currently being processed (for circular references).
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        py_type = _type_from_annotated(py_type)
        args = get_args(py_type)
        if args[0] != str and not issubclass(args[0], StrEnum):
            raise TypeError(f"Cannot generate Avro mapping schema for Python dictionary {py_type} with non-string keys")
        self.values_schema = _schema_obj(args[1], namespace=namespace, options=options, processing=self.processing)

    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""
        if Option.WRAP_INTO_RECORDS not in self.options:
            return {"type": "map", "values": self.values_schema.data(names=names)}
        return self._wrap_as_record(
            names,
            lambda n: {"type": "map", "values": self.values_schema.data(names=n)},
        )

    def make_default(self, py_default: Any) -> JSONType:
        """Return an Avro schema compliant default value for a given Python value"""
        if Option.WRAP_INTO_RECORDS in self.options:
            return {REF_ID_KEY: None, REF_DATA_KEY: py_default}
        return py_default


@register_schema
class UnionSchema(Schema):
    """An Avro union schema for a given Python union type"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        origin = get_origin(py_type)

        # Support for `X | Y` syntax available in Python 3.10+
        # equivalent to `typing.Union[X, Y]`
        union_type = getattr(types, "UnionType", None)
        if union_type:
            return origin == Union or origin == union_type
        return origin == Union

    def __init__(
        self,
        py_type: Type[Union[Any]],
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro union schema for a given Python union type

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        py_type = _type_from_annotated(py_type)
        args = get_args(py_type)
        self._validate_union(args)
        self.item_schemas = [
            _schema_obj(arg, namespace=namespace, options=options, processing=self.processing) for arg in args
        ]

    @staticmethod
    def _validate_union(args: tuple[Any, ...]) -> None:
        """
        Validate that the arguments of the Union are possible to deal with. At runtime, we cannot get the runtime type
        of TypedDict instances, as they are just regular dicts.
        Same for sequences like List and Set, we would have to scan them to know all the runtime types of the values
        they contain.
        Such a type is therefore only accepted as the single member of the Union, next to ``None`` and to the markers
        for a missing TypedDict field, which never need to be told apart from it.
        :param args: list of types of the Union
        :return: None
        :raises: TypeError if the Union types are invalid
        """
        if str in args and bytes in args:
            raise TypeError("Avro does not support Union of types bytes and string")

        members = [arg for arg in args if arg not in (type(None), TDMissingMarker, BytesTDMissingMarker)]
        if len(members) > 1 and any(
            # Enum is treated as a Sequence
            not EnumSchema.handles_type(arg)
            and (
                is_typeddict(arg)
                or SequenceSchema.handles_type(arg)
                or DictSchema.handles_type(arg)
                or SetSchema.handles_type(arg)
            )
            for arg in members
        ):
            raise TypeError(f"Union of types {args} is not supported. Python cannot detect proper type at runtime")

    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""
        # Render the item schemas
        schemas = list(item_schema.data(names=names) for item_schema in self.item_schemas)
        # We need to deduplicate the schemas **after** rendering. This is because **different** Python types might
        # result in the **same** Avro schema. Preserving order as order may be significant in an Avro schema.

        def normalize_string_duplicates(_schema):
            """We might have cases in which we have a schema both for ``StrSubclassSchema`` (e.g., a ``StrEnum`` with
            invalid names is represented as a ``StrSubclassSchema``) and a string. These are technically duplicates,
            but ``unique_everseen`` won't remove them by default."""
            if _schema == "string":
                return "string"
            elif isinstance(_schema, dict) and _schema.get("type") == "string":
                return "string"
            return _schema

        # If a namedString schema (str subclass with extra metadata) and a plain "string" are both present,
        # remove the plain "string" so the more informative namedString is preserved after deduplication.
        has_named_string = any(isinstance(s, dict) and "namedString" in s for s in schemas)
        if has_named_string:
            schemas = [s for s in schemas if s != "string"]

        unique_schemas = list(more_itertools.unique_everseen(schemas, key=normalize_string_duplicates))
        if len(unique_schemas) > 1:
            return unique_schemas
        else:
            return unique_schemas[0]

    def sort_item_schemas(self, default_value: Any) -> None:
        """Re-order the union's schemas such that the first item corresponds with a record field's default value"""
        default_index = -1
        for i, item_schema in enumerate(self.item_schemas):
            try:
                typeguard.check_type("default_value", default_value, item_schema.py_type)
                default_index = i
                break
            except TypeError:
                continue
        if default_index > 0:
            default_item_schema = self.item_schemas.pop(default_index)
            self.item_schemas.insert(0, default_item_schema)

    def make_default(self, py_default: Any) -> JSONType:
        """Return an Avro schema compliant default value for a given Python value"""
        # self.item_schemas[0] is the default schema because it gets sorted in sort_item_schemas
        return self.item_schemas[0].make_default(py_default)


# Named schemas --------------------------------------------------------------------------------------------------------


class NamedSchema(Schema):
    """A named Avro schema base class"""

    def __init__(
        self,
        py_type: Type,
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        A named Avro schema base class

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        py_type = _type_from_annotated(py_type)
        self.name = avro_name(py_type)
        # Check while building the tree. A repeated list/map wrapper can skip rendering its items entirely.
        if (owners := _name_owners.get()) is not None:
            other = owners.setdefault(self.fullname, py_type)
            if other is not py_type and ("__avro_name__" in vars(other) or "__avro_name__" in vars(py_type)):
                raise ValueError(f"Avro name collision for {self.fullname}: {other} and {py_type}")

    def __str__(self):
        """Human rendering of the schema"""
        return self.fullname

    @property
    def name(self):
        """Return the schema name"""
        return self._name

    @name.setter
    def name(self, value: str):
        """Validate and set the schema name"""
        self._name = validate_name(value)

    @property
    def fullname(self):
        """The schema's full name including the namespace if set"""
        if self.namespace:
            return ".".join((self.namespace, self.name))
        else:
            return self.name

    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""
        if self.fullname in names:
            return self.fullname
        else:
            names.append(self.fullname)
            return self.data_before_deduplication(names=names)

    @abc.abstractmethod
    def data_before_deduplication(self, names: NamesType) -> JSONObj:
        """Return the schema data"""


@register_schema
class EnumSchema(NamedSchema):
    """An Avro enum schema for a Python enum with string values"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        return _is_class(py_type, enum.Enum)

    def __init__(
        self,
        py_type: Type[enum.Enum],
        namespace: Optional[str] = None,
        options: Option = Option(0),
        **kwargs,
    ):
        """
        An Avro enum schema for a Python enum with string values

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options)
        py_type = _type_from_annotated(py_type)
        self.symbols = [member.value for member in py_type]
        symbol_types = {type(symbol) for symbol in self.symbols}
        if symbol_types != {str}:
            raise TypeError(f"Avro enum schema members must be strings. {py_type} uses {symbol_types} values.")

    def _is_valid_enum(self) -> bool:
        """
        Checks if all the symbols of the enum are valid Avro names.
        Based on `fastavro._schema_py._validate_enum_symbols`
        """
        for _symbol in self.symbols:
            if not isinstance(_symbol, str) or not SYMBOL_REGEX.fullmatch(_symbol):
                return False

        return True

    def data(self, names: NamesType) -> JSONType:
        """Return the schema data"""
        # For invalid enums we don't want to deduplicate the data
        if not self._is_valid_enum():
            return self.data_before_deduplication(names=names)
        return super().data(names)

    def data_before_deduplication(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        if not self._is_valid_enum():
            # Special case for StrEnum might contain invalid avro names. We just use a StrSubclassSchema schema instead.
            enum_schema = {"type": "string", "namedString": self.name}
        else:
            enum_schema = {
                "type": "enum",
                "name": self.name,
                "symbols": self.symbols,
                # This is the default for the enum, not the default value for a record field using the enum type!
                # See Avro schema specification for use. For now, we force the default value to be the first symbol.
                # This means that if the writer schema has an additional member that the reader schema does NOT have,
                # the reader will simply and silently assume the default specified here.
                # Now that may not always be what we want, but standard lib Python enums don't really have a way
                # to specify this.
                "default": self.symbols[0],
            }
        if self.namespace is not None:
            enum_schema["namespace"] = self.namespace
            fqn = f"{self.namespace}.{self.name}"
            if aliases := get_aliases(fqn):
                enum_schema["aliases"] = aliases
        if Option.NO_DOC not in self.options:
            doc = _doc_for_class(self.py_type)
            if doc:
                enum_schema["doc"] = doc
        return enum_schema


class RecordSchema(NamedSchema):
    """An Avro record schema base class"""

    def __init__(
        self,
        py_type: Type,
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro record schema base class

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        :param processing: Internal parameter to track types currently being processed (for circular references).
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        # Per each record we copy the set, to separete executions between siblings.
        self.processing = self.processing | {py_type}
        self.record_fields: collections.abc.Sequence[RecordField] = []

    def data_before_deduplication(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        record_schema = {
            "type": "record",
            "name": self.name,
            "fields": [field.data(names=names) for field in self.record_fields],
        }
        if self.namespace is not None:
            record_schema["namespace"] = self.namespace
            fqn = f"{self.namespace}.{self.name}"
            if aliases := get_aliases(fqn):
                record_schema["aliases"] = aliases
        if Option.NO_DOC not in self.options:
            doc = _doc_for_class(self.py_type)
            if doc:
                record_schema["doc"] = doc
        if Option.ADD_REFERENCE_ID in self.options:
            record_schema["fields"].append({"name": REF_ID_KEY, "type": ["null", "long"], "default": None})
        return record_schema


class RecordField:
    """An Avro record field"""

    def __init__(
        self,
        py_type: Type,
        name: str,
        namespace: Optional[str],
        aliases: list[str] | None = None,
        default: Any = dataclasses.MISSING,
        docs: str = "",
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro record field

        :param py_type:   The Python class or type
        :param name:      Field name
        :param namespace: Avro schema namespace
        :param aliases:   Aliases for the field
        :param default:   Field default value
        :param docs:      Field documentation or description
        :param options:   Schema generation options
        """
        if processing is None:
            processing = set()
        if aliases is None:
            aliases = []
        self.py_type = py_type
        self.name = name
        self.aliases = aliases
        self._namespace = namespace
        self.default = default
        self.docs = docs
        self.options = options

        self.schema = _schema_obj(self.py_type, namespace=self._namespace, options=options, processing=processing)

        if self.default != dataclasses.MISSING:
            if isinstance(self.schema, UnionSchema):
                self.schema.sort_item_schemas(self.default)
            if self.default != TD_MISSING_MARKER:
                typeguard.check_type("default_value", self.default, self.py_type)
        else:
            if Option.DEFAULTS_MANDATORY in self.options:
                raise TypeError(f"Default value for field {self} is missing")

    def __str__(self):
        """Human representation of the field"""
        return self.name

    def data(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        field_data = {
            "name": self.name,
            "type": self.schema.data(names=names),
        }
        if self.aliases:
            field_data["aliases"] = sorted(self.aliases)
        if self.default != dataclasses.MISSING:
            default_value = self.schema.make_default(self.default)
            field_data["default"] = default_value
        if self.docs and Option.NO_DOC not in self.options:
            field_data["doc"] = self.docs
        return field_data


@register_schema
class DataclassSchema(RecordSchema):
    """An Avro record schema for a given Python dataclass"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        return dataclasses.is_dataclass(py_type)

    def __init__(
        self,
        py_type: Type,
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro record schema for a given Python dataclass

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        py_type = _type_from_annotated(py_type)
        # A dataclass field keeps a string annotation as written, e.g., a forward reference or any annotation of a
        # module using ``from __future__ import annotations``. Fall back to the field types if a name does not resolve.
        try:
            self.type_hints = get_type_hints(py_type, include_extras=True)
        except NameError:
            self.type_hints = {}
        self.py_fields = dataclasses.fields(py_type)
        self.record_fields = [self._record_field(field) for field in self.py_fields]

    def _record_field(self, py_field: dataclasses.Field) -> RecordField:
        """Return an Avro record field object for a given dataclass field"""
        default = py_field.default
        if callable(py_field.default_factory):  # type: ignore
            default = py_field.default_factory()  # type: ignore
            # When a field is a string, but it's default value produces a UUID-like, we do not pass through the UUID
            # schema (which already sets an empty default). We need to catch here the strings that look like a UUID
            # and set a deterministic default.
            if (
                Option.DETERMINISTIC_DEFAULTS in self.options
                and isinstance(default, str)
                and (_UUID_PATTERN.match(default) or is_valid_datetime(default))
            ):
                default = ""
        py_field_type = self.type_hints.get(py_field.name, py_field.type)
        aliases, actual_type = get_field_aliases_and_actual_type(py_field_type)  # type: ignore
        field_obj = RecordField(
            py_type=actual_type,  # type: ignore
            name=py_field.name,
            namespace=self.namespace_override,
            default=default,
            aliases=aliases,
            options=self.options,
            processing=self.processing,
        )

        return field_obj

    def data_before_deduplication(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        data = super().data_before_deduplication(names)
        if Option.ADD_RUNTIME_TYPE_FIELD in self.options:
            data["fields"].append({"name": RUNTIME_TYPE_KEY, "type": ["null", "string"]})
        return data


@register_schema
class PydanticSchema(RecordSchema):
    """An Avro record schema for a given Pydantic model class"""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        return hasattr(py_type, "__pydantic_private__")

    def __init__(
        self,
        py_type: Type[pydantic.BaseModel],
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro record schema for a given Pydantic model class

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        if Option.USE_CLASS_ALIAS in self.options:
            self.name = py_type.model_config.get("title") or self.name
        self.py_fields = py_type.model_fields
        self.record_fields = [self._record_field(name, field) for name, field in self.py_fields.items()]

    def _record_field(self, name: str, py_field: pydantic.fields.FieldInfo) -> RecordField:
        """Return an Avro record field object for a given Pydantic model field"""
        default = dataclasses.MISSING if py_field.is_required() else py_field.get_default(call_default_factory=True)
        py_type = self._annotation(name)
        record_name = py_field.alias if Option.USE_FIELD_ALIAS in self.options and py_field.alias else name
        aliases, actual_type = get_field_aliases_and_actual_type(py_type)
        field_obj = RecordField(
            py_type=actual_type,
            name=record_name,
            namespace=self.namespace_override,
            default=default,
            aliases=aliases,
            docs=py_field.description or "",
            options=self.options,
            processing=self.processing,
        )
        return field_obj

    def make_default(self, py_default: pydantic.BaseModel) -> JSONObj:
        """Return an Avro schema compliant default value for a given Python value"""
        return {key: _schema_obj(self._annotation(key)).make_default(value) for key, value in py_default}

    def _annotation(self, field_name: str) -> Type:
        """
        Fetch the raw annotation for a given field name

        Pydantic "unpacks" annotated and forward ref types in their FieldInfo API. We need to access to full, raw
        annotated type hints instead.
        """
        for class_ in self.py_type.mro():
            if class_.__annotations__.get(field_name):
                return class_.__annotations__[field_name]
        raise ValueError(f"{field_name} is not a field of {self.py_type}")  # Should never happen


@register_schema
class PlainClassSchema(RecordSchema):
    """
    An Avro record schema for a plain Python class with type annotations, e.g.,
    ::
        class MyClass:
            var: str

            def __init__(self, var: str = "foo"):
                self.var = var
    """

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema class can represent a given Python class"""
        py_type = _type_from_annotated(py_type)
        return (
            # Dataclasses are handled above
            not dataclasses.is_dataclass(py_type)
            # Pydantic models are handled above
            and not hasattr(py_type, "__pydantic_private__")
            # typed_dict handled separately
            and not is_typeddict(py_type)
            # If we are subclassing a string, used the "named string" approach
            and (inspect.isclass(py_type) and not issubclass(py_type, str))
            # and any other class with typed annotations
            and has_annotations(py_type)
        )

    def __init__(
        self,
        py_type: Type,
        namespace: Optional[str] = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro record schema for a plain Python class with type hints

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        py_type = _type_from_annotated(py_type)

        # Try to get resolved type hints, but fall back to raw annotations if there are unresolved forward refs
        try:
            type_hints = get_type_hints(py_type, include_extras=True)
        except NameError:
            type_hints = py_type.__annotations__
        self.py_fields: list[tuple[str, type]] = []
        for k, v in type_hints.items():
            self.py_fields.append((k, v))
        self.record_fields = [self._record_field(field) for field in self.py_fields]

    def _record_field(self, py_field: tuple[str, Type]) -> RecordField:
        """Return an Avro record field object for a given Python instance attribute"""
        aliases, actual_type = get_field_aliases_and_actual_type(py_field[1])
        name = py_field[0]
        default = dataclasses.MISSING
        field_obj = RecordField(
            py_type=actual_type,
            name=name,
            namespace=self.namespace_override,
            default=default,
            aliases=aliases,
            options=self.options,
            processing=self.processing,
        )
        return field_obj

    def data_before_deduplication(self, names: NamesType) -> JSONObj:
        """Return the schema data"""
        data = super().data_before_deduplication(names)
        if Option.ADD_RUNTIME_TYPE_FIELD in self.options:
            data["fields"].append({"name": RUNTIME_TYPE_KEY, "type": ["null", "string"]})
        return data


@register_schema
class TypedDictSchema(RecordSchema):
    """An Avro record schema for Python TypedDicts. Uses `get_type_hints` for extract the fields."""

    @classmethod
    def handles_type(cls, py_type: Type) -> bool:
        """Whether this schema can represent a TypedDict"""
        return is_typeddict(py_type)

    def __init__(
        self,
        py_type: Type,
        namespace: str | None = None,
        options: Option = Option(0),
        processing: set[type] | None = None,
    ):
        """
        An Avro record schema for a given Python TypedDict

        :param py_type:   The Python class to generate a schema for.
        :param namespace: The Avro namespace to add to schemas.
        :param options:   Schema generation options.
        """
        super().__init__(py_type, namespace=namespace, options=options, processing=processing)
        py_type = _type_from_annotated(py_type)
        self.is_total = py_type.__dict__.get("__total__", True)
        self.py_fields: dict[str, Type] = get_type_hints(py_type, include_extras=True)
        self.record_fields = [self._record_field(field) for field in self.py_fields.items()]

    def _record_field(self, py_field: tuple[str, Type]) -> RecordField:
        """Return an Avro record field object for a given TypedDict field"""
        aliases, actual_type = get_field_aliases_and_actual_type(py_field[1])

        # Avro does not handle Unions of bytes and string
        marker_type = BytesTDMissingMarker if _is_bytes(actual_type) else TDMissingMarker

        default = dataclasses.MISSING
        if Option.MARK_NON_TOTAL_TYPED_DICTS in self.options and not self.is_total:
            # If a TypedDict is marked as total=False, it does not need to contain all the field. However, we need to
            # be able to distinguish between the fields that are missing from the ones that are present but set to None.
            # To do that, we extend the original type with str. We will later add a special string
            # (e.g., __td_missing__) as a marker at deserialization time.
            actual_type = Union[actual_type, marker_type]  # type: ignore
            if _is_optional(actual_type):
                # Note: this works since this schema does not implement `make_default` and the base implementation
                # simply return the provided type (None in this case).
                # We need to use the string TD_MISSING_MARKER as the schema cannot serialize bytes
                default = TD_MISSING_MARKER  # type: ignore
        elif _is_not_required(actual_type):
            # A field can be marked with typing.NotRequired even in a TypedDict with is not marked with total=False.
            # Similarly as above, we extend the wrapped type with string.
            actual_type = Union[_unwrap_not_required(actual_type), marker_type]  # type: ignore

        field_obj = RecordField(
            py_type=actual_type,
            name=py_field[0],
            namespace=self.namespace_override,
            aliases=aliases,
            default=default,
            options=self.options,
            processing=self.processing,
        )
        return field_obj


def _doc_for_class(py_type: Type) -> str:
    """Return the first line of the docstring for a given class, if any"""
    doc = inspect.getdoc(py_type)
    if doc:
        # Take the first sentence
        doc = doc.split("\n\n", 1)[0].replace("\n", " ").replace("  ", " ").strip()
        return doc
    else:
        return ""


def _is_optional(py_type: Type) -> bool:
    """Given a Union of types, checks if None is one of those"""
    try:
        return type(None) in get_args(py_type)
    except Exception:
        return False


def _is_bytes(py_type: Type) -> bool:
    """Given a Union of types, checks if bytes is one of those"""
    try:
        return py_type is bytes or bytes in get_args(py_type)
    except Exception:
        return False


def _is_not_required(py_type: Type) -> bool:
    """Checks if a type is marked with typing.NotRequired"""
    return get_origin(py_type) is NotRequired  # noqa


def _unwrap_not_required(py_type: Type) -> type:
    """Returns the wrapped type for typing.NotRequired"""
    return get_args(py_type)[0]


def _is_dict_str_any(py_type: Type) -> bool:
    """Return whether a given type is ``Dict[str, Any]``"""
    origin = get_origin(py_type)
    return inspect.isclass(origin) and issubclass(origin, dict) and get_args(py_type) == (str, Any)


def _is_list_dict_str_any(py_type: Type) -> bool:
    """Return whether a given type is ``List[Dict[str, Any]]``"""
    origin = get_origin(py_type)
    args = get_args(py_type)
    if args:
        return inspect.isclass(origin) and issubclass(origin, list) and _is_dict_str_any(args[0])
    else:
        return False


def _is_list_any(py_type: Type) -> bool:
    """Return whether a given type is ``List[Any]``"""
    origin = get_origin(py_type)
    return inspect.isclass(origin) and issubclass(origin, list) and get_args(py_type) == (Any,)


def is_logically_json(py_type: Type) -> bool:
    """Returns whether a given type is logically a JSON and can be serialized as such"""
    return _is_list_any(py_type) or _is_list_dict_str_any(py_type) or _is_dict_str_any(py_type)


def _is_class(
    py_type: Any,
    of_types: Union[Type, Tuple[Type, ...]],
    include_subclasses: bool = True,
) -> bool:
    """Return whether the given type is a (sub) class of a type or types"""
    py_type = _type_from_annotated(py_type)
    if include_subclasses:
        return inspect.isclass(py_type) and issubclass(py_type, of_types)
    else:
        if isinstance(of_types, tuple):
            return py_type in of_types
        else:
            return py_type == of_types


def _type_from_annotated(py_type: Type) -> Type:
    """
    Return the "principal" type if the given type is annotated like this ``Annotated[{principal_type}, ...]``

    If it's not annotated, just return the type itself
    """
    args = get_args(py_type)
    if get_origin(py_type) == Annotated and args:
        return args[0]
    else:
        return py_type


def has_annotations(py_type: Type) -> bool:
    """Checks if a type has annotations"""
    py_type = _type_from_annotated(py_type)
    try:
        return bool(get_type_hints(py_type))
    except Exception:
        pass
    return hasattr(py_type, "__annotations__")


def _avro_name_for_type(py_type: Type) -> str:
    """
    Generate an Avro-compatible name for a given Python type. It is used when wrapping container types (mostly lists
    and maps) into Avro records.
    It also uses the module name to build the name of the record. Initially, we thought about hashing all the fully
    qualified names to distinguish `list[ClassA]` from `list[ClassA]` where `ClassA` are separate classes from
    different modules. As Avro does not seem to have max length for the record name, this seems to be more readable.
    See `test_avro_name_for_type` test suite.
    """
    py_type = _type_from_annotated(py_type)
    if py_type is None or py_type is type(None):
        return "Null"
    origin = get_origin(py_type)
    args = get_args(py_type)
    if inspect.isclass(py_type):
        if not (name := avro_name(py_type)):
            raise TypeNotSupportedError(
                f"Cannot generate a wrapper record name for Python type {py_type}: empty class name"
            )
        name = name[0].upper() + name[1:]
        module = py_type.__module__
        if module and module != "builtins":
            mod_prefix = "".join(
                word[0].upper() + word[1:] for part in module.split(".") for word in part.split("_") if word
            )
            return mod_prefix + name
        return name
    if origin is not None and args:
        union_type = getattr(types, "UnionType", None)
        if origin is Union or (union_type and origin is union_type):
            return "Or".join(sorted(_avro_name_for_type(arg) for arg in args))
        if _is_class(origin, collections.abc.MutableSet):
            return _avro_name_for_type(args[0]) + "Set"
        if _is_class(origin, collections.abc.Sequence):
            return _avro_name_for_type(args[0]) + "List"
        if _is_class(origin, collections.abc.Mapping):
            return _avro_name_for_type(args[1]) + "Map"
    raise TypeNotSupportedError(f"Cannot generate a wrapper record name for Python type {py_type}")
