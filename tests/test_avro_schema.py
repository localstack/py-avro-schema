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

import dataclasses
import json
from enum import Enum
from typing import TypedDict

import avro.schema
import meteorjson as orjson
import pytest

import py_avro_schema as pas
from py_avro_schema._alias import register_type_alias, register_type_aliases
from py_avro_schema._testing import assert_schema


def test_package_has_version():
    assert pas.__version__ is not None


def test_stable_names_across_model_versions():
    def generate(version):
        kind = Enum(f"Kind_{version}", {"ACTIVE": "active"}, module=__name__)
        kind.__avro_name__ = "Kind"
        item = dataclasses.make_dataclass(
            f"Item_{version}", [("kind", kind)], namespace={"__module__": __name__, "__avro_name__": "Item"}
        )

        class Store:
            items: dict[str, list[item]]

        options = pas.Option.AUTO_NAMESPACE_MODULE | pas.Option.WRAP_INTO_RECORDS | pas.Option.NO_DOC
        return pas.generate(Store, options=options)

    schema = generate("2025")
    assert schema == generate("2026")
    assert b"2025" not in schema
    assert avro.schema.parse(schema)


def test_recursive_name_is_local_to_the_class():
    class NodeV1:
        __avro_name__ = "Node"
        value: str

    NodeV1.__annotations__["child"] = NodeV1 | None

    class Subclass(NodeV1):
        pass

    schema = json.loads(pas.generate(NodeV1))
    assert schema["name"] == "Node"
    assert schema["fields"][1]["type"] == [f"{__name__}.Node", "null"]
    assert json.loads(pas.generate(Subclass))["name"] == "Subclass"


def test_name_collision_before_wrapper_deduplication():
    class ItemV1:
        __avro_name__ = "Item"
        name: str

    class ItemV2:
        __avro_name__ = "Item"
        value: int

    class Store:
        first: list[ItemV1]
        second: list[ItemV2]

    with pytest.raises(ValueError, match="Avro name collision.*ItemV1.*ItemV2"):
        pas.generate(Store, options=pas.Option.WRAP_INTO_RECORDS)
    # Reusing the name across independent schemas is safe.
    assert json.loads(pas.generate(ItemV2))["name"] == "Item"


def test_dataclass_string_field():
    @dataclasses.dataclass
    class PyType:
        """My PyType"""

        field_a: str

    expected = {
        "type": "record",
        "name": "PyType",
        "fields": [
            {
                "name": "field_a",
                "type": "string",
            }
        ],
        "namespace": "test_avro_schema",
        "doc": "My PyType",
    }
    json_data = pas.generate(PyType)
    assert json_data == orjson.dumps(expected)
    assert avro.schema.parse(json_data)


def test_avro_type_aliases():
    @register_type_aliases(aliases=["test_avro_schema.VeryOldDict", "test_avro_schema.OldDict"])
    class PyTypedDict(TypedDict):
        value: str

    json_data = pas.generate(PyTypedDict)
    assert json.loads(json_data)["aliases"] == ["test_avro_schema.OldDict", "test_avro_schema.VeryOldDict"]

    register_type_alias(alias="test_avro_schema.SuperOldDict")(PyTypedDict)
    pas.generate.cache_clear()
    json_data = pas.generate(PyTypedDict)
    assert json.loads(json_data)["aliases"] == [
        "test_avro_schema.OldDict",
        "test_avro_schema.SuperOldDict",
        "test_avro_schema.VeryOldDict",
    ]


def test_add_type_field():
    class PyType:
        field: str

    expected = {
        "type": "record",
        "name": "PyType",
        "fields": [
            {"name": "field", "type": "string"},
            {"name": "_runtime_type", "type": ["null", "string"]},
        ],
    }
    assert_schema(PyType, expected, options=pas.Option.ADD_RUNTIME_TYPE_FIELD)
