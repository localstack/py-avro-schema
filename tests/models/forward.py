from __future__ import annotations

import dataclasses
import enum

Name = str


class PyClass:
    """For testing imports with future annotations"""

    name: Name


@dataclasses.dataclass
class PyDataclass:
    """For testing dataclass fields that refer to types defined further down"""

    kind: PyEnum | None = None
    child: PyChild | None = None
    children: list[PyChild] = dataclasses.field(default_factory=list)


class PyEnum(enum.Enum):
    """An enum defined after the dataclass that refers to it"""

    A = "a"


@dataclasses.dataclass
class PyChild:
    """A dataclass defined after the dataclass that refers to it"""

    name: str | None = None
