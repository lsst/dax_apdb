# This file is part of dax_apdb.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from __future__ import annotations

__all__ = [
    "ApdbCloseDiaObjectValidityRecord",
    "ApdbReassignDiaSourceToDiaObjectRecord",
    "ApdbReassignDiaSourceToSSObjectRecord",
    "ApdbUpdateNDiaSourcesRecord",
    "ApdbUpdateRecord",
    "ApdbWithdrawDiaForcedSourceRecord",
    "ApdbWithdrawDiaSourceRecord",
]

import dataclasses
import json
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from .apdb import ApdbTables
from .recordIds import DiaForcedSourceId, DiaObjectId, DiaSourceId


@dataclass(kw_only=True)
class ApdbUpdateRecord(ABC):
    """Abstract base class representing all types of update records saved to
    replica table.
    """

    update_time_ns: int
    """Time in nanoseconds since epoch when update happened."""

    update_order: int
    """Record order in the update."""

    update_type: ClassVar[str]
    """Class variable defining type of the update, must be defined in all
    concrete subclasses and be unique.
    """

    apdb_table: ClassVar[ApdbTables]
    """Class variable defining APDB table that this update applies to, must be
    defined in all concrete subclasses.
    """

    _update_types: ClassVar[dict[str, type[ApdbUpdateRecord]]] = {}
    """Class variable for mapping the type of the update to corresponding
    record class.
    """

    def __init_subclass__(cls, /, update_type: str, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls.update_type = update_type
        cls._update_types[update_type] = cls

    def __lt__(self, other: Any) -> bool:
        if isinstance(other, ApdbUpdateRecord):
            return (self.update_time_ns, self.update_order) < (other.update_time_ns, other.update_order)
        raise self._type_error(other)

    def __le__(self, other: Any) -> bool:
        if isinstance(other, ApdbUpdateRecord):
            return (self.update_time_ns, self.update_order) <= (other.update_time_ns, other.update_order)
        raise self._type_error(other)

    def __gt__(self, other: Any) -> bool:
        if isinstance(other, ApdbUpdateRecord):
            return (self.update_time_ns, self.update_order) > (other.update_time_ns, other.update_order)
        raise self._type_error(other)

    def __ge__(self, other: Any) -> bool:
        if isinstance(other, ApdbUpdateRecord):
            return (self.update_time_ns, self.update_order) >= (other.update_time_ns, other.update_order)
        raise self._type_error(other)

    def _type_error(self, other: Any) -> TypeError:
        return TypeError(
            "ordering is not supported between instances of "
            f"'{self.__class__.__name__}' and '{other.__class__.__name__}'"
        )

    @classmethod
    def from_json(cls, update_time_ns: int, update_order: int, json_str: str) -> ApdbUpdateRecord:
        json_obj = json.loads(json_str)
        return cls.from_dict(update_time_ns, update_order, json_obj)

    @classmethod
    def from_dict(cls, update_time_ns: int, update_order: int, json_obj: dict[str, Any]) -> ApdbUpdateRecord:
        if not isinstance(json_obj, Mapping):
            raise TypeError("String must contain JSON object.")
        kw = dict(json_obj)
        if (update_type := kw.pop("update_type", None)) is None:
            raise LookupError("`update_type` key is not in JSON object.")
        if (klass := cls._update_types.get(update_type)) is not None:
            return klass(update_time_ns=update_time_ns, update_order=update_order, **kw)
        else:
            raise ValueError(f"Unknown update type: {update_type}")

    def to_json(self) -> str:
        data = dataclasses.asdict(self)
        # These fields are stored separately.
        data.pop("update_time_ns")
        data.pop("update_order")
        data["update_type"] = self.update_type
        return json.dumps(data)

    @abstractmethod
    def record_id(self) -> tuple[tuple[str, int | float], ...]:
        """Return a tuple of (field name, field value) pairs for fields that
        identify the record to which this update applies.

        Returns
        -------
        record_id_tuple : `tuple` [`tuple` [`str`, `int`], ...]
            Tuple of (field name, field value) pairs for fields that identify
            the record to which this update applies.
        """
        raise NotImplementedError()

    @abstractmethod
    def record_payload(self) -> tuple[tuple[str, Any], ...]:
        """Return a tuple of (field name, field value) pairs for fields that
        represent updates being applied by this record.

        Returns
        -------
        payload_tuple : `tuple` [`tuple` [`str`, `Any`], ...]
            Tuple of (field name, field value) pairs.

        Notes
        -----
        Returned tuple contains the fields that are actually updated. Even if
        this class represents an update that modifies multiple fields,
        individual records can update a smaller set of fields.
        """
        raise NotImplementedError()


@dataclass(kw_only=True)
class ApdbReassignDiaSourceToDiaObjectRecord(
    ApdbUpdateRecord, DiaSourceId, update_type="reassign_diasource_to_diaobject"
):
    """Update record representing re-assignment of DIASource to a different
    DIAObject.
    """

    diaObjectId: int
    """ID of a new associated DIAObject record."""

    apdb_table: ClassVar[ApdbTables] = ApdbTables.DiaSource

    def record_id(self) -> tuple[tuple[str, int | float], ...]:
        # Docstring inherited from the base class.
        return (("diaSourceId", self.diaSourceId),)

    def record_payload(self) -> tuple[tuple[str, Any], ...]:
        # Docstring inherited from the base class.
        return (("diaObjectId", self.diaObjectId),)


@dataclass(kw_only=True)
class ApdbReassignDiaSourceToSSObjectRecord(
    ApdbUpdateRecord, DiaSourceId, update_type="reassign_diasource_to_ssobject"
):
    """Update record representing re-assignment of DIASource to SSObject."""

    ssObjectId: int
    """ID of SSObject to re-associate to."""

    ssObjectReassocTimeMjdTai: float
    """Time when DIASource was re-associated from DIAObject to SSObject."""

    apdb_table: ClassVar[ApdbTables] = ApdbTables.DiaSource

    def record_id(self) -> tuple[tuple[str, int | float], ...]:
        # Docstring inherited from the base class.
        return (("diaSourceId", self.diaSourceId),)

    def record_payload(self) -> tuple[tuple[str, Any], ...]:
        # Docstring inherited from the base class.
        return (
            ("ssObjectId", self.ssObjectId),
            ("ssObjectReassocTimeMjdTai", self.ssObjectReassocTimeMjdTai),
        )


@dataclass(kw_only=True)
class ApdbWithdrawDiaSourceRecord(ApdbUpdateRecord, DiaSourceId, update_type="withdraw_diasource"):
    """Update record representing withdrawal of DIASource."""

    timeWithdrawnMjdTai: float
    """Time when this record was marked invalid."""

    apdb_table: ClassVar[ApdbTables] = ApdbTables.DiaSource

    def record_id(self) -> tuple[tuple[str, int | float], ...]:
        # Docstring inherited from the base class.
        return (("diaSourceId", self.diaSourceId),)

    def record_payload(self) -> tuple[tuple[str, Any], ...]:
        # Docstring inherited from the base class.
        return (("timeWithdrawnMjdTai", self.timeWithdrawnMjdTai),)


@dataclass(kw_only=True)
class ApdbWithdrawDiaForcedSourceRecord(
    ApdbUpdateRecord, DiaForcedSourceId, update_type="withdraw_diaforcedsource"
):
    """Update record representing withdrawal of DIAForcedSource."""

    timeWithdrawnMjdTai: float
    """Time when this record was marked invalid."""

    apdb_table: ClassVar[ApdbTables] = ApdbTables.DiaForcedSource

    def record_id(self) -> tuple[tuple[str, int | float], ...]:
        # Docstring inherited from the base class.
        return (
            ("diaObjectId", self.diaObjectId),
            ("visit", self.visit),
            ("detector", self.detector),
        )

    def record_payload(self) -> tuple[tuple[str, Any], ...]:
        # Docstring inherited from the base class.
        return (("timeWithdrawnMjdTai", self.timeWithdrawnMjdTai),)


@dataclass(kw_only=True)
class ApdbCloseDiaObjectValidityRecord(ApdbUpdateRecord, DiaObjectId, update_type="close_diaobject_validity"):
    """Record representing closing of the validity interval of DIAObject."""

    validityStartMjdTai: float
    """Validity start of the record being updated.

    The value for this field will be `-1.0` when reading records from an
    old version of database that did not store this field. The database has to
    be migrated for this field to have a sensible value.
    """

    validityEndMjdTai: float
    """Time to set validityEnd to."""

    nDiaSources: int | None
    """New value for nDiaSources column for updated record, or None if
    nDiaSources does not change.
    """

    apdb_table: ClassVar[ApdbTables] = ApdbTables.DiaObject

    def record_id(self) -> tuple[tuple[str, int | float], ...]:
        # Docstring inherited from the base class.
        return (("diaObjectId", self.diaObjectId), ("validityStartMjdTai", self.validityStartMjdTai))

    def record_payload(self) -> tuple[tuple[str, Any], ...]:
        # Docstring inherited from the base class.
        payload: tuple[tuple[str, Any], ...] = (("validityEndMjdTai", self.validityEndMjdTai),)
        # nDiaSources is updated only when not None.
        if self.nDiaSources is not None:
            payload += (("nDiaSources", self.nDiaSources),)
        return payload


@dataclass(kw_only=True)
class ApdbUpdateNDiaSourcesRecord(ApdbUpdateRecord, DiaObjectId, update_type="update_n_dia_sources"):
    """Record representing change in the number of associated sources of
    DIAObject.
    """

    validityStartMjdTai: float
    """Validity start of the record being updated.

    The value for this field will be `-1.0` when reading records from an
    old version of database that did not store this field. The database has to
    be migrated for this field to have a sensible value.
    """

    nDiaSources: int
    """New value for nDiaSources column for updated record."""

    apdb_table: ClassVar[ApdbTables] = ApdbTables.DiaObject

    def record_id(self) -> tuple[tuple[str, int | float], ...]:
        # Docstring inherited from the base class.
        return (("diaObjectId", self.diaObjectId), ("validityStartMjdTai", self.validityStartMjdTai))

    def record_payload(self) -> tuple[tuple[str, Any], ...]:
        # Docstring inherited from the base class.
        return (("nDiaSources", self.nDiaSources),)
