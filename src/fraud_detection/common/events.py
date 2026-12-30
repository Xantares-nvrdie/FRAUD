"""The v1 Kafka transaction contract. No fraud labels are permitted on this stream."""

import re
from datetime import datetime, timedelta
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator, model_validator
from pydantic.config import JsonDict

# Require standard hyphenated identifiers, including when a UUID string is read from Kafka.
_UUID_PATTERN = r"^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$"
_TIME_PATTERN = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(\.[0-9]{1,6})?(Z|\+00:00)$"
)
Identifier = Annotated[UUID, Field(json_schema_extra={"pattern": _UUID_PATTERN})]
UtcTimestamp = Annotated[datetime, Field(json_schema_extra={"pattern": _TIME_PATTERN})]
_MERCHANT_TYPES = ("CARD_PAYMENT", "ECOMMERCE", "QR_PAYMENT")


def _require_target(types: tuple[str, ...], target: str) -> JsonDict:
    return {
        "if": {"properties": {"transaction_type": {"enum": list(types)}}},
        "then": {"required": [target], "properties": {target: {"type": "string"}}},
    }


class TransactionV1(BaseModel):
    """An immutable transaction with positive, whole-rupiah amounts and UTC times."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        json_schema_extra={
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "allOf": [
                _require_target(("TRANSFER",), "beneficiary_id"),
                _require_target(_MERCHANT_TYPES, "merchant_id"),
            ],
        },
    )

    schema_version: Literal[1]
    transaction_id: Identifier
    account_id: Identifier
    customer_id: Identifier
    merchant_id: Identifier | None = None
    beneficiary_id: Identifier | None = None
    amount_minor: StrictInt = Field(gt=0, le=2**63 - 1)
    currency: Literal["IDR"]
    transaction_type: Literal[
        "TRANSFER", "CARD_PAYMENT", "ECOMMERCE", "QR_PAYMENT", "ATM_WITHDRAWAL"
    ]
    channel: Literal["MOBILE_BANKING", "INTERNET_BANKING", "ATM", "POS", "ECOMMERCE", "QRIS"]
    device_id: Identifier | None = None
    city: str | None = Field(default=None, max_length=128, pattern=r"\S")
    event_time: UtcTimestamp
    ingested_at: UtcTimestamp

    @field_validator("schema_version", mode="before")
    @classmethod
    def _strict_version(cls, value: object) -> object:
        if type(value) is not int:
            raise ValueError("schema_version must be an integer")
        return value

    @field_validator(
        "transaction_id",
        "account_id",
        "customer_id",
        "merchant_id",
        "beneficiary_id",
        "device_id",
        mode="before",
    )
    @classmethod
    def _canonical_id(cls, value: object) -> object:
        if value is not None and not isinstance(value, UUID):
            if not isinstance(value, str) or not re.fullmatch(_UUID_PATTERN, value):
                raise ValueError("expected a hyphenated UUID")
        return value

    @field_validator("event_time", "ingested_at", mode="before")
    @classmethod
    def _utc_timestamp(cls, value: object) -> object:
        if isinstance(value, datetime):
            if value.utcoffset() == timedelta(0):
                return value
        elif isinstance(value, str) and re.fullmatch(_TIME_PATTERN, value):
            return value
        raise ValueError("expected an RFC 3339 timestamp in UTC")

    @model_validator(mode="after")
    def _validate_target(self) -> Self:
        if self.transaction_type == "TRANSFER" and self.beneficiary_id is None:
            raise ValueError("transfers require beneficiary_id")
        if self.transaction_type in _MERCHANT_TYPES and self.merchant_id is None:
            raise ValueError("merchant payments require merchant_id")
        return self
