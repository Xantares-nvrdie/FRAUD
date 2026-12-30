import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from pydantic import ValidationError

from fraud_detection.common.events import TransactionV1

_CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"
_SCHEMA = json.loads((_CONTRACTS / "transaction_v1.json").read_text())
_EXAMPLE = json.loads((_CONTRACTS / "examples" / "transaction_v1.json").read_text())
_VALIDATOR = Draft202012Validator(_SCHEMA, format_checker=FormatChecker())


def test_published_contract_matches_runtime_schema() -> None:
    Draft202012Validator.check_schema(_SCHEMA)
    assert TransactionV1.model_json_schema() == _SCHEMA
    _VALIDATOR.validate(_EXAMPLE)
    transaction = TransactionV1.model_validate_json(json.dumps(_EXAMPLE))
    assert transaction.amount_minor == 2_500_000
    _VALIDATOR.validate(transaction.model_dump(mode="json"))


@pytest.mark.parametrize("kind", ["CARD_PAYMENT", "QR_PAYMENT", "ECOMMERCE", "ATM_WITHDRAWAL"])
def test_non_transfer_examples(kind: str) -> None:
    event = {**_EXAMPLE, "transaction_type": kind}
    target = event.pop("beneficiary_id")
    if kind != "ATM_WITHDRAWAL":
        event["merchant_id"] = target
    _VALIDATOR.validate(event)
    TransactionV1.model_validate(event)


@pytest.mark.parametrize(
    "change",
    [
        {"is_fraud": True},
        {"amount_minor": 0},
        {"amount_minor": -1},
        {"amount_minor": 2**63},
        {"amount_minor": "1000"},
        {"amount_minor": 4.2},
        {"amount_minor": True},
        {"currency": "USD"},
        {"schema_version": True},
        {"schema_version": 2},
        {"channel": "FAX"},
        {"transaction_type": "QR_PAYMENT"},
        {"transaction_type": "BAD"},
        {"beneficiary_id": None},
        {"city": "   "},
        {"account_id": "not-a-uuid"},
        {"customer_id": _EXAMPLE["customer_id"].replace("-", "")},
        {"event_time": 12345},
        {"event_time": "2026-12-30T19:30:45"},
        {"event_time": "2026-12-30T19:30:45+07:00"},
        {"ingested_at": "tomorrow"},
    ],
)
def test_invalid_transaction_rejected_by_both_validators(change: dict[str, object]) -> None:
    event = {**_EXAMPLE, **change}
    assert not _VALIDATOR.is_valid(event)
    with pytest.raises(ValidationError):
        TransactionV1.model_validate(event)


def test_transfer_must_have_a_recipient() -> None:
    event = _EXAMPLE.copy()
    del event["beneficiary_id"]
    assert not _VALIDATOR.is_valid(event)
    with pytest.raises(ValidationError):
        TransactionV1.model_validate(event)
