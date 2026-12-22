from procurex.lakehouse.contracts import (
    bronze_observation_rows,
    extract_sam_opportunities,
    normalize_identifier,
    normalize_naics,
    parse_date_iso,
    parse_decimal,
    payload_hash,
    transaction_fingerprint,
)


def test_extract_sam_opportunities_supports_data_key():
    payload = {"data": [{"noticeId": "N1"}], "totalRecords": 1}
    rows = extract_sam_opportunities(payload)
    assert rows == [{"noticeId": "N1"}]


def test_bronze_observation_rows_sam():
    payload = {"opportunitiesData": [{"noticeId": "N1", "title": "T"}]}
    rows = bronze_observation_rows(
        source="sam_gov",
        entity="opportunities",
        run_id="r1",
        ingest_date="2026-01-01",
        page=0,
        object_uri="s3://b/x.json",
        input_file="s3://b/x.json",
        ingested_at="2026-01-01T00:00:00Z",
        payload=payload,
    )
    assert len(rows) == 1
    assert rows[0]["notice_id"] == "N1"
    assert rows[0]["payload_hash"] == payload_hash(payload["opportunitiesData"][0])


def test_transaction_fingerprint_stable():
    rec = {"Award ID": "A1", "Mod": "0", "Action Date": "2025-01-01", "Transaction Amount": "10.00"}
    assert transaction_fingerprint(rec, "usaspending") == transaction_fingerprint(rec, "usaspending")


def test_normalizers():
    assert normalize_naics("541512") == "541512"
    assert normalize_naics("5415") == "005415"
    assert parse_decimal("-1,234.50") == "-1234.5"
    assert parse_date_iso("01/02/2025") == "2025-01-02"
    assert normalize_identifier(" ab-12 ") == "AB-12"


def test_normalize_display_name_title_and_suffix():
    from procurex.lakehouse.contracts import normalize_display_name, split_legal_suffix
    assert normalize_display_name("LEIDOS, INC.") == "Leidos INC"
    assert normalize_display_name("LEIDOS INC") == "Leidos INC"
    assert normalize_display_name("CASK TECHNOLOGIES, LLC") == "Cask Technologies LLC"
    assert normalize_display_name("M. C. DEAN, INC.") == "M. C. Dean INC"
    assert split_legal_suffix("LEIDOS, INC.") == ("Leidos", "INC")


def test_generic_award_and_supplier_key():
    from procurex.lakehouse.contracts import is_generic_award_id, supplier_key_for
    assert is_generic_award_id("0001") is True
    assert is_generic_award_id("ABC123") is False
    assert is_generic_award_id("CONT_AWD_0001_9700") is False
    assert supplier_key_for("UE9QJD4KK1L6", "LEIDOS, INC.") == "uei:UE9QJD4KK1L6"
    assert supplier_key_for("", "LEIDOS, INC.") == supplier_key_for("", "Leidos INC")
