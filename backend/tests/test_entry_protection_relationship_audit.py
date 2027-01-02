from scripts.binance_entry_protection_relationship_audit import _flow_identity


def test_flow_entry_and_protection_ids_share_attempt_suffix():
    assert _flow_identity("flowv1MAGMAUSDT123456789", "MAGMAUSDT") == ("ENTRY", "123456789")
    assert _flow_identity("flowxslMAGMAUSDT123456789", "MAGMAUSDT") == ("SL", "123456789")
    assert _flow_identity("flowxtpMAGMAUSDT123456789", "MAGMAUSDT") == ("TP", "123456789")


def test_unrelated_or_malformed_ids_are_not_linked():
    assert _flow_identity("manual-order-123", "MAGMAUSDT") is None
    assert _flow_identity("flowxslBTCUSDT123456789", "MAGMAUSDT") is None
    assert _flow_identity("flowv1MAGMAUSDTnotdigits", "MAGMAUSDT") is None
