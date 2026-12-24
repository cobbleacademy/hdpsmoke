"""
fpe (FF1) and siv (AES-SIV): the NIST SP 800-38G and RFC 5297 vectors, the deid vectors
shared with Java (deid-test-vectors.json "fpe" / "siv"), reversal, and the profile rules.
If a shared vector fails, fix the code, never the vectors.
"""

import json
import uuid
from pathlib import Path

import pytest

from hsm_databricks_udf.deid import fpe_siv, keys, methods
from hsm_databricks_udf.deid.errors import DeidError
from hsm_databricks_udf.deid.job import check_pinned_key, resolve_token_key
from hsm_databricks_udf.deid.methods import FieldOptions, FpeTransform, SivTransform
from hsm_databricks_udf.deid.profile import DeidProfile
from hsm_databricks_udf.deid.validator import problems as profile_problems
from hsm_databricks_udf.svc_client import IssueResult, UnwrapResult

VECTORS = json.loads((Path(__file__).resolve().parents[3] / "java" / "hsm-crypto-client" / "src" / "test"
                      / "resources" / "deid-test-vectors.json").read_text(encoding="utf-8"))
DEK = bytes.fromhex(VECTORS["dek_hex"])
FPE_KEY = keys.hkdf_sha256(DEK, None, keys.FPE_LABEL.encode(), 32)
SIV_KEY = keys.hkdf_sha256(DEK, None, keys.SIV_LABEL.encode(), keys.SIV_KEY_LENGTH)
A36 = "0123456789abcdefghijklmnopqrstuvwxyz"
K128 = bytes.fromhex("2b7e151628aed2a6abf7158809cf4f3c")
K256 = bytes.fromhex("2b7e151628aed2a6abf7158809cf4f3cef4359d8d580aa4f7f036d6f04fc6a94")


def _n(s):
    return [A36.index(c) for c in s]


def _s(n):
    return "".join(A36[x] for x in n)


@pytest.mark.parametrize("key,radix,tweak,pt,ct", [
    (K128, 10, "", "0123456789", "2433477484"),
    (K128, 10, "39383736353433323130", "0123456789", "6124200773"),
    (K128, 36, "3737373770717273373737", "0123456789abcdefghi", "a9tv40mll9kdu509eum"),
    (K256, 10, "", "0123456789", "6657667009"),
    (K256, 10, "39383736353433323130", "0123456789", "1001623463"),
    (K256, 36, "3737373770717273373737", "0123456789abcdefghi", "xs8a0azh2avyalyzuwd"),
])
def test_ff1_nist_samples(key, radix, tweak, pt, ct):
    t = bytes.fromhex(tweak)
    assert _s(fpe_siv.ff1_encrypt(key, radix, t, _n(pt))) == ct
    assert _s(fpe_siv.ff1_decrypt(key, radix, t, _n(ct))) == pt


def test_ff1_refuses_a_too_small_domain():
    assert fpe_siv.min_length(10) == 6
    assert fpe_siv.min_length(36) == 4
    with pytest.raises(ValueError):
        fpe_siv.ff1_encrypt(K256, 10, b"", _n("12345"))


def test_siv_rfc5297_a1():
    key = bytes.fromhex("fffefdfcfbfaf9f8f7f6f5f4f3f2f1f0f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")
    ad = bytes.fromhex("101112131415161718191a1b1c1d1e1f2021222324252627")
    pt = bytes.fromhex("112233445566778899aabbccddee")
    out = fpe_siv.siv_encrypt(key, pt, ad)
    assert out.hex() == "85632d07c6e8f37f950acd320a2ecc9340c02b9690c4dc04daef7f6afe5c"
    assert fpe_siv.siv_decrypt(key, out, ad) == pt
    with pytest.raises(ValueError):
        fpe_siv.siv_decrypt(key, out, b"other")


def test_derived_keys_match_the_vectors():
    assert FPE_KEY.hex() == VECTORS["fpe_key"]["key_hex"]
    assert SIV_KEY.hex() == VECTORS["siv_key"]["key_hex"]


@pytest.mark.parametrize("case", VECTORS["fpe"], ids=lambda c: c["domain"] + ":" + c["value"])
def test_fpe_vectors_and_reverse(case):
    t = FpeTransform.create(FieldOptions({"alphabet": case["alphabet"]}), FPE_KEY, case["domain"])
    out = t.apply(case["value"])
    assert out == case["output"]
    assert t.reverse(out) == case["value"]


@pytest.mark.parametrize("case", VECTORS["siv"], ids=lambda c: c["domain"] + ":" + c["value"])
def test_siv_vectors_and_reverse(case):
    t = SivTransform.create(FieldOptions({"normalize": case["normalize"]}), SIV_KEY, case["domain"])
    token = t.apply(case["value"])
    assert token == case["token"]
    assert t.reverse(token) == case["value"].strip()


def test_fpe_refuses_too_few_characters_without_showing_the_value():
    t = FpeTransform.create(FieldOptions({}), FPE_KEY, "zip")
    with pytest.raises(DeidError) as e:
        t.apply("12-345")
    assert "at least 6" in str(e.value) and "12-345" not in str(e.value)
    assert t.apply(None) is None and t.apply("") == ""


def test_siv_detects_the_wrong_domain_and_prefix():
    token = SivTransform.create(FieldOptions({}), SIV_KEY, "member").apply("M1234567")
    with pytest.raises(DeidError):
        SivTransform.create(FieldOptions({}), SIV_KEY, "email").reverse(token)
    with pytest.raises(DeidError):
        SivTransform.create(FieldOptions({}), SIV_KEY, "member").reverse("tk_abc")


def _profile(extra):
    return DeidProfile.from_map({
        "id": "cal", "version": 1, "hipaa-basis": "expert-determination", "expert-report": "ER-1",
        "token-domain": "member", "output": {"file": "out.csv"},
        "fields": [{"name": "member_id", "method": "siv"}, {"name": "acct", "phi": "account", "method": "fpe"}],
        **extra})


def test_profile_takes_a_dek_name_and_refuses_both_key_forms():
    p = _profile({"token-key-dek-name": "deid-giftcard-zen-tok"})
    assert p.token_key_dek_name == "deid-giftcard-zen-tok" and p.token_key_edek_id is None
    assert profile_problems(p, None) == []
    with pytest.raises(Exception) as e:
        _profile({"token-key-dek-name": "x", "token-key-edek-id": "6f1c0000-0000-4000-8000-000000000001"})
    assert "set token-key-edek-id or token-key-dek-name, not both" in str(e.value.problems)


def test_validator_treats_fpe_and_siv_like_tokenize():
    p = DeidProfile.from_map({
        "id": "nokey", "version": 1, "hipaa-basis": "safe-harbor", "token-domain": "member",
        "output": {"file": "out.csv"},
        "fields": [{"name": "acct", "phi": "account", "method": "fpe"}, {"name": "member_id", "method": "siv"}]})
    found = profile_problems(p, None)
    assert any("fpe needs token-key-edek-id or token-key-dek-name" in x for x in found), found
    assert any("siv needs token-key-edek-id or token-key-dek-name" in x for x in found), found
    assert any("safe-harbor allows only drop or surrogate" in x and "derived from the value" in x for x in found), found


class _Hsm:
    def __init__(self, policy):
        self.policy = policy

    def current_named_dek(self, name):
        return IssueResult(edek_id="6f1c0000-0000-4000-8000-0000000000aa", wrapped_dek_b64="", owner_app_id="o",
                           reused=True, rotation_policy=self.policy, valid_until=None)


def test_token_key_name_resolves_only_for_none_or_calendar():
    p = _profile({"token-key-dek-name": "deid-giftcard-zen-tok"})
    assert resolve_token_key(p, _Hsm("calendar"), "r").token_key_edek_id == uuid.UUID("6f1c0000-0000-4000-8000-0000000000aa")
    assert resolve_token_key(p, _Hsm("none"), "r").token_key_edek_id is not None
    with pytest.raises(RuntimeError, match="rotates by age"):
        resolve_token_key(p, _Hsm("age"), "r")
    with pytest.raises(RuntimeError, match="pin token-key-edek-id instead"):
        resolve_token_key(p, _Hsm(None), "r")


class _PinnedHsm:
    def __init__(self, **fields):
        self.fields, self.asked = fields, None

    def key_info(self, edek_id, key_use):
        self.asked = (edek_id, key_use)
        return UnwrapResult(edek_id=str(edek_id), wrapped_dek_b64="", owner_app_id="o", **self.fields)


@pytest.mark.parametrize("fields,event", [
    ({"key_use": "token", "rotation_policy": "age"}, None),  # a pinned key survives rotation by age
    ({"key_use": "token", "expiry_mode": "shred", "grace_days": 14}, "deid_pinned_key_expires"),
    ({}, "deid_pinned_key_not_checked"),
])
def test_pinned_key_check(caplog, fields, event):
    hsm, key = _PinnedHsm(**fields), uuid.uuid4()
    with caplog.at_level("INFO"):
        check_pinned_key(hsm, key, "token", "run-1")
    assert hsm.asked == (key, "token")
    assert [r.message.split()[0] for r in caplog.records] == ([event] if event else [])
