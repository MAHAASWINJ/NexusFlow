"""An expired intermediate certificate in the Windows store must not break a valid connection, nor weaken the check."""

from __future__ import annotations

import ssl
import sys
from datetime import UTC, datetime, timedelta

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from nexusflow import tls

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="the certificate stores of Windows")
NOW = datetime.now(UTC)
DER = serialization.Encoding.DER
PEM = serialization.Encoding.PEM


def certificate(name, key, issuer, issuer_key, days, ca=True):
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    issued_by = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, issuer)])
    builder = (
        x509.CertificateBuilder().subject_name(subject).issuer_name(issued_by).public_key(key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(NOW - timedelta(days=400))
        .not_valid_after(NOW + timedelta(days=days))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
    )  # fmt: skip
    if not ca:
        builder = builder.add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
    return builder.sign(issuer_key, hashes.SHA256())


@pytest.fixture
def site(tmp_path, monkeypatch):
    """A TLS server whose intermediate is valid, and Windows stores that also hold an expired copy of it."""
    root_key, mid_key, leaf_key = (ec.generate_private_key(ec.SECP256R1()) for _ in range(3))
    root = certificate("test root", root_key, "test root", root_key, 100)
    valid = certificate("test intermediate", mid_key, "test root", root_key, 100)
    expired = certificate("test intermediate", mid_key, "test root", root_key, -10)
    leaf = certificate("localhost", leaf_key, "test intermediate", mid_key, 50, ca=False)
    chain = tmp_path / "chain.pem"
    key = leaf_key.private_bytes(PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    chain.write_bytes(key + leaf.public_bytes(PEM) + valid.public_bytes(PEM))
    stores = {
        "ROOT": [(root.public_bytes(DER), "x509_asn", True)],
        "CA": [(expired.public_bytes(DER), "x509_asn", True)],
    }
    monkeypatch.setattr(ssl, "enum_certificates", lambda store: stores[store])
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(chain)
    tls.client_context.cache_clear()
    yield context, stores
    tls.client_context.cache_clear()


def connect(client: ssl.SSLContext, server: ssl.SSLContext, host: str = "localhost") -> bool:
    """A handshake in memory: antivirus programs intercept TLS even on 127.0.0.1 and would replace the certificates."""
    to_client, to_server = ssl.MemoryBIO(), ssl.MemoryBIO()
    ends = [client.wrap_bio(to_client, to_server, server_hostname=host),
            server.wrap_bio(to_server, to_client, server_side=True)]  # fmt: skip
    for _ in range(5):
        waiting = []
        for end in ends:
            try:
                end.do_handshake()
            except ssl.SSLWantReadError:
                waiting.append(end)
        ends = waiting
    return not ends


def test_an_expired_stored_intermediate_is_ignored(site):
    server, stores = site
    with pytest.raises(ssl.SSLCertVerificationError, match="expired"):  # the fault this module works around
        connect(ssl.create_default_context(), server)
    assert connect(tls.client_context(), server)
    stores["CA"] = []  # and it is this certificate that causes it
    assert connect(ssl.create_default_context(), server)


def test_verification_is_still_complete(site):
    server, stores = site
    with pytest.raises(ssl.SSLCertVerificationError):
        connect(tls.client_context(), server, host="other.example")
    stores["ROOT"] = []
    tls.client_context.cache_clear()
    with pytest.raises(ssl.SSLCertVerificationError):
        connect(tls.client_context(), server)
