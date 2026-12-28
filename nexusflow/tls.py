"""Certificate checks for outgoing HTTPS requests."""

from __future__ import annotations

import ssl
import sys
from functools import lru_cache


@lru_cache
def client_context() -> ssl.SSLContext:
    """Full verification, against the system's trusted roots.

    Python's default context on Windows also loads the store of intermediate certificates that Windows collects. An
    expired one in there is preferred over the valid one a server sends, and the connection fails with "certificate
    has expired" (28 December 2026: ISRG Root X2, when Wikimedia changed its chain). Servers send their
    intermediates themselves, so only the roots are loaded.
    """
    if sys.platform != "win32":
        return ssl.create_default_context()
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)  # requires a valid certificate for the right host
    context.set_default_verify_paths()  # SSL_CERT_FILE and SSL_CERT_DIR, as everywhere
    for der, encoding, trust in ssl.enum_certificates("ROOT"):
        if encoding == "x509_asn" and (trust is True or (trust and ssl.Purpose.SERVER_AUTH.oid in trust)):
            try:
                context.load_verify_locations(cadata=der)
            except ssl.SSLError:  # a certificate OpenSSL cannot read
                continue
    return context
