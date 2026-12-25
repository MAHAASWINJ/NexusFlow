# Extra trusted CA certificates (optional)

Put PEM files (`*.crt`) here when a local antivirus or corporate proxy inspects HTTPS traffic.
Every NexusFlow image build adds them to the system trust store so `pip`, Maven and other
downloads during `docker compose build` succeed. On machines without TLS inspection, leave this
folder empty. The certificates are machine-specific and are ignored by git.

Windows example (export a root certificate by thumbprint):

    $c = Get-ChildItem Cert:\LocalMachine\Root | Where-Object Thumbprint -eq '<THUMBPRINT>'
    "-----BEGIN CERTIFICATE-----`n$([Convert]::ToBase64String($c.RawData,'InsertLineBreaks'))`n-----END CERTIFICATE-----" |
      Set-Content infra\certs\local-ca.crt
