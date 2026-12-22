function New-TlsFixtureCertificates([string]$Directory, [string]$OpenSsl) {
    function Invoke-FixtureOpenSsl([string[]]$Arguments) {
        & $OpenSsl @Arguments 2>$null
        if ($LASTEXITCODE -ne 0) { throw 'OpenSSL fixture generation failed' }
    }
    New-Item -ItemType Directory -Force $Directory | Out-Null
    Invoke-FixtureOpenSsl @('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
        '-subj', '/CN=kafka4cj integration CA', '-keyout', "$Directory\ca.key", '-out', "$Directory\ca.pem",
        '-addext', 'basicConstraints=critical,CA:TRUE', '-addext', 'keyUsage=critical,keyCertSign,cRLSign')
    Invoke-FixtureOpenSsl @('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
        '-subj', '/CN=untrusted integration CA', '-keyout', "$Directory\untrusted.key", '-out', "$Directory\untrusted.pem",
        '-addext', 'basicConstraints=critical,CA:TRUE')
    Invoke-FixtureOpenSsl @('req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost',
        '-keyout', "$Directory\server.key", '-out', "$Directory\server.csr")
    @('subjectAltName=DNS:localhost', 'basicConstraints=critical,CA:FALSE',
        'keyUsage=critical,digitalSignature,keyEncipherment', 'extendedKeyUsage=serverAuth') |
        Set-Content "$Directory\server.ext" -Encoding ascii
    Invoke-FixtureOpenSsl @('x509', '-req', '-in', "$Directory\server.csr", '-CA', "$Directory\ca.pem",
        '-CAkey', "$Directory\ca.key", '-CAcreateserial', '-days', '1', '-extfile', "$Directory\server.ext",
        '-out', "$Directory\server.pem")
}
