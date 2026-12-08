$ErrorActionPreference = "Stop"

$certificatePath = Join-Path $PSScriptRoot ".runtime\production-edge\root-ca.crt"
if (-not (Test-Path -LiteralPath $certificatePath)) {
    throw "Root CA certificate not found: $certificatePath"
}

$certificate = [System.Security.Cryptography.X509Certificates.X509Certificate2]::new($certificatePath)
$store = [System.Security.Cryptography.X509Certificates.X509Store]::new(
    "Root",
    [System.Security.Cryptography.X509Certificates.StoreLocation]::CurrentUser
)
try {
    $store.Open([System.Security.Cryptography.X509Certificates.OpenFlags]::ReadWrite)
    $store.Add($certificate)
} finally {
    $store.Close()
}

Write-Host "Trusted root installed for the current Windows user: $($certificate.Thumbprint)"
