param(
    [Parameter(Mandatory = $true)]
    [string] $DistributionUrl
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$zipUrl = $DistributionUrl -replace '-bin\.tar\.gz$', '-bin.zip'
$fileName = Split-Path $zipUrl -Leaf
$distName = $fileName -replace '-bin\.zip$', ''
$userHome = if ($env:MAVEN_USER_HOME) { $env:MAVEN_USER_HOME } else { Join-Path $HOME '.m2' }
$wrapperHome = Join-Path $userHome "wrapper\dists\$distName"
$mavenHome = Join-Path $wrapperHome $distName

if (-not (Test-Path (Join-Path $mavenHome 'bin\mvn.cmd'))) {
    New-Item -ItemType Directory -Force -Path $wrapperHome | Out-Null
    $tmp = Join-Path $wrapperHome ("tmp-" + [guid]::NewGuid())
    New-Item -ItemType Directory -Path $tmp | Out-Null
    try {
        [Console]::Error.WriteLine("mvnw: downloading $zipUrl")
        [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
        Invoke-WebRequest -Uri $zipUrl -OutFile (Join-Path $tmp $fileName) -UseBasicParsing
        Expand-Archive -Path (Join-Path $tmp $fileName) -DestinationPath $tmp
        if (Test-Path $mavenHome) { Remove-Item -Recurse -Force $mavenHome }
        Move-Item (Join-Path $tmp $distName) $mavenHome
    }
    finally {
        Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
    }
}

Write-Output $mavenHome
