<#
.SYNOPSIS
Lance la démonstration du flux : job Spark, dashboard et simulateur, chacun dans sa fenêtre.

.DESCRIPTION
Sans option, supprime d'abord l'entrée, la sortie et le checkpoint du flux.
Avec -Reprise, conserve tout et continue après le dernier lot validé.

.EXAMPLE
.\streaming\demo.ps1
.\streaming\demo.ps1 -Reprise
#>
param(
    [switch]$Reprise,
    [ValidateRange(0, 1)][double]$InvalidRate = 0.05
)

$ErrorActionPreference = 'Stop'
$racine = Split-Path $PSScriptRoot

function Stop-Demo($message) {
    Write-Host "Erreur : $message" -ForegroundColor Red
    exit 1
}

# Chaque programme s'ouvre à la racine du projet : les chemins relatifs suffisent.
function Open-Window($titre, $commande) {
    $texte = "`$Host.UI.RawUI.WindowTitle = '$titre'; .\.venv\Scripts\python.exe $commande"
    Start-Process powershell.exe -WorkingDirectory $racine -ArgumentList '-NoProfile', '-NoExit', '-Command', $texte
}

function Find-Python($motif) {
    Get-CimInstance Win32_Process -Filter "Name = 'python.exe'" | Where-Object { $_.CommandLine -match $motif }
}

# 1. Contrôles, avant toute suppression.
$reglages = Join-Path $racine 'env.ps1'
if (Test-Path $reglages) { . $reglages }  # Réglages locaux facultatifs, non versionnés.
if (-not (Test-Path (Join-Path $racine '.venv\Scripts\python.exe'))) {
    Stop-Demo 'Environnement .venv absent : suivre la section Installation du README.'
}
$version = "$env:JAVA_HOME\release"
if (-not $env:JAVA_HOME -or -not (Test-Path $version) -or -not (Select-String $version -Pattern '^JAVA_VERSION="21' -Quiet)) {
    Stop-Demo 'JAVA_HOME doit désigner un JDK 21 : voir la section Installation du README.'
}
if (-not $env:HADOOP_HOME -or -not (Test-Path "$env:HADOOP_HOME\bin\winutils.exe")) {
    Stop-Demo 'HADOOP_HOME doit désigner un dossier contenant bin\winutils.exe : voir le README.'
}
if (Find-Python 'stream_processing\.py|simulator\.py') {
    Stop-Demo 'Le job ou le simulateur tourne déjà : les arrêter avec Ctrl+C avant de relancer.'
}

# 2. Nettoyage des trois dossiers ensemble. D'anciens fichiers JSON seraient relus par le job,
#    qui ignorerait ensuite les nouveaux fichiers de même nom.
if ($Reprise) {
    Write-Host 'Reprise : entrée, sortie et checkpoint conservés.'
} else {
    foreach ($dossier in 'data\streaming\input', 'data\streaming\output', 'checkpoints\streaming') {
        $chemin = Join-Path $racine $dossier
        if (Test-Path $chemin) { Remove-Item $chemin -Recurse -Force }
    }
    Write-Host 'Entrée, sortie et checkpoint supprimés.'
}

# 3. Lancement dans l'ordre : job, dashboard, simulateur.
Open-Window 'Flux - job Spark' 'streaming\stream_processing.py'
if (Find-Python 'streamlit.+dashboard') {
    Write-Host 'Dashboard déjà ouvert, conservé.'
} else {
    Open-Window 'Flux - dashboard' '-m streamlit run dashboard\app.py --server.address localhost'
}
if (-not $Reprise) {
    # Spark crée ce fichier au démarrage de la requête. En reprise, il existe déjà et
    # l'attente est inutile : le job traitera les fichiers arrivés entre-temps.
    Write-Host 'Attente du démarrage de Spark...'
    $limite = (Get-Date).AddSeconds(90)
    while (-not (Test-Path (Join-Path $racine 'checkpoints\streaming\metadata'))) {
        if ((Get-Date) -gt $limite) { Stop-Demo 'Le job ne démarre pas : lire le message de sa fenêtre.' }
        Start-Sleep -Milliseconds 500
    }
}
$taux = $InvalidRate.ToString([Globalization.CultureInfo]::InvariantCulture)
Open-Window 'Flux - simulateur' "streaming\simulator.py --invalid-rate $taux"

Write-Host 'Démonstration lancée. Dashboard : http://localhost:8501, page « Temps réel ».'
Write-Host 'Arrêt : Ctrl+C dans chaque fenêtre. Suite : .\streaming\demo.ps1 -Reprise'
