# Mostra o estado das três réplicas do Inventory (Raft) e, se for pedido, mata o líder.
#
# Uso (na raiz do repositório):
#   .\k8s-tools\raft.ps1                 -> papel, termo, índice confirmado e stock do evento em cada réplica
#   .\k8s-tools\raft.ps1 -MatarLider     -> kubectl delete pod do líder, e o estado depois da eleição
#   .\k8s-tools\raft.ps1 -Evento evt-raft   (o evento do teste k6)

param(
    [switch]$MatarLider,
    [string]$Evento = "evt-101"
)

$ns = "ticketmei"

# Pede um endereço a uma réplica em concreto, através da API do Kubernetes (sem port-forward)
function Get-FromPod([string]$Pod, [string]$Path) {
    $body = kubectl get --request-timeout=2s --raw "/api/v1/namespaces/$ns/pods/${Pod}:8005/proxy$Path" 2>$null
    if ($body) { $body | ConvertFrom-Json }
}

function Get-Replicas {
    foreach ($pod in "inventory-0", "inventory-1", "inventory-2") {
        $raft = (Get-FromPod $pod "/health").raft
        [pscustomobject]@{
            Replica     = $pod
            Papel       = if ($raft) { $raft.role } else { "em baixo" }
            Termo       = $raft.term
            CommitIndex = $raft.commit_index
            Disponiveis = if ($raft) { (Get-FromPod $pod "/inventory/$Evento").available_tickets }
        }
    }
}

$replicas = Get-Replicas
$replicas | Format-Table -AutoSize

if ($MatarLider) {
    $lider = ($replicas | Where-Object Papel -eq "leader" | Select-Object -First 1).Replica
    if (-not $lider) { Write-Host "Não há líder (sem maioria?)" -ForegroundColor Red; exit 1 }
    Write-Host "kubectl delete pod $lider -n $ns" -ForegroundColor Yellow
    kubectl delete pod $lider -n $ns --wait=false
    Start-Sleep -Seconds 2
    Get-Replicas | Format-Table -AutoSize
    Write-Host "A réplica $lider volta sozinha em poucos segundos, com o mesmo nome e o mesmo disco."
}
