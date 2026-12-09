# Constrói as imagens dos serviços com os nomes usados nos manifestos da pasta k8s/.
#
# Uso (na raiz do repositório):   .\k8s-tools\build-local-images.ps1
#
# O Kubernetes do Docker Desktop (modo kubeadm) usa as mesmas imagens que o Docker, por isso as
# imagens construídas aqui ficam logo disponíveis para os pods, sem registo nenhum.
# Depois de a pipeline de CD (.github/workflows/cd.yml) correr pela primeira vez, os manifestos passam a usar as imagens
# do GHCR com a tag do commit e este script deixa de ser necessário.

$ErrorActionPreference = "Stop"
$services = @("catalog", "api-gateway", "order", "notification", "payment", "inventory")

foreach ($service in $services) {
    $image = "ghcr.io/soaresrodrigo8/ticketmei-${service}:local"
    Write-Host "==> $image" -ForegroundColor Cyan
    docker build -t $image "./$service"
    if ($LASTEXITCODE -ne 0) { throw "Falhou a construção da imagem de $service" }
}

Write-Host "Imagens prontas:" -ForegroundColor Green
docker images "ghcr.io/soaresrodrigo8/ticketmei-*"
